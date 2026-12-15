package prep

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
)

type batch struct {
	seq    int
	offset int

	data []byte
	buf  *[]byte

	rows       [][]string
	rowNumbers []int
	rowErrs    []error
}

func (b *batch) isRows() bool { return b.rows != nil }

func (b *batch) rowOf(record int) int64 {
	if b.isRows() {
		return int64(b.rowNumbers[record])
	}
	return int64(b.offset + record + 1)
}

type validRow struct {
	record int
	id     int64
	raw    string
}

type rejectRow struct {
	record     int
	line       int
	fieldCount bool
	dealID     *string
	reasons    []string
}

type warnRow struct {
	record  int
	dealID  string
	warning string
}

type batchResult struct {
	records  int
	lines    int
	valid    []validRow
	rejected []rejectRow
	warnings int
	samples  []warnRow
	maxWarn  int
}

func (r *batchResult) reset() {
	r.records, r.lines, r.warnings = 0, 0, 0
	r.valid = r.valid[:0]
	r.rejected = r.rejected[:0]
	r.samples = r.samples[:0]
}

func (r *batchResult) rejectFieldCount(record, line int, dealID string) {
	if r == nil {
		return
	}
	r.rejected = append(r.rejected, rejectRow{record: record, line: line, fieldCount: true, dealID: clonePointer(dealID)})
}

func clonePointer(value string) *string {
	if value == "" {
		return nil
	}
	cloned := strings.Clone(value)
	return &cloned
}

func isSkipped(skip map[int]struct{}, record int) bool {
	if skip == nil {
		return false
	}
	_, ok := skip[record]
	return ok
}

type pipelineState struct {
	records int
	lines   int
	seen    map[int64]struct{}
	warned  int

	loggedWarnings int
}

type pipeline struct {
	ctx     context.Context
	cancel  context.CancelFunc
	parser  *Parser
	layout  *layout
	opts    decodeOptions
	sink    Sink
	state   pipelineState
	settle  gate
	commit  gate
	release func(*[]byte)
	summary Summary
}

const estimatedRowBytes = 200

func (p *Parser) newPipeline(ctx context.Context, lay *layout, opts decodeOptions, sizeHint int64, sink Sink) *pipeline {
	opts.maiSource = p.opts.MAIProfileSource
	ctx, cancel := context.WithCancel(ctx)
	capacity := 1024
	if sizeHint > 0 {
		capacity = int(min(sizeHint/estimatedRowBytes, 1<<24)) + 1024
	}
	pl := &pipeline{
		ctx:    ctx,
		cancel: cancel,
		parser: p,
		layout: lay,
		opts:   opts,
		sink:   sink,
		state:  pipelineState{seen: make(map[int64]struct{}, capacity)},
	}
	pl.settle.init()
	pl.commit.init()
	return pl
}

func (pl *pipeline) run(produce func(emit func(*batch) error) error) (Summary, error) {
	defer pl.cancel()
	workers := pl.parser.opts.Workers
	jobs := make(chan *batch, workers)
	errs := make([]error, workers+1)

	var wg sync.WaitGroup
	for i := range workers {
		w := pl.newWorker()
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.run(jobs); err != nil {
				errs[i] = err
				pl.fail(err)
			}
		}()
	}

	seq := 0
	offset := 1
	errs[workers] = produce(func(b *batch) error {
		if !b.isRows() {
			b.offset = offset
			for data := b.data; len(data) > 0; {
				var line []byte
				line, data = nextLine(data)
				if len(line) > 0 {
					offset++
				}
			}
		}
		b.seq = seq
		seq++
		select {
		case jobs <- b:
			return nil
		case <-pl.ctx.Done():
			pl.releaseBatch(b)
			return pl.ctx.Err()
		}
	})
	if errs[workers] != nil {
		pl.fail(errs[workers])
	}
	close(jobs)
	wg.Wait()

	if err := firstError(errs, pl.settle.failure()); err != nil {
		return pl.summary, err
	}
	pl.summary.Warnings = pl.state.warned
	pl.summary.Received = pl.state.records
	return pl.summary, nil
}

func firstError(errs []error, cause error) error {
	if cause != nil {
		return cause
	}
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (pl *pipeline) fail(err error) {
	pl.settle.fail(err)
	pl.commit.fail(err)
	pl.cancel()
}

func (pl *pipeline) releaseBatch(b *batch) {
	if b.buf != nil && pl.release != nil {
		pl.release(b.buf)
	}
	b.buf, b.data = nil, nil
}

type worker struct {
	pl     *pipeline
	layout *layout
	dec    rowDecoder
	deal   models.Deal
	sink   BatchSink
	res    batchResult
}

func (pl *pipeline) newWorker() *worker {
	return &worker{
		pl:     pl,
		layout: pl.layout,
		dec:    rowDecoder{opts: pl.opts},
		sink:   pl.sink.NewBatch(),
		res:    batchResult{maxWarn: pl.parser.opts.WarnSamples},
	}
}

func (w *worker) run(jobs <-chan *batch) error {
	for b := range jobs {
		err := w.handle(b)
		w.pl.releaseBatch(b)
		if err != nil {
			return err
		}
	}
	return nil
}

func (w *worker) handle(b *batch) error {
	w.res.reset()
	w.dec.arena.reset()
	if err := w.process(b, &w.res, nil); err != nil {
		return err
	}
	if err := w.pl.settle.wait(b.seq); err != nil {
		return err
	}
	rejected, duplicates := w.pl.settleBatch(b, &w.res)
	w.pl.settle.done()

	if len(duplicates) > 0 {

		w.sink.Discard()
		w.dec.arena.reset()
		if err := w.process(b, nil, duplicates); err != nil {
			return err
		}
	}

	if err := w.sink.Flush(); err != nil {
		return err
	}

	if err := w.pl.commit.wait(b.seq); err != nil {
		return err
	}
	err := w.pl.sink.Commit(w.sink, rejected)
	w.pl.commit.done()
	return err
}

func (w *worker) process(b *batch, res *batchResult, skip map[int]struct{}) error {
	if b.isRows() {
		return w.processRows(b, res, skip)
	}
	return w.processLines(b, res, skip)
}

func (w *worker) processRows(b *batch, res *batchResult, skip map[int]struct{}) error {
	for i, row := range b.rows {
		if isSkipped(skip, i) {
			continue
		}
		w.dec.setRow(row, w.layout)
		if b.rowErrs[i] != nil {
			if res != nil {
				res.rejected = append(res.rejected, rejectRow{
					record: i, dealID: clonePointer(w.dec.raw(fDealID)), reasons: []string{b.rowErrs[i].Error()},
				})
			}
			continue
		}
		if err := w.record(i, b.rowOf(i), res); err != nil {
			return err
		}
	}
	if res != nil {
		res.records = len(b.rows)
	}
	return nil
}

func (w *worker) record(record int, sourceRow int64, res *batchResult) error {
	warnings := decodeDeal(&w.dec, &w.deal)
	w.deal.SourceRow = sourceRow
	if res != nil && len(warnings) > 0 {
		res.addWarnings(record, w.dec.raw(fDealID), warnings)
	}
	if len(w.dec.reasons) > 0 {
		if res != nil {
			res.rejected = append(res.rejected, rejectRow{
				record: record, dealID: clonePointer(w.dec.raw(fDealID)), reasons: slices.Clone(w.dec.reasons),
			})
		}
		return nil
	}
	if res != nil {
		res.valid = append(res.valid, validRow{record: record, id: *w.deal.DealID, raw: w.dec.raw(fDealID)})
	}
	if err := w.sink.Deal(&w.deal); err != nil {
		return fmt.Errorf("write deal: %w", err)
	}
	return nil
}

func (r *batchResult) addWarnings(record int, dealID string, warnings []string) {
	r.warnings += len(warnings)
	for _, warning := range warnings {
		if len(r.samples) < r.maxWarn {
			r.samples = append(r.samples, warnRow{record: record, dealID: strings.Clone(dealID), warning: warning})
		}
	}
}

func (pl *pipeline) settleBatch(b *batch, res *batchResult) ([]models.RejectedDeal, map[int]struct{}) {
	st := &pl.state
	rowOf := b.rowOf

	rejected := make([]models.RejectedDeal, 0, len(res.rejected))
	for _, r := range res.rejected {
		reasons := r.reasons
		if r.fieldCount {
			reasons = []string{fmt.Sprintf("%s: record on line %d: %s", errFieldCount, st.lines+r.line, errFieldCount)}
		}
		rejected = append(rejected, models.RejectedDeal{DealID: r.dealID, Row: rowOf(r.record), Reasons: reasons})
	}

	var duplicates map[int]struct{}
	for _, v := range res.valid {
		if _, exists := st.seen[v.id]; !exists {
			st.seen[v.id] = struct{}{}
			continue
		}
		if duplicates == nil {
			duplicates = make(map[int]struct{})
		}
		duplicates[v.record] = struct{}{}
		rejected = append(rejected, models.RejectedDeal{
			DealID: clonePointer(v.raw), Row: rowOf(v.record), Reasons: []string{"duplicate deal_id"},
		})
	}
	if duplicates != nil {
		slices.SortStableFunc(rejected, func(a, b models.RejectedDeal) int { return int(a.Row - b.Row) })
	}

	pl.logWarnings(res, rowOf)
	st.records += res.records
	st.lines += res.lines
	return rejected, duplicates
}

func (pl *pipeline) logWarnings(res *batchResult, rowOf func(int) int64) {
	for _, sample := range res.samples {
		if pl.state.loggedWarnings >= pl.parser.opts.WarnSamples {
			break
		}
		pl.parser.log.Warn("deal normalized with warning",
			"row", rowOf(sample.record), "deal_id", sample.dealID, "warning", sample.warning)
		pl.state.loggedWarnings++
	}
	pl.state.warned += res.warnings
}

type gate struct {
	mu   sync.Mutex
	cond *sync.Cond
	next int
	err  error
}

func (g *gate) init() { g.cond = sync.NewCond(&g.mu) }

func (g *gate) wait(seq int) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.next != seq && g.err == nil {
		g.cond.Wait()
	}
	return g.err
}

func (g *gate) done() {
	g.mu.Lock()
	g.next++
	g.mu.Unlock()
	g.cond.Broadcast()
}

func (g *gate) fail(err error) {
	g.mu.Lock()
	if g.err == nil {
		g.err = err
	}
	g.mu.Unlock()
	g.cond.Broadcast()
}

func (g *gate) failure() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.err
}
