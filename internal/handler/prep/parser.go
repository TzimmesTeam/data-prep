package prep

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
)

var ErrQuotedCSV = errors.New("csv input contains quotes")

type Sink interface {
	NewBatch() BatchSink
	Commit(batch BatchSink, rejected []models.RejectedDeal) error
}

type BatchSink interface {
	Deal(*models.Deal) error

	Flush() error

	Discard()
}

type Options struct {
	MAIProfileSource string
	Workers          int

	ChunkSize int

	BatchRows int

	WarnSamples int
}

const (
	defaultChunkSize = 4 << 20
	defaultBatchRows = 16384
)

func (o Options) withDefaults() Options {
	if o.Workers <= 0 {
		o.Workers = runtime.GOMAXPROCS(0)
	}
	if o.ChunkSize <= 0 {
		o.ChunkSize = defaultChunkSize
	}
	if o.BatchRows <= 0 {
		o.BatchRows = defaultBatchRows
	}
	o.WarnSamples = max(o.WarnSamples, 0)
	return o
}

type Input struct {
	Body   io.Reader
	Format models.SourceFormat

	SizeHint int64

	Sequential bool
}

type Summary struct {
	Received int
	Warnings int
}

type Parser struct {
	log  *slog.Logger
	opts Options
}

func NewParser(log *slog.Logger, opts Options) *Parser {
	return &Parser{log: log, opts: opts.withDefaults()}
}

func (p *Parser) Workers() int { return p.opts.Workers }

func (p *Parser) Parse(ctx context.Context, in Input, sink Sink) (Summary, error) {
	switch {
	case in.Format == models.FormatCSV && !in.Sequential:
		return p.parseCSV(ctx, in, sink)
	case in.Format == models.FormatCSV || in.Format == models.FormatXLSX:
		return p.parseRows(ctx, in, sink)
	default:
		return Summary{}, fmt.Errorf("unsupported source format: %s", in.Format)
	}
}

func (p *Parser) parseRows(ctx context.Context, in Input, sink Sink) (Summary, error) {
	reader, err := newRowReader(in.Body, in.Format)
	if err != nil {
		return Summary{}, err
	}
	summary, parseErr := p.parseRowReader(ctx, reader, in.SizeHint, sink)
	closeErr := reader.Close()
	if parseErr != nil {
		return summary, parseErr
	}
	return summary, closeErr
}

func (p *Parser) parseRowReader(ctx context.Context, reader rowReader, sizeHint int64, sink Sink) (Summary, error) {
	headers, _, err := reader.Read()
	if err != nil {
		return Summary{}, fmt.Errorf("read headers: %w", err)
	}
	lay, err := buildLayout(headers, p.log)
	if err != nil {
		return Summary{}, err
	}
	reader.SetWidth(len(headers))
	excel, date1904 := reader.ExcelDates()
	pl := p.newPipeline(ctx, &lay, decodeOptions{excel: excel, date1904: date1904}, sizeHint, sink)
	return pl.run(func(emit func(*batch) error) error {
		return produceRows(reader, p.opts.BatchRows, emit)
	})
}

func produceRows(reader rowReader, batchRows int, emit func(*batch) error) error {
	b := &batch{}
	for {
		row, rowNumber, readErr := reader.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil && !errors.Is(readErr, errFieldCount) {
			return fmt.Errorf("read row %d: %w", rowNumber, readErr)
		}
		b.rows = append(b.rows, row)
		b.rowNumbers = append(b.rowNumbers, rowNumber)
		b.rowErrs = append(b.rowErrs, readErr)
		if len(b.rows) >= batchRows {
			if err := emit(b); err != nil {
				return err
			}
			b = &batch{}
		}
	}
	if len(b.rows) == 0 {
		return nil
	}
	return emit(b)
}
