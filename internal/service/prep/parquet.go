package prep

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
	prepparser "github.com/TzimmesTeam/data-prep/internal/handler/prep"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/parquet-go/parquet-go"
)

type parquetSink struct {
	reportDate    string
	dealsWriter   *parquet.GenericWriter[models.Deal]
	rejectedFile  *os.File
	rejectsWriter *parquet.GenericWriter[models.RejectedDeal]
	writerOpts    []parquet.WriterOption
	stats         models.Stats
	rejectSamples int
	logged        int
	log           *slog.Logger
}

func writerOptions(compression string) ([]parquet.WriterOption, error) {
	switch compression {
	case "", "none":
		return nil, nil
	case "zstd":
		return []parquet.WriterOption{parquet.Compression(&parquet.Zstd)}, nil
	default:
		return nil, fmt.Errorf("unsupported Parquet compression %q", compression)
	}
}

func newParquetSink(deals io.Writer, opts Options, log *slog.Logger) (*parquetSink, error) {
	writerOpts, err := writerOptions(opts.Compression)
	if err != nil {
		return nil, err
	}
	rejectedFile, err := os.CreateTemp("", "data-prep-rejected-*.parquet")
	if err != nil {
		return nil, fmt.Errorf("create quarantine temporary file: %w", err)
	}
	batchOpts := append([]parquet.WriterOption{}, writerOpts...)
	if opts.RowGroupRows > 0 {
		batchOpts = append(batchOpts, parquet.MaxRowsPerRowGroup(opts.RowGroupRows))
	}
	return &parquetSink{
		dealsWriter:   parquet.NewGenericWriter[models.Deal](deals, writerOpts...),
		rejectedFile:  rejectedFile,
		rejectsWriter: parquet.NewGenericWriter[models.RejectedDeal](rejectedFile, writerOpts...),
		writerOpts:    batchOpts,
		rejectSamples: opts.RejectSamples,
		log:           log,
	}, nil
}

const writeRows = 256

type rowGroupBatch struct {
	report  int64
	sink    *parquetSink
	buf     bytes.Buffer
	writer  *parquet.GenericWriter[models.Deal]
	pending []models.Deal
	rows    int
	encoded []parquet.RowGroup
}

func (s *parquetSink) NewBatch() prepparser.BatchSink {
	b := &rowGroupBatch{sink: s, pending: make([]models.Deal, 0, writeRows)}
	b.writer = parquet.NewGenericWriter[models.Deal](&b.buf, s.writerOpts...)
	return b
}

func (b *rowGroupBatch) Deal(deal *models.Deal) error {
	if deal.ReportDt == nil {
		return fmt.Errorf("missing report_dttm")
	}
	if b.rows > 0 && b.report != *deal.ReportDt {
		return fmt.Errorf("mixed report_dttm in snapshot")
	}
	b.report = *deal.ReportDt
	b.pending = append(b.pending, *deal)
	b.rows++
	if len(b.pending) == writeRows {
		return b.writePending()
	}
	return nil
}

func (b *rowGroupBatch) writePending() error {
	if _, err := b.writer.Write(b.pending); err != nil {
		return fmt.Errorf("encode curated Parquet rows: %w", err)
	}
	clear(b.pending)
	b.pending = b.pending[:0]
	return nil
}

func (b *rowGroupBatch) Flush() error {
	if b.rows == 0 {
		return nil
	}
	if err := b.writePending(); err != nil {
		return err
	}
	if err := b.writer.Close(); err != nil {
		return fmt.Errorf("close curated Parquet batch: %w", err)
	}
	file, err := parquet.OpenFile(bytes.NewReader(b.buf.Bytes()), int64(b.buf.Len()))
	if err != nil {
		return fmt.Errorf("open curated Parquet batch: %w", err)
	}
	b.encoded = file.RowGroups()
	return nil
}

func (b *rowGroupBatch) Discard() {
	clear(b.pending)
	b.pending = b.pending[:0]
	b.rows = 0
	b.encoded = nil
	b.buf.Reset()
	b.writer.Reset(&b.buf)
}

func (s *parquetSink) Commit(batch prepparser.BatchSink, rejected []models.RejectedDeal) error {
	b, ok := batch.(*rowGroupBatch)
	if !ok {
		return fmt.Errorf("unexpected batch type %T", batch)
	}
	rows := b.rows
	if rows > 0 {
		date := time.Unix(b.report, 0).UTC().Format(time.DateOnly)
		if s.reportDate != "" && s.reportDate != date {
			return fmt.Errorf("mixed report_dttm across row groups")
		}
		s.reportDate = date
	}
	for _, group := range b.encoded {
		if _, err := s.dealsWriter.WriteRowGroup(group); err != nil {
			return fmt.Errorf("write curated Parquet row group: %w", err)
		}
	}
	b.Discard()
	s.stats.DealsIn += rows + len(rejected)
	s.stats.DealsOK += rows
	s.stats.DealsRejected += len(rejected)
	if len(rejected) == 0 {
		return nil
	}
	if _, err := s.rejectsWriter.Write(rejected); err != nil {
		return fmt.Errorf("write quarantine Parquet rows: %w", err)
	}
	s.logRejected(rejected)
	return nil
}

func (s *parquetSink) logRejected(rejected []models.RejectedDeal) {
	for i := range rejected {
		if s.logged >= s.rejectSamples {
			return
		}
		s.log.Warn("deal rejected",
			"row", rejected[i].Row,
			"deal_id", aws.ToString(rejected[i].DealID),
			"reasons", rejected[i].Reasons,
		)
		s.logged++
	}
}

func (s *parquetSink) closeDeals() error {
	if err := s.dealsWriter.Close(); err != nil {
		return fmt.Errorf("close curated Parquet writer: %w", err)
	}
	return nil
}

func (s *parquetSink) closeRejects() error {
	if err := s.rejectsWriter.Close(); err != nil {
		return fmt.Errorf("close quarantine Parquet writer: %w", err)
	}
	if _, err := s.rejectedFile.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind quarantine Parquet file: %w", err)
	}
	return nil
}

func (s *parquetSink) cleanup() {
	if s.rejectedFile != nil {
		_ = s.rejectedFile.Close()
		_ = os.Remove(s.rejectedFile.Name())
	}
}
