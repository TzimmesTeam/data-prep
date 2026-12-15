package prep

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
	prepparser "github.com/TzimmesTeam/data-prep/internal/handler/prep"
	s3storage "github.com/TzimmesTeam/data-prep/internal/storage/s3"
)

type Buckets struct {
	Curated    string
	Quarantine string
}

type ObjectStore interface {
	HeadSource(context.Context, s3storage.URI) (models.Source, error)
	OpenSource(context.Context, s3storage.URI, models.Source) (io.ReadCloser, error)

	Upload(context.Context, s3storage.URI, io.Reader, string) (models.ObjectRevision, error)
}

type Parser interface {
	Parse(context.Context, prepparser.Input, prepparser.Sink) (prepparser.Summary, error)
}

type Options struct {
	Compression   string
	RowGroupRows  int64
	RejectSamples int
}

const parquetContentType = "application/vnd.apache.parquet"

const outputBufferSize = 1 << 20

type Service struct {
	store   ObjectStore
	parser  Parser
	buckets Buckets
	opts    Options
	log     *slog.Logger
}

func New(store ObjectStore, parser Parser, buckets Buckets, opts Options, log *slog.Logger) *Service {
	return &Service{store: store, parser: parser, buckets: buckets, opts: opts, log: log}
}

func completeDelivery(delivery *models.Delivery) bool {
	return delivery != nil && delivery.Bucket != "" && delivery.Key != "" && delivery.Source != "" &&
		delivery.IngestDate != "" && delivery.SnapshotID != ""
}

func (s *Service) Prep(ctx context.Context, delivery *models.Delivery) (models.PrepResult, error) {
	result := models.PrepResult{}
	if !completeDelivery(delivery) {
		return result, fmt.Errorf("incomplete delivery")
	}
	result.Delivery = *delivery
	format, err := models.SourceFormatFromKey(delivery.Key)
	if err != nil {
		return result, err
	}
	sourceURI := s3storage.URI{Bucket: delivery.Bucket, Key: delivery.Key}
	source, err := s.store.HeadSource(ctx, sourceURI)
	if err != nil {
		return result, err
	}
	result.Source = source

	key := path.Join(
		"source="+delivery.Source,
		"ingest_date="+delivery.IngestDate,
		"snapshot_id="+delivery.SnapshotID,
		"deals.parquet",
	)
	run := prepRun{
		service:    s,
		sourceURI:  sourceURI,
		source:     source,
		format:     format,
		curated:    s3storage.URI{Bucket: s.buckets.Curated, Key: key},
		quarantine: s3storage.URI{Bucket: s.buckets.Quarantine, Key: key},
	}
	stats, summary, err := run.execute(ctx, false)
	if errors.Is(err, prepparser.ErrQuotedCSV) {
		s.log.InfoContext(ctx, "CSV contains quotes, reparsing sequentially", "snapshot_id", delivery.SnapshotID)
		stats, summary, err = run.execute(ctx, true)
	}
	if err != nil {
		return result, err
	}
	result.Stats = stats
	result.ReportDate = run.reportDate
	result.CuratedURI = run.curated.String()
	result.CuratedRevision = run.curatedRevision
	if stats.DealsRejected > 0 {
		result.QuarantineURI = run.quarantine.String()
	}

	s.log.InfoContext(ctx, "prep completed",
		"snapshot_id", delivery.SnapshotID,
		"source_format", format.String(),
		"source_revision", source.Revision,
		"deals_in", stats.DealsIn,
		"deals_ok", stats.DealsOK,
		"deals_rejected", stats.DealsRejected,
		"warnings", summary.Warnings,
	)
	return result, nil
}

type prepRun struct {
	reportDate      string
	service         *Service
	sourceURI       s3storage.URI
	source          models.Source
	format          models.SourceFormat
	curated         s3storage.URI
	curatedRevision models.ObjectRevision
	quarantine      s3storage.URI
}

func (r *prepRun) execute(ctx context.Context, sequential bool) (models.Stats, prepparser.Summary, error) {
	s := r.service
	body, err := s.store.OpenSource(ctx, r.sourceURI, r.source)
	if err != nil {
		return models.Stats{}, prepparser.Summary{}, err
	}
	defer func() { _ = body.Close() }()

	upload := startUpload(ctx, s.store, r.curated)
	output := bufio.NewWriterSize(upload, outputBufferSize)
	sink, err := newParquetSink(output, s.opts, s.log)
	if err != nil {
		upload.abort(err)
		return models.Stats{}, prepparser.Summary{}, err
	}
	defer sink.cleanup()
	sink.dealsWriter.SetKeyValueMetadata("source_revision", r.source.Revision)
	sink.rejectsWriter.SetKeyValueMetadata("source_revision", r.source.Revision)

	summary, err := s.parser.Parse(ctx, prepparser.Input{
		Body:       body,
		Format:     r.format,
		SizeHint:   r.source.SizeBytes,
		Sequential: sequential,
	}, sink)
	if err == nil {
		if summary.Received != sink.stats.DealsOK+sink.stats.DealsRejected {
			err = fmt.Errorf("unreconciled input: received %d, accepted %d, rejected %d", summary.Received, sink.stats.DealsOK, sink.stats.DealsRejected)
			upload.abort(err)
			return sink.stats, summary, err
		}
		r.reportDate = sink.reportDate
		err = r.finishCurated(sink, output, upload)
	} else {
		err = fmt.Errorf("parse %s: %w", r.format, err)
	}
	if err != nil {
		upload.abort(err)
		return sink.stats, summary, err
	}
	if sink.stats.DealsRejected > 0 {
		if err := r.uploadQuarantine(ctx, sink); err != nil {
			return sink.stats, summary, err
		}
	}
	return sink.stats, summary, nil
}

func (r *prepRun) finishCurated(sink *parquetSink, output *bufio.Writer, upload *upload) error {
	if err := sink.closeDeals(); err != nil {
		return err
	}
	if err := output.Flush(); err != nil {
		return fmt.Errorf("write curated Parquet: %w", err)
	}
	revision, err := upload.finish()
	if err != nil {
		return err
	}
	r.curatedRevision = revision
	return nil
}

func (r *prepRun) uploadQuarantine(ctx context.Context, sink *parquetSink) error {
	if err := sink.closeRejects(); err != nil {
		return err
	}
	_, err := r.service.store.Upload(ctx, r.quarantine, sink.rejectedFile, parquetContentType)
	return err
}

type uploadResult struct {
	revision models.ObjectRevision
	err      error
}

type upload struct {
	pw     *io.PipeWriter
	cancel context.CancelFunc
	done   chan uploadResult
}

func startUpload(ctx context.Context, store ObjectStore, uri s3storage.URI) *upload {
	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(ctx)
	u := &upload{pw: pw, cancel: cancel, done: make(chan uploadResult, 1)}
	go func() {
		revision, err := store.Upload(ctx, uri, pr, parquetContentType)

		_ = pr.CloseWithError(errors.Join(err, io.ErrClosedPipe))
		u.done <- uploadResult{revision: revision, err: err}
		close(u.done)
	}()
	return u
}

func (u *upload) Write(p []byte) (int, error) { return u.pw.Write(p) }

func (u *upload) finish() (models.ObjectRevision, error) {
	_ = u.pw.Close()
	result := <-u.done
	u.cancel()
	return result.revision, result.err
}

func (u *upload) abort(cause error) {
	_ = u.pw.CloseWithError(cause)
	u.cancel()
	<-u.done
}
