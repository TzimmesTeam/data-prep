package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type Transfer struct {
	DownloadPartSize    int64
	DownloadConcurrency int
	UploadPartSize      int64
	UploadConcurrency   int
}

const (
	defaultPartSize    = 8 << 20
	minUploadPartSize  = 5 << 20
	defaultConcurrency = 8
)

func (t Transfer) withDefaults() Transfer {
	if t.DownloadPartSize <= 0 {
		t.DownloadPartSize = defaultPartSize
	}
	if t.DownloadConcurrency <= 0 {
		t.DownloadConcurrency = defaultConcurrency
	}
	if t.UploadPartSize <= 0 {
		t.UploadPartSize = 2 * defaultPartSize
	}
	t.UploadPartSize = max(t.UploadPartSize, minUploadPartSize)
	if t.UploadConcurrency <= 0 {
		t.UploadConcurrency = defaultConcurrency / 2
	}
	return t
}

type rangeReader struct {
	ctx    context.Context
	cancel context.CancelFunc
	parts  chan chan rangePart
	cur    []byte
	err    error
	done   sync.WaitGroup
}

type rangePart struct {
	data []byte
	err  error
}

func (s *Storage) openRanges(ctx context.Context, uri URI, source models.Source) io.ReadCloser {
	ctx, cancel := context.WithCancel(ctx)
	partSize := s.transfer.DownloadPartSize
	r := &rangeReader{ctx: ctx, cancel: cancel, parts: make(chan chan rangePart, s.transfer.DownloadConcurrency)}
	r.done.Add(1)
	go func() {
		defer r.done.Done()
		defer close(r.parts)
		var fetchers sync.WaitGroup
		defer fetchers.Wait()
		for offset := int64(0); offset < source.SizeBytes; offset += partSize {
			result := make(chan rangePart, 1)
			select {
			case r.parts <- result:
			case <-ctx.Done():
				return
			}
			end := min(offset+partSize, source.SizeBytes) - 1
			fetchers.Add(1)
			go func() {
				defer fetchers.Done()
				data, err := s.getRange(ctx, uri, source, offset, end)
				result <- rangePart{data: data, err: err}
			}()
		}
	}()
	return r
}

func (s *Storage) getRange(ctx context.Context, uri URI, source models.Source, first, last int64) ([]byte, error) {
	input := s.getInput(uri, source)
	input.Range = aws.String(fmt.Sprintf("bytes=%d-%d", first, last))
	output, err := s.client.GetObject(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("get source %s range %d-%d: %w", uri.String(), first, last, err)
	}
	defer func() { _ = output.Body.Close() }()
	data := make([]byte, last-first+1)
	if _, err := io.ReadFull(output.Body, data); err != nil {
		return nil, fmt.Errorf("read source %s range %d-%d: %w", uri.String(), first, last, err)
	}
	return data, nil
}

func (r *rangeReader) Read(p []byte) (int, error) {
	for len(r.cur) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		next, ok := <-r.parts
		if !ok {
			r.err = io.EOF
			if err := r.ctx.Err(); err != nil {
				r.err = err
			}
			continue
		}
		part := <-next
		if part.err != nil {
			r.err = part.err
			continue
		}
		r.cur = part.data
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

func (r *rangeReader) Close() error {
	r.cancel()
	go func() {
		for next := range r.parts {
			<-next
		}
	}()
	r.done.Wait()
	return nil
}

func (s *Storage) Upload(ctx context.Context, uri URI, body io.Reader, contentType string) (models.ObjectRevision, error) {
	partSize := s.transfer.UploadPartSize
	first, err := readPart(body, partSize)
	if err != nil {
		return models.ObjectRevision{}, fmt.Errorf("read upload body for %s: %w", uri.String(), err)
	}
	if int64(len(first)) < partSize {
		return s.put(ctx, uri, first, contentType)
	}
	return s.multipart(ctx, uri, body, first, contentType)
}

func readPart(body io.Reader, size int64) ([]byte, error) {
	buf := make([]byte, size)
	n, err := io.ReadFull(body, buf)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		err = nil
	}
	return buf[:n], err
}

func (s *Storage) put(ctx context.Context, uri URI, data []byte, contentType string) (models.ObjectRevision, error) {
	output, err := s.client.PutObject(ctx, &awss3.PutObjectInput{
		Bucket:        aws.String(uri.Bucket),
		Key:           aws.String(uri.Key),
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
		ContentType:   aws.String(contentType),
	})
	if err != nil {
		return models.ObjectRevision{}, fmt.Errorf("put object %s: %w", uri.String(), err)
	}
	return objectRevision(output.VersionId, output.ETag), nil
}

type multipartUpload struct {
	storage  *Storage
	uri      URI
	uploadID *string
	mu       sync.Mutex
	parts    []types.CompletedPart
	err      error
}

func (s *Storage) multipart(ctx context.Context, uri URI, body io.Reader, first []byte, contentType string) (models.ObjectRevision, error) {
	created, err := s.client.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
		Bucket:      aws.String(uri.Bucket),
		Key:         aws.String(uri.Key),
		ContentType: aws.String(contentType),
	})
	if err != nil {
		return models.ObjectRevision{}, fmt.Errorf("create multipart upload %s: %w", uri.String(), err)
	}
	m := &multipartUpload{storage: s, uri: uri, uploadID: created.UploadId}
	uploadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	err = m.sendParts(uploadCtx, cancel, body, first)
	var revision models.ObjectRevision
	if err == nil {
		revision, err = m.complete(ctx)
	}
	if err != nil {
		m.abort(context.WithoutCancel(ctx))
		return models.ObjectRevision{}, err
	}
	return revision, nil
}

func (m *multipartUpload) sendParts(ctx context.Context, cancel context.CancelFunc, body io.Reader, first []byte) error {
	slots := make(chan struct{}, m.storage.transfer.UploadConcurrency)
	var wg sync.WaitGroup
	data := first
	var readErr error
	for number := int32(1); len(data) > 0; number++ {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
		}
		if m.failed() != nil || ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(number int32, data []byte) {
			defer wg.Done()
			defer func() { <-slots }()
			if err := m.uploadPart(ctx, number, data); err != nil {
				m.fail(err)
				cancel()
			}
		}(number, data)
		if int64(len(data)) < m.storage.transfer.UploadPartSize {
			break
		}
		data, readErr = readPart(body, m.storage.transfer.UploadPartSize)
		if readErr != nil {
			m.fail(fmt.Errorf("read upload body for %s: %w", m.uri.String(), readErr))
			cancel()
			break
		}
	}
	wg.Wait()
	if err := m.failed(); err != nil {
		return err
	}
	return ctx.Err()
}

func (m *multipartUpload) uploadPart(ctx context.Context, number int32, data []byte) error {
	output, err := m.storage.client.UploadPart(ctx, &awss3.UploadPartInput{
		Bucket:        aws.String(m.uri.Bucket),
		Key:           aws.String(m.uri.Key),
		UploadId:      m.uploadID,
		PartNumber:    aws.Int32(number),
		Body:          bytes.NewReader(data),
		ContentLength: aws.Int64(int64(len(data))),
	})
	if err != nil {
		return fmt.Errorf("upload part %d of %s: %w", number, m.uri.String(), err)
	}
	m.mu.Lock()
	m.parts = append(m.parts, types.CompletedPart{ETag: output.ETag, PartNumber: aws.Int32(number)})
	m.mu.Unlock()
	return nil
}

func (m *multipartUpload) complete(ctx context.Context) (models.ObjectRevision, error) {
	parts := m.parts
	sortParts(parts)
	output, err := m.storage.client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
		Bucket:          aws.String(m.uri.Bucket),
		Key:             aws.String(m.uri.Key),
		UploadId:        m.uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	})
	if err != nil {
		return models.ObjectRevision{}, fmt.Errorf("complete multipart upload %s: %w", m.uri.String(), err)
	}
	return objectRevision(output.VersionId, output.ETag), nil
}

func objectRevision(versionID, etag *string) models.ObjectRevision {
	version := strings.TrimSpace(aws.ToString(versionID))
	if version == "null" {
		version = ""
	}
	return models.ObjectRevision{VersionID: version, ETag: strings.Trim(aws.ToString(etag), "\"")}
}

func (m *multipartUpload) abort(ctx context.Context) {
	_, _ = m.storage.client.AbortMultipartUpload(ctx, &awss3.AbortMultipartUploadInput{
		Bucket:   aws.String(m.uri.Bucket),
		Key:      aws.String(m.uri.Key),
		UploadId: m.uploadID,
	})
}

func (m *multipartUpload) fail(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err == nil {
		m.err = err
	}
}

func (m *multipartUpload) failed() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.err
}

func sortParts(parts []types.CompletedPart) {
	slices.SortFunc(parts, func(a, b types.CompletedPart) int {
		return int(aws.ToInt32(a.PartNumber)) - int(aws.ToInt32(b.PartNumber))
	})
}
