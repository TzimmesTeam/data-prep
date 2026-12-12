package s3

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
)

type fakeS3 struct {
	mu        sync.Mutex
	objects   map[string][]byte
	uploads   map[string]map[int][]byte
	aborted   atomic.Int32
	ranges    atomic.Int32
	failPart  int
	versionOK string
}

func newFakeS3() *fakeS3 {
	return &fakeS3{objects: map[string][]byte{}, uploads: map[string]map[int][]byte{}}
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/")
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodGet:
		f.get(w, r, key)
	case r.Method == http.MethodPost && q.Has("uploads"):
		f.mu.Lock()
		id := strconv.Itoa(len(f.uploads) + 1)
		f.uploads[id] = map[int][]byte{}
		f.mu.Unlock()
		_, _ = fmt.Fprintf(w, `<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, id)
	case r.Method == http.MethodPut && q.Has("partNumber"):
		f.putPart(w, r)
	case r.Method == http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.objects[key] = body
		f.mu.Unlock()
		w.Header().Set("ETag", `"put"`)
		w.Header().Set("X-Amz-Version-Id", "null")
	case r.Method == http.MethodPost && q.Has("uploadId"):
		f.complete(w, r, key)
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		f.aborted.Add(1)
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "unsupported", http.StatusNotImplemented)
	}
}

func (f *fakeS3) get(w http.ResponseWriter, r *http.Request, key string) {
	if f.versionOK != "" && r.URL.Query().Get("versionId") != f.versionOK {
		http.Error(w, "<Error><Code>NoSuchVersion</Code></Error>", http.StatusNotFound)
		return
	}
	f.mu.Lock()
	data, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		http.Error(w, "<Error><Code>NoSuchKey</Code></Error>", http.StatusNotFound)
		return
	}
	if spec := r.Header.Get("Range"); spec != "" {
		f.ranges.Add(1)
		var first, last int
		if _, err := fmt.Sscanf(spec, "bytes=%d-%d", &first, &last); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(last-first+1))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data[first : last+1])
		return
	}
	_, _ = w.Write(data)
}

func (f *fakeS3) putPart(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	number, _ := strconv.Atoi(q.Get("partNumber"))
	if f.failPart == number {
		http.Error(w, "<Error><Code>InternalError</Code></Error>", http.StatusBadRequest)
		return
	}
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.uploads[q.Get("uploadId")][number] = body
	f.mu.Unlock()
	w.Header().Set("ETag", fmt.Sprintf(`"etag-%d"`, number))
}

func (f *fakeS3) complete(w http.ResponseWriter, r *http.Request, key string) {
	var req struct {
		Parts []struct {
			PartNumber int
			ETag       string
		} `xml:"Part"`
	}
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	parts := f.uploads[r.URL.Query().Get("uploadId")]
	if !sort.SliceIsSorted(req.Parts, func(i, j int) bool { return req.Parts[i].PartNumber < req.Parts[j].PartNumber }) ||
		len(req.Parts) != len(parts) {
		http.Error(w, "<Error><Code>InvalidPartOrder</Code></Error>", http.StatusBadRequest)
		return
	}
	var data bytes.Buffer
	for _, part := range req.Parts {
		data.Write(parts[part.PartNumber])
	}
	f.objects[key] = data.Bytes()
	w.Header().Set("X-Amz-Version-Id", "multipart-version")
	_, _ = fmt.Fprint(w, `<CompleteMultipartUploadResult><ETag>"done"</ETag></CompleteMultipartUploadResult>`)
}

func newTestStorage(t *testing.T, fake *fakeS3, transfer Transfer) *Storage {
	t.Helper()
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	storage, err := New(context.Background(), &Config{
		Region: "us-east-1", Endpoint: server.URL, AccessKeyID: "test", SecretAccessKey: "test",
		UsePathStyle: true, Transfer: transfer,
	})
	if err != nil {
		t.Fatal(err)
	}

	storage.transfer = transfer
	return storage
}

func randomBytes(n int) []byte {
	data := make([]byte, n)
	_, _ = rand.Read(data)
	return data
}

func TestOpenSourceReadsRangesInOrder(t *testing.T) {
	fake := newFakeS3()
	fake.versionOK = "v1"
	data := randomBytes(1000)
	fake.objects["raw/deals.csv"] = data
	storage := newTestStorage(t, fake, Transfer{DownloadPartSize: 64, DownloadConcurrency: 4})

	body, err := storage.OpenSource(context.Background(), URI{Bucket: "raw", Key: "deals.csv"},
		models.Source{VersionID: "v1", SizeBytes: int64(len(data))})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	_ = body.Close()
	if !bytes.Equal(got, data) {
		t.Fatal("ranged read differs from the object")
	}
	if n := fake.ranges.Load(); n != 16 {
		t.Fatalf("ranges = %d, want 16", n)
	}
}

func TestOpenSourceRangeErrorIsReturned(t *testing.T) {
	fake := newFakeS3()
	fake.versionOK = "v2"
	fake.objects["raw/deals.csv"] = randomBytes(1000)
	storage := newTestStorage(t, fake, Transfer{DownloadPartSize: 64, DownloadConcurrency: 4})
	body, err := storage.OpenSource(context.Background(), URI{Bucket: "raw", Key: "deals.csv"},
		models.Source{VersionID: "v1", SizeBytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(body); err == nil {
		t.Fatal("expected an error for a changed object version")
	}
	_ = body.Close()
}

func TestOpenSourceCloseEarly(t *testing.T) {
	fake := newFakeS3()
	fake.objects["raw/deals.csv"] = randomBytes(4096)
	storage := newTestStorage(t, fake, Transfer{DownloadPartSize: 64, DownloadConcurrency: 4})
	body, err := storage.OpenSource(context.Background(), URI{Bucket: "raw", Key: "deals.csv"},
		models.Source{ETag: "x", SizeBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(body, make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	_ = body.Close()
}

func TestUploadSmallUsesPut(t *testing.T) {
	fake := newFakeS3()
	storage := newTestStorage(t, fake, Transfer{UploadPartSize: 1024, UploadConcurrency: 2})
	data := randomBytes(100)
	revision, err := storage.Upload(context.Background(), URI{Bucket: "curated", Key: "a.parquet"}, bytes.NewReader(data), "x")
	if err != nil {
		t.Fatal(err)
	}
	if want := (models.ObjectRevision{ETag: "put"}); revision != want {
		t.Fatalf("revision %+v, want %+v", revision, want)
	}
	if !bytes.Equal(fake.objects["curated/a.parquet"], data) {
		t.Fatal("object differs")
	}
}

func TestUploadMultipart(t *testing.T) {
	for _, size := range []int{1024, 1025, 5000, 10 * 1024} {
		fake := newFakeS3()
		storage := newTestStorage(t, fake, Transfer{UploadPartSize: 1024, UploadConcurrency: 3})
		data := randomBytes(size)

		body := io.MultiReader(bytes.NewReader(data[:size/3]), bytes.NewReader(data[size/3:]))
		revision, err := storage.Upload(context.Background(), URI{Bucket: "curated", Key: "a.parquet"}, body, "x")
		if err != nil {
			t.Fatal(err)
		}
		if want := (models.ObjectRevision{VersionID: "multipart-version", ETag: "done"}); revision != want {
			t.Fatalf("size %d: revision %+v, want %+v", size, revision, want)
		}
		if !bytes.Equal(fake.objects["curated/a.parquet"], data) {
			t.Fatalf("size %d: object differs", size)
		}
	}
}

func TestUploadAbortsOnBodyError(t *testing.T) {
	fake := newFakeS3()
	storage := newTestStorage(t, fake, Transfer{UploadPartSize: 1024, UploadConcurrency: 2})
	body := io.MultiReader(bytes.NewReader(randomBytes(3000)), errReader{})
	_, err := storage.Upload(context.Background(), URI{Bucket: "curated", Key: "a.parquet"}, body, "x")
	if err == nil {
		t.Fatal("expected an error")
	}
	if _, ok := fake.objects["curated/a.parquet"]; ok {
		t.Fatal("object must not be created")
	}
	if fake.aborted.Load() != 1 {
		t.Fatal("multipart upload must be aborted")
	}
}

func TestUploadAbortsOnPartError(t *testing.T) {
	fake := newFakeS3()
	fake.failPart = 2
	storage := newTestStorage(t, fake, Transfer{UploadPartSize: 1024, UploadConcurrency: 2})
	_, err := storage.Upload(context.Background(), URI{Bucket: "curated", Key: "a.parquet"}, bytes.NewReader(randomBytes(8000)), "x")
	if err == nil {
		t.Fatal("expected an error")
	}
	if _, ok := fake.objects["curated/a.parquet"]; ok {
		t.Fatal("object must not be created")
	}
	if fake.aborted.Load() != 1 {
		t.Fatal("multipart upload must be aborted")
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("parse failed") }
