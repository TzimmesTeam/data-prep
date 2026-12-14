package prep

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
	prepparser "github.com/TzimmesTeam/data-prep/internal/handler/prep"
	s3storage "github.com/TzimmesTeam/data-prep/internal/storage/s3"
	"github.com/parquet-go/parquet-go"
)

type memStore struct {
	mu        sync.Mutex
	src       []byte
	objects   map[string][]byte
	failAfter int
	failAtEOF bool
}

func (m *memStore) HeadSource(context.Context, s3storage.URI) (models.Source, error) {
	return models.Source{Revision: "r", ETag: "r", SizeBytes: int64(len(m.src))}, nil
}

func (m *memStore) OpenSource(context.Context, s3storage.URI, models.Source) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(m.src)), nil
}

func (m *memStore) Upload(_ context.Context, uri s3storage.URI, body io.Reader, _ string) (models.ObjectRevision, error) {
	if m.failAfter > 0 {
		if _, err := io.CopyN(io.Discard, body, int64(m.failAfter)); err != nil {
			return models.ObjectRevision{}, err
		}
		return models.ObjectRevision{}, errors.New("upload failed")
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return models.ObjectRevision{}, err
	}
	if m.failAtEOF {
		return models.ObjectRevision{}, errors.New("upload failed")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.objects == nil {
		m.objects = map[string][]byte{}
	}
	m.objects[uri.String()] = data
	return models.ObjectRevision{VersionID: uri.Bucket + "-version", ETag: uri.Bucket + "-etag"}, nil
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

var testDelivery = models.Delivery{
	Bucket: "raw", Key: "source=core_banking/ingest_date=2026-11-16/snapshot_id=ab12/deals.csv",
	Source: "core_banking", IngestDate: "2026-11-16", SnapshotID: "ab12",
}

const (
	curatedURI    = "s3://curated/source=core_banking/ingest_date=2026-11-16/snapshot_id=ab12/deals.parquet"
	quarantineURI = "s3://quarantine/source=core_banking/ingest_date=2026-11-16/snapshot_id=ab12/deals.parquet"
)

func newTestService(store ObjectStore, parserOpts prepparser.Options, opts Options) *Service {
	return New(store, prepparser.NewParser(discardLogger(), parserOpts),
		Buckets{Curated: "curated", Quarantine: "quarantine"}, opts, discardLogger())
}

func readRows[T any](t *testing.T, data []byte) []T {
	t.Helper()
	reader := parquet.NewGenericReader[T](bytes.NewReader(data))
	defer func() { _ = reader.Close() }()
	rows := make([]T, reader.NumRows())
	n, err := reader.Read(rows)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	return rows[:n]
}

type golden struct {
	Deals    []models.Deal
	Rejected []models.RejectedDeal
}

func loadGoldenAny(tb testing.TB) []models.Deal {
	raw, err := os.ReadFile("../../handler/prep/testdata/deals.golden.json")
	if err != nil {
		tb.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(raw, &g); err != nil {
		tb.Fatal(err)
	}
	return g.Deals
}

func loadGolden(t *testing.T, name string) golden {
	t.Helper()
	raw, err := fs.ReadFile(os.DirFS("../../handler/prep/testdata"), name)
	if err != nil {
		t.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	for i := range g.Deals {
		ensureLists(&g.Deals[i])
	}
	return g
}

func ensureLists(d *models.Deal) {
	for _, p := range []*[]int64{&d.InterestPayment, &d.PrincipalPaymentDates, &d.RepricingDtSchedule,
		&d.RepricingDtRateScheduleDates, &d.RepricingDtRateScheduleFixedDates} {
		if *p == nil {
			*p = []int64{}
		}
	}
	for _, p := range []*[]float64{&d.PrincipalPaymentAmounts, &d.RepricingDtRateScheduleRates,
		&d.RepricingDtRateScheduleFixedRates} {
		if *p == nil {
			*p = []float64{}
		}
	}
}

func TestPrepWritesGoldenParquet(t *testing.T) {
	cases := []struct{ input, golden string }{
		{"deals.csv", "deals.golden.json"},
		{"internal/handler/prep/testdata/edge_cases.csv", "edge_cases.golden.json"},
	}
	for _, tc := range cases {
		for _, compression := range []string{"", "none", "zstd"} {
			t.Run(tc.golden+"/"+compression, func(t *testing.T) {
				checkGoldenParquet(t, tc.input, tc.golden, compression)
			})
		}
	}
}

func checkGoldenParquet(t *testing.T, input, goldenName, compression string) {
	src, err := fs.ReadFile(os.DirFS("../../.."), input)
	if err != nil {
		t.Fatal(err)
	}
	store := &memStore{src: src}
	svc := newTestService(store, prepparser.Options{Workers: 4, ChunkSize: 512}, Options{Compression: compression})
	result, err := svc.Prep(context.Background(), &testDelivery)
	if err != nil {
		t.Fatal(err)
	}
	want := loadGolden(t, goldenName)
	deals := readRows[models.Deal](t, store.objects[curatedURI])
	for i := range deals {
		ensureLists(&deals[i])
	}
	if !reflect.DeepEqual(deals, want.Deals) {
		t.Fatalf("curated rows differ from golden")
	}
	wantStats := models.Stats{DealsIn: len(want.Deals) + len(want.Rejected), DealsOK: len(want.Deals), DealsRejected: len(want.Rejected)}
	if result.Stats != wantStats {
		t.Fatalf("stats %+v, want %+v", result.Stats, wantStats)
	}
	if result.CuratedURI != curatedURI {
		t.Fatalf("curated URI %q, want %q", result.CuratedURI, curatedURI)
	}
	if wantRevision := (models.ObjectRevision{VersionID: "curated-version", ETag: "curated-etag"}); result.CuratedRevision != wantRevision {
		t.Fatalf("curated revision %+v, want %+v", result.CuratedRevision, wantRevision)
	}
	quarantine, ok := store.objects[quarantineURI]
	if len(want.Rejected) == 0 {
		if ok || result.QuarantineURI != "" {
			t.Fatal("quarantine must not be written without rejected rows")
		}
		return
	}
	if got := readRows[models.RejectedDeal](t, quarantine); !reflect.DeepEqual(got, want.Rejected) {
		t.Fatalf("quarantine rows differ from golden")
	}
}

func TestCuratedSchemaUnchanged(t *testing.T) {
	src, err := os.ReadFile("../../../deals.csv")
	if err != nil {
		t.Fatal(err)
	}
	store := &memStore{src: src}
	if _, prepErr := newTestService(store, prepparser.Options{}, Options{}).Prep(context.Background(), &testDelivery); prepErr != nil {
		t.Fatal(prepErr)
	}
	data := store.objects[curatedURI]
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := file.Schema().String(), parquet.SchemaOf(models.Deal{}).String(); got != want {
		t.Fatalf("schema differs:\n%s\nwant\n%s", got, want)
	}
}

func TestCuratedRowGroupTarget(t *testing.T) {
	src, err := os.ReadFile("../../../deals.csv")
	if err != nil {
		t.Fatal(err)
	}
	store := &memStore{src: src}
	svc := newTestService(store, prepparser.Options{}, Options{RowGroupRows: 16})
	if _, prepErr := svc.Prep(context.Background(), &testDelivery); prepErr != nil {
		t.Fatal(prepErr)
	}
	data := store.objects[curatedURI]
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	got := make([]int64, 0, len(file.RowGroups()))
	for _, group := range file.RowGroups() {
		got = append(got, group.NumRows())
	}
	want := []int64{16, 16, 16, 7}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("row groups %v, want %v", got, want)
	}
}

func TestPrepAllRejectedWritesEmptyCurated(t *testing.T) {
	src := "report_dttm;deal_id;discriminator;current_principal_amt;maturity_dttm;rate_type_cd;interest_rate;day_convention_cd\n" +
		"31.08.2022;1;LOAN;1;01.01.2030;FIXED;0.1;ACT/365\n"
	store := &memStore{src: []byte(src)}
	result, err := newTestService(store, prepparser.Options{}, Options{}).Prep(context.Background(), &testDelivery)
	if err != nil {
		t.Fatal(err)
	}
	if result.Stats.DealsOK != 0 || result.Stats.DealsRejected != 1 {
		t.Fatalf("stats %+v", result.Stats)
	}
	if rows := readRows[models.Deal](t, store.objects[curatedURI]); len(rows) != 0 {
		t.Fatalf("curated has %d rows", len(rows))
	}
	if rows := readRows[models.RejectedDeal](t, store.objects[quarantineURI]); len(rows) != 1 {
		t.Fatalf("quarantine has %d rows", len(rows))
	}
}

func TestPrepQuotedCSVFallsBackToSequential(t *testing.T) {
	src, err := os.ReadFile("../../../deals.csv")
	if err != nil {
		t.Fatal(err)
	}
	quoted := strings.ReplaceAll(string(src), ";RUB;", `;"RUB";`)
	store := &memStore{src: []byte(quoted)}
	svc := newTestService(store, prepparser.Options{Workers: 4, ChunkSize: 256}, Options{})
	result, err := svc.Prep(context.Background(), &testDelivery)
	if err != nil {
		t.Fatal(err)
	}
	if result.Stats.DealsOK != 55 {
		t.Fatalf("stats %+v", result.Stats)
	}
	if rows := readRows[models.Deal](t, store.objects[curatedURI]); len(rows) != 55 {
		t.Fatalf("curated has %d rows", len(rows))
	}
}

func TestPrepUploadFailureIsReported(t *testing.T) {
	src := benchCSV(t, 20000)
	store := &memStore{src: src, failAfter: 1 << 16}
	_, err := newTestService(store, prepparser.Options{Workers: 4, ChunkSize: 1 << 16}, Options{}).Prep(context.Background(), &testDelivery)
	if err == nil {
		t.Fatal("expected an upload error")
	}
	if _, ok := store.objects[curatedURI]; ok {
		t.Fatal("curated object must not exist")
	}
}

func TestPrepFailureAfterReadingEntireUpload(t *testing.T) {
	src, err := os.ReadFile("../../../deals.csv")
	if err != nil {
		t.Fatal(err)
	}
	store := &memStore{src: src, failAtEOF: true}
	svc := newTestService(store, prepparser.Options{}, Options{})
	if _, err := svc.Prep(context.Background(), &testDelivery); err == nil || err.Error() != "upload failed" {
		t.Fatalf("got error %v, want upload failure", err)
	}
}

func benchCSV(tb testing.TB, n int) []byte {
	tb.Helper()
	raw, err := os.ReadFile("../../../deals.csv")
	if err != nil {
		tb.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	var buf bytes.Buffer
	buf.WriteString(lines[0] + "\n")
	for i := range n {
		fields := strings.Split(lines[1+i%(len(lines)-1)], ";")
		fields[2] = strconv.Itoa(i + 1)
		buf.WriteString(strings.Join(fields, ";") + "\n")
	}
	return buf.Bytes()
}

type discardStore struct{ memStore }

func (d *discardStore) Upload(_ context.Context, _ s3storage.URI, body io.Reader, _ string) (models.ObjectRevision, error) {
	_, err := io.Copy(io.Discard, body)
	return models.ObjectRevision{}, err
}

func BenchmarkPrep(b *testing.B) {
	const rows = 50000
	src := benchCSV(b, rows)
	cases := []prepparser.Options{
		{Workers: 1},
		{Workers: 4, ChunkSize: 512 << 10},
		{Workers: 0, ChunkSize: 512 << 10},
	}
	for _, opts := range cases {
		b.Run(fmt.Sprintf("workers=%d", opts.Workers), func(b *testing.B) {
			store := &discardStore{memStore{src: src}}
			svc := newTestService(store, opts, Options{})
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := svc.Prep(context.Background(), &testDelivery); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
		})
	}
}

func TestSnapshotDateConsistency(t *testing.T) {
	s := &parquetSink{}
	a, b := int64(0), int64(86400)
	batch := s.NewBatch().(*rowGroupBatch)
	if err := batch.Deal(&models.Deal{ReportDt: &a}); err != nil {
		t.Fatal(err)
	}
	if err := batch.Deal(&models.Deal{ReportDt: &b}); err == nil {
		t.Fatal("mixed dates within group")
	}
	s.reportDate = "1970-01-02"
	if err := s.Commit(batch, nil); err == nil {
		t.Fatal("mixed dates across groups")
	}
}
