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
	"strings"
	"sync"
	"testing"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
)

type golden struct {
	Deals    []models.Deal
	Rejected []models.RejectedDeal
}

func loadGolden(t *testing.T, name string) golden {
	t.Helper()
	raw, err := fs.ReadFile(os.DirFS("testdata"), name)
	if err != nil {
		t.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	return g
}

type captureSink struct {
	mu       sync.Mutex
	deals    []models.Deal
	rejected []models.RejectedDeal
	batches  int
}

type captureBatch struct {
	deals []models.Deal
}

func (s *captureSink) NewBatch() BatchSink { return &captureBatch{} }

func (b *captureBatch) Deal(d *models.Deal) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	var copied models.Deal
	if err := json.Unmarshal(raw, &copied); err != nil {
		return err
	}
	b.deals = append(b.deals, copied)
	return nil
}

func (b *captureBatch) Discard() { b.deals = nil }

func (b *captureBatch) Flush() error { return nil }

func (s *captureSink) Commit(batch BatchSink, rejected []models.RejectedDeal) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := batch.(*captureBatch)
	s.deals = append(s.deals, b.deals...)
	s.rejected = append(s.rejected, rejected...)
	b.deals = nil
	s.batches++
	return nil
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func parseWith(t *testing.T, opts Options, in Input) (*captureSink, Summary, error) {
	t.Helper()
	sink := &captureSink{}
	summary, err := NewParser(discardLogger(), opts).Parse(context.Background(), in, sink)
	return sink, summary, err
}

func assertGolden(t *testing.T, want golden, got *captureSink) {
	t.Helper()
	normalizeLists(want.Deals)
	normalizeLists(got.deals)
	if len(got.deals) != len(want.Deals) || len(got.rejected) != len(want.Rejected) {
		t.Fatalf("got %d deals / %d rejected, want %d / %d",
			len(got.deals), len(got.rejected), len(want.Deals), len(want.Rejected))
	}
	for i := range want.Deals {
		if !reflect.DeepEqual(got.deals[i], want.Deals[i]) {
			t.Fatalf("deal %d differs:\n got %s\nwant %s", i, dump(got.deals[i]), dump(want.Deals[i]))
		}
	}
	for i := range want.Rejected {
		if !reflect.DeepEqual(got.rejected[i], want.Rejected[i]) {
			t.Fatalf("rejected %d differs:\n got %s\nwant %s", i, dump(got.rejected[i]), dump(want.Rejected[i]))
		}
	}
}

func normalizeLists(deals []models.Deal) {
	for i := range deals {
		d := &deals[i]
		for _, p := range []*[]int64{&d.InterestPayment, &d.PrincipalPaymentDates, &d.RepricingDtSchedule,
			&d.RepricingDtRateScheduleDates, &d.RepricingDtRateScheduleFixedDates} {
			if len(*p) == 0 {
				*p = nil
			}
		}
		for _, p := range []*[]float64{&d.PrincipalPaymentAmounts, &d.RepricingDtRateScheduleRates,
			&d.RepricingDtRateScheduleFixedRates} {
			if len(*p) == 0 {
				*p = nil
			}
		}
	}
}

func dump(v any) string {
	raw, _ := json.Marshal(v)
	return string(raw)
}

var csvFixtures = []struct{ input, golden string }{
	{"../../../deals.csv", "deals.golden.json"},
	{"testdata/edge_cases.csv", "edge_cases.golden.json"},
}

func TestCSVMatchesGolden(t *testing.T) {
	variants := []Options{
		{Workers: 1, ChunkSize: 1 << 20},
		{Workers: 4, ChunkSize: 64},
		{Workers: 8, ChunkSize: 1000, BatchRows: 3},
		{Workers: 3, ChunkSize: 7, BatchRows: 1},
	}
	for _, fixture := range csvFixtures {
		src, err := os.ReadFile(fixture.input)
		if err != nil {
			t.Fatal(err)
		}
		want := loadGolden(t, fixture.golden)
		for _, opts := range variants {
			for _, sequential := range []bool{false, true} {
				name := fmt.Sprintf("%s/w%d/c%d/seq=%v", fixture.golden, opts.Workers, opts.ChunkSize, sequential)
				t.Run(name, func(t *testing.T) {
					got, _, err := parseWith(t, opts, Input{
						Body: bytes.NewReader(src), Format: models.FormatCSV, Sequential: sequential,
					})
					if err != nil {
						t.Fatal(err)
					}
					assertGolden(t, want, got)
				})
			}
		}
	}
}

func TestXLSXMatchesGolden(t *testing.T) {
	src, err := os.ReadFile("testdata/deals.xlsx")
	if err != nil {
		t.Fatal(err)
	}
	want := loadGolden(t, "deals_xlsx.golden.json")
	for _, opts := range []Options{{Workers: 1}, {Workers: 4, BatchRows: 2}} {
		got, _, err := parseWith(t, opts, Input{Body: bytes.NewReader(src), Format: models.FormatXLSX})
		if err != nil {
			t.Fatal(err)
		}
		assertGolden(t, want, got)
	}
}

func TestQuotedCSVNeedsSequentialPath(t *testing.T) {
	src, err := os.ReadFile("../../../deals.csv")
	if err != nil {
		t.Fatal(err)
	}
	quoted := strings.ReplaceAll(string(src), ";RUB;", `;"RUB";`)
	_, _, err = parseWith(t, Options{Workers: 2, ChunkSize: 256}, Input{Body: strings.NewReader(quoted), Format: models.FormatCSV})
	if !errors.Is(err, ErrQuotedCSV) {
		t.Fatalf("expected ErrQuotedCSV, got %v", err)
	}
	got, _, err := parseWith(t, Options{Workers: 2}, Input{Body: strings.NewReader(quoted), Format: models.FormatCSV, Sequential: true})
	if err != nil {
		t.Fatal(err)
	}
	assertGolden(t, loadGolden(t, "deals.golden.json"), got)
}

func TestHeaderErrors(t *testing.T) {
	cases := map[string]string{
		"":                         "read headers: EOF",
		"\n\r\n":                   "read headers: EOF",
		"deal_id;deal_id\n":        "duplicate header: deal_id",
		"deal_id;report_dttm\n1;2": "required headers are missing: discriminator, current_principal_amt, maturity_dttm, rate_type_cd, interest_rate, day_convention_cd",
	}
	for input, want := range cases {
		for _, sequential := range []bool{false, true} {
			_, _, err := parseWith(t, Options{}, Input{Body: strings.NewReader(input), Format: models.FormatCSV, Sequential: sequential})
			if err == nil || err.Error() != want {
				t.Errorf("input %q sequential=%v: got %v, want %q", input, sequential, err, want)
			}
		}
	}
}

func TestWarningsAreCounted(t *testing.T) {
	src, err := os.ReadFile("../../../deals.csv")
	if err != nil {
		t.Fatal(err)
	}
	_, summary, err := parseWith(t, Options{Workers: 4, ChunkSize: 128}, Input{Body: bytes.NewReader(src), Format: models.FormatCSV})
	if err != nil {
		t.Fatal(err)
	}

	if summary.Warnings != 1 {
		t.Fatalf("warnings = %d, want 1", summary.Warnings)
	}
}

type failingSink struct{ captureSink }

func (s *failingSink) Commit(BatchSink, []models.RejectedDeal) error { return errors.New("disk full") }

func TestSinkErrorStopsParsing(t *testing.T) {
	src, err := os.ReadFile("../../../deals.csv")
	if err != nil {
		t.Fatal(err)
	}
	_, err = NewParser(discardLogger(), Options{Workers: 4, ChunkSize: 64}).
		Parse(context.Background(), Input{Body: bytes.NewReader(src), Format: models.FormatCSV}, &failingSink{})
	if err == nil || err.Error() != "disk full" {
		t.Fatalf("got %v, want disk full", err)
	}
}

func TestXLSXDealsMatchCSV(t *testing.T) {
	csvDeals := map[int64]models.Deal{}
	for _, d := range loadGolden(t, "deals.golden.json").Deals {
		csvDeals[*d.DealID] = d
	}
	xlsx := loadGolden(t, "deals_xlsx.golden.json")
	if len(xlsx.Deals) != 24 {
		t.Fatalf("xlsx deals = %d, want 24", len(xlsx.Deals))
	}
	normalizeLists(xlsx.Deals)
	for _, d := range xlsx.Deals {
		want := []models.Deal{csvDeals[*d.DealID]}
		want[0].SourceRow = d.SourceRow
		normalizeLists(want)
		if !reflect.DeepEqual(d, want[0]) {
			t.Fatalf("deal %d differs:\n got %s\nwant %s", *d.DealID, dump(d), dump(want[0]))
		}
	}
}

func TestExcelIntegers(t *testing.T) {
	cases := []struct {
		value   string
		bitSize int
		want    int64
		ok      bool
	}{
		{"4", 64, 4, true},
		{"4.0", 64, 4, true},
		{"1.5E+6", 64, 1500000, true},
		{"-7.0", 64, -7, true},
		{"4.5", 64, 0, false},
		{"9007199254740992", 64, 9007199254740992, true},
		{"9.007199254740994E+15", 64, 0, false},
		{"2147483647.0", 32, 2147483647, true},
		{"2147483648.0", 32, 0, false},
		{"-2147483648.0", 32, -2147483648, true},
		{"abc", 64, 0, false},
	}
	excel := rowDecoder{opts: decodeOptions{excel: true}}
	for _, tc := range cases {
		got, err := excel.parseInt(tc.value, tc.bitSize)
		if (err == nil) != tc.ok || (tc.ok && got != tc.want) {
			t.Errorf("parseInt(%q, %d) = %d, %v; want %d, ok=%v", tc.value, tc.bitSize, got, err, tc.want, tc.ok)
		}
	}
	csv := rowDecoder{}
	if _, err := csv.parseInt("4.0", 64); err == nil {
		t.Error("CSV must not accept 4.0 as an integer")
	}
}
