package prep

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
)

func referenceDate(s string) (int64, bool) {
	d, err := models.ParseDate(s)
	if err != nil {
		return 0, false
	}
	return d.Unix(), true
}

func TestParseDateUnixMatchesTimeParse(t *testing.T) {
	start := time.Date(1600, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2400, 12, 31, 0, 0, 0, 0, time.UTC)
	for day := start; !day.After(end); day = day.AddDate(0, 0, 1) {
		for _, layout := range []string{"2006-01-02", "02.01.2006", "02/01/2006"} {
			s := day.Format(layout)
			got, ok := parseDateUnix(s)
			if !ok || got != day.Unix() {
				t.Fatalf("%s: got %d %v, want %d", s, got, ok, day.Unix())
			}
		}
	}
	invalid := []string{
		"", "2022-1-01", "1.01.2022", "31.02.2021", "29.02.2023", "29.02.1900", "00.01.2022",
		"01.00.2022", "01.13.2022", "2022-13-01", "2026-13-45", "2022/01/01", "01-01-2022",
		"01.01/2022", "01.01.22", "2022-01-01 ", " 2022-01-01", "2O22-01-01", "+1.01.2022",
		"2022-01-0a", "01.01.-022", "0000-01-01x", "31.04.2022", "32.01.2022",
	}
	for _, s := range invalid {
		_, wantOK := referenceDate(s)
		if _, ok := parseDateUnix(s); ok != wantOK {
			t.Errorf("%q: ok=%v, time.Parse ok=%v", s, ok, wantOK)
		}
	}
	for _, s := range []string{"0000-01-01", "29.02.2000", "29/02/2400", "9999-12-31"} {
		want, wantOK := referenceDate(s)
		got, ok := parseDateUnix(s)
		if ok != wantOK || got != want {
			t.Errorf("%q: got %d %v, want %d %v", s, got, ok, want, wantOK)
		}
	}
}

func FuzzParseDateUnix(f *testing.F) {
	for _, s := range []string{"2022-12-31", "31.12.2022", "31/12/2022", "29.02.2024", "00.00.0000"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		want, wantOK := referenceDate(s)
		got, ok := parseDateUnix(s)
		if ok != wantOK || got != want {
			t.Fatalf("%q: got %d %v, want %d %v", s, got, ok, want, wantOK)
		}
	})
}

func TestDayOfMonth(t *testing.T) {
	for sec := int64(-3e10); sec < 3e10; sec += 86400*37 + 3600 {
		midnight := sec - ((sec%86400)+86400)%86400
		if got, want := int(dayOfMonth(midnight)), time.Unix(midnight, 0).UTC().Day(); got != want {
			t.Fatalf("%d: got %d, want %d", midnight, got, want)
		}
	}
}

func referenceExcel(serial float64, date1904 bool) (int64, bool) {
	if serial < 1 || serial > maxExcelSerial {
		return 0, false
	}
	days := int(math.Floor(serial))
	if date1904 {
		return time.Date(1904, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, days).Unix(), true
	}
	if days == 60 {
		return 0, false
	}
	if days < 60 {
		return time.Date(1899, 12, 31, 0, 0, 0, 0, time.UTC).AddDate(0, 0, days).Unix(), true
	}
	return time.Date(1899, 12, 30, 0, 0, 0, 0, time.UTC).AddDate(0, 0, days).Unix(), true
}

func TestExcelSerialUnix(t *testing.T) {
	for serial := 0.0; serial <= maxExcelSerial+2; serial += 0.75 {
		for _, date1904 := range []bool{false, true} {
			want, wantOK := referenceExcel(serial, date1904)
			got, ok := excelSerialUnix(serial, date1904)
			if ok != wantOK || got != want {
				t.Fatalf("%v/%v: got %d %v, want %d %v", serial, date1904, got, ok, want, wantOK)
			}
		}
	}
}

func FuzzTrimAndFields(f *testing.F) {
	for _, s := range []string{"", " a ", "\t2022-01-01  2022-02-01\r", "ипотека ", "\u0085x ", "a\vb\fc"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if got, want := trimSpace(s), strings.TrimSpace(s); got != want {
			t.Fatalf("trimSpace(%q) = %q, want %q", s, got, want)
		}
		var got []string
		forEachField(s, func(part string) { got = append(got, part) })
		want := strings.Fields(s)
		if len(want) == 0 {
			want = nil
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("fields(%q) = %q, want %q", s, got, want)
		}
	})
}

func TestPeriodEncodingBounds(t *testing.T) {
	for _, v := range []string{"1000000M", "1000001M", "1537228672809129302Y", "9223372036854775807W", "333334Q", "2146483648D"} {
		if _, err := parsePeriod(v, false); err == nil {
			t.Errorf("%s unexpectedly accepted", v)
		}
	}
	for v, want := range map[string]int32{"1D": 1000001, "999999M": 999999, "-1W": -1000007} {
		if got, err := parsePeriod(v, true); err != nil || got != want {
			t.Errorf("%s: %v %v", v, got, err)
		}
	}
}
