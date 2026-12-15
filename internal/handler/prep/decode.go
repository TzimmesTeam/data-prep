package prep

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
)

type decodeOptions struct {
	maiSource string
	excel     bool
	date1904  bool
}

type rowDecoder struct {
	vals    [numFields]string
	opts    decodeOptions
	reasons []string
	arena   arena
	entries []datedNumber
	dateBuf []int64
	numbers []float64
}

func (d *rowDecoder) reset() {
	d.vals = [numFields]string{}
	d.reasons = d.reasons[:0]
}

func (d *rowDecoder) raw(f field) string { return d.vals[f] }

func (d *rowDecoder) add(f field, reason string) { d.addName(f.name(), reason) }

func (d *rowDecoder) addName(name, reason string) {
	d.reasons = append(d.reasons, name+" "+reason)
}

func (d *rowDecoder) string(f field) *string {
	value := d.raw(f)
	if value == "" {
		return nil
	}
	return d.arena.str.one(value)
}

func (d *rowDecoder) enum(f field, allowed map[string]int32) *int32 {
	value := d.raw(f)
	if value == "" {
		return nil
	}
	code, ok := allowed[value]
	if !ok {
		d.add(f, "invalid value: "+value)
		return nil
	}
	return d.arena.i32.one(code)
}

func (d *rowDecoder) currency(f field) *int32 {
	value := d.raw(f)
	if value == "" {
		return nil
	}
	code, ok := currencyCodes[value]
	if !ok {
		d.add(f, "unknown ISO 4217 currency: "+value)
		return nil
	}
	return d.arena.i32.one(code)
}

func (d *rowDecoder) int64(f field) *int64 {
	value := d.raw(f)
	if value == "" {
		return nil
	}
	parsed, err := d.parseInt(value, 64)
	if err != nil {
		d.add(f, "invalid int64: "+value)
		return nil
	}
	return d.arena.i64.one(parsed)
}

func (d *rowDecoder) int32(f field) *int32 {
	value := d.raw(f)
	if value == "" {
		return nil
	}
	parsed, err := d.parseInt(value, 32)
	if err != nil || parsed < math.MinInt32 || parsed > math.MaxInt32 {
		d.add(f, "invalid int32: "+value)
		return nil
	}
	return d.arena.i32.one(int32(parsed))
}

const maxExactFloatInt = 1 << 53

func (d *rowDecoder) parseInt(value string, bitSize int) (int64, error) {
	parsed, err := strconv.ParseInt(value, 10, bitSize)
	if err == nil || !d.opts.excel {
		return parsed, err
	}
	number, floatErr := strconv.ParseFloat(value, 64)
	if floatErr != nil || number != math.Trunc(number) || math.Abs(number) > maxExactFloatInt {
		return 0, err
	}
	limit := math.Ldexp(1, bitSize-1)
	if number < -limit || number >= limit {
		return 0, err
	}
	return int64(number), nil
}

func (d *rowDecoder) float64(f field) *float64 {
	value := d.raw(f)
	if value == "" {
		return nil
	}
	parsed, ok := parseFloat(value)
	if !ok {
		d.add(f, "invalid float64: "+value)
		return nil
	}
	return d.arena.f64.one(parsed)
}

func parseFloat(value string) (float64, bool) {
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
		return 0, false
	}
	return parsed, true
}

func (d *rowDecoder) parseDate(value string) (int64, bool) {
	if unix, ok := parseDateUnix(value); ok {
		return unix, true
	}
	if !d.opts.excel {
		return 0, false
	}
	serial, err := strconv.ParseFloat(value, 64)
	if err != nil || serial <= 0 || math.IsInf(serial, 0) {
		return 0, false
	}
	return excelSerialUnix(serial, d.opts.date1904)
}

func (d *rowDecoder) timestamp(f field) *int64 {
	value := d.raw(f)
	if value == "" {
		return nil
	}
	parsed, ok := d.parseDate(value)
	if !ok {
		d.add(f, "unknown date format: "+value)
		return nil
	}
	return d.arena.i64.one(parsed)
}

func (d *rowDecoder) period(f field) *int32 { return d.periodCode(f, false) }

func (d *rowDecoder) lag(f field) *int32 { return d.periodCode(f, true) }

func (d *rowDecoder) periodCode(f field, signed bool) *int32 {
	value := d.raw(f)
	if value == "" {
		return nil
	}
	parsed, err := parsePeriod(value, signed)
	if err != nil {
		d.add(f, err.Error())
		return nil
	}
	return d.arena.i32.one(parsed)
}

func parsePeriod(value string, signed bool) (int32, error) {
	if value == "ENDDATE" && !signed {
		return 0, nil
	}
	sign := int64(1)
	if strings.HasPrefix(value, "-") {
		if !signed {
			return 0, fmt.Errorf("invalid period: %s", value)
		}
		sign = -1
		value = strings.TrimPrefix(value, "-")
	}
	if len(value) < 2 {
		return 0, fmt.Errorf("invalid period: %s", value)
	}
	unit := value[len(value)-1]
	magnitude, err := strconv.ParseInt(value[:len(value)-1], 10, 64)
	if err != nil || magnitude <= 0 {
		return 0, fmt.Errorf("invalid period: %s", value)
	}
	return encodePeriod(value, unit, magnitude, sign)
}

func encodePeriod(value string, unit byte, magnitude, sign int64) (int32, error) {
	// Values below the day offset represent months. Check before multiplying.
	const monthLimit = 999999
	const dayLimit = 1<<31 - 1 - 1000000
	var offset, factor int64
	limit := int64(monthLimit)
	switch unit {
	case 'M':
		factor = 1
	case 'Y':
		factor = 12
	case 'Q':
		factor = 3
	case 'D':
		offset, factor, limit = 1000000, 1, dayLimit
	case 'W':
		offset, factor, limit = 1000000, 7, dayLimit
	default:
		return 0, fmt.Errorf("invalid period: %s", value)
	}
	if magnitude > limit/factor {
		return 0, fmt.Errorf("period out of range: %s", value)
	}
	code := offset + magnitude*factor
	code *= sign
	if code < -1<<31 || code > 1<<31-1 {
		return 0, fmt.Errorf("period out of int32 range: %s", value)
	}
	return int32(code), nil
}

func (d *rowDecoder) dates(f field) []int64 {
	value := d.raw(f)
	if value == "" {
		return []int64{}
	}
	d.dateBuf = d.dateBuf[:0]
	forEachField(value, func(part string) {
		parsed, ok := d.parseDate(part)
		if !ok {
			d.add(f, "unknown date format: "+part)
			return
		}
		d.dateBuf = append(d.dateBuf, parsed)
	})
	slices.Sort(d.dateBuf)
	return d.arena.i64.copyOf(slices.Compact(d.dateBuf))
}

type datedNumber struct {
	date  int64
	value float64
}

func (d *rowDecoder) datedNumbers(f field) ([]int64, []float64) {
	value := d.raw(f)
	if value == "" {
		return []int64{}, []float64{}
	}
	d.entries = d.entries[:0]
	forEachField(value, func(part string) {
		if strings.Count(part, ",") != 1 {
			d.add(f, "invalid date/number entry: "+part)
			return
		}
		dateValue, numberValue, _ := strings.Cut(part, ",")
		date, dateOK := d.parseDate(dateValue)
		number, numberOK := parseFloat(numberValue)
		if !dateOK || !numberOK {
			d.add(f, "invalid date/number entry: "+part)
			return
		}
		d.entries = append(d.entries, datedNumber{date: date, value: number})
	})
	slices.SortStableFunc(d.entries, func(a, b datedNumber) int {
		switch {
		case a.date < b.date:
			return -1
		case a.date > b.date:
			return 1
		default:
			return 0
		}
	})
	d.dateBuf, d.numbers = d.dateBuf[:0], d.numbers[:0]
	last := 0
	for i, entry := range d.entries {
		if i > 0 && entry.date == d.entries[last].date {
			if entry.value != d.entries[last].value {
				d.add(f, "conflicting values for date "+time.Unix(entry.date, 0).UTC().Format(models.DateLayout))
			}
			continue
		}
		last = i
		d.dateBuf = append(d.dateBuf, entry.date)
		d.numbers = append(d.numbers, entry.value)
	}
	return d.arena.i64.copyOf(d.dateBuf), d.arena.f64.copyOf(d.numbers)
}

func forEachField(value string, fn func(string)) {
	for i := 0; i < len(value); i++ {
		if value[i] >= utf8.RuneSelf {
			for _, part := range strings.Fields(value) {
				fn(part)
			}
			return
		}
	}
	start := -1
	for i := 0; i < len(value); i++ {
		if asciiSpace[value[i]] {
			if start >= 0 {
				fn(value[start:i])
				start = -1
			}
		} else if start < 0 {
			start = i
		}
	}
	if start >= 0 {
		fn(value[start:])
	}
}

var asciiSpace = [256]bool{'\t': true, '\n': true, '\v': true, '\f': true, '\r': true, ' ': true}

func trimSpace(s string) string {
	start, end := 0, len(s)
	for start < end && asciiSpace[s[start]] {
		start++
	}
	for end > start && asciiSpace[s[end-1]] {
		end--
	}
	s = s[start:end]
	if s != "" && (s[0] >= utf8.RuneSelf || s[len(s)-1] >= utf8.RuneSelf) {
		return strings.TrimSpace(s)
	}
	return s
}
