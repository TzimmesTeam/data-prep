package prep

import "math"

const secondsPerDay = 86400

func parseDateUnix(s string) (int64, bool) {
	if len(s) != 10 {
		return 0, false
	}
	var year, month, day int
	var ok bool
	switch {
	case s[4] == '-' && s[7] == '-':
		year, ok = digits(s[0:4])
		month, ok = digitsAnd(ok, s[5:7])
		day, ok = digitsAnd(ok, s[8:10])
	case (s[2] == '.' && s[5] == '.') || (s[2] == '/' && s[5] == '/'):
		day, ok = digits(s[0:2])
		month, ok = digitsAnd(ok, s[3:5])
		year, ok = digitsAnd(ok, s[6:10])
	default:
		return 0, false
	}
	if !ok || month < 1 || month > 12 || day < 1 || day > daysIn(month, year) {
		return 0, false
	}
	return daysFromCivil(year, month, day) * secondsPerDay, true
}

func digits(s string) (int, bool) {
	value := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		value = value*10 + int(c-'0')
	}
	return value, true
}

func digitsAnd(ok bool, s string) (int, bool) {
	if !ok {
		return 0, false
	}
	return digits(s)
}

func daysIn(month, year int) int {
	switch month {
	case 2:
		if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	default:
		return 31
	}
}

func daysFromCivil(year, month, day int) int64 {
	if month <= 2 {
		year--
	}
	era := floorDiv(year, 400)
	yoe := year - era*400
	m := month + 9
	if month > 2 {
		m = month - 3
	}
	doy := (153*m+2)/5 + day - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era)*146097 + int64(doe) - 719468
}

func dayOfMonth(sec int64) int32 {
	days := sec / secondsPerDay
	if sec%secondsPerDay < 0 {
		days--
	}
	z := days + 719468
	era := z / 146097
	if z < 0 && z%146097 != 0 {
		era--
	}
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	day := doy - (153*mp+2)/5 + 1
	if day < 1 || day > 31 {
		return 1
	}
	return int32(day)
}

func floorDiv(a, b int) int {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

const (
	maxExcelSerial = 2958465

	excelEpochOffset = 25569

	excel1904Offset = 1462
)

func excelSerialUnix(serial float64, date1904 bool) (int64, bool) {
	if serial < 1 || serial > maxExcelSerial || math.IsNaN(serial) {
		return 0, false
	}
	days := int64(math.Floor(serial))
	switch {
	case date1904:
		days += excel1904Offset
	case days == 60:
		return 0, false // Excel's fictional 1900-02-29
	case days < 60:

		days++
	}
	return (days - excelEpochOffset) * secondsPerDay, true
}
