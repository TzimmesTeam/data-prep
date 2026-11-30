package prep

import (
	"fmt"
	"log/slog"
	"strings"
)

type layout struct {
	width     int
	positions []field
}

func buildLayout(headers []string, log *slog.Logger) (layout, error) {
	l := layout{width: len(headers), positions: make([]field, len(headers))}
	seen := [numFields]bool{}
	for i, header := range headers {
		l.positions[i] = numFields
		header = strings.TrimSpace(strings.TrimPrefix(header, "\ufeff"))
		if header == "" {
			continue
		}
		f, known := knownHeaderIndex[header]
		if !known {
			log.Warn("ignoring unknown header", "header", header, "position", i+1)
			continue
		}
		if seen[f] {
			return layout{}, fmt.Errorf("duplicate header: %s", header)
		}
		seen[f] = true
		l.positions[i] = f
	}
	missing := make([]string, 0, len(requiredFields))
	for _, f := range requiredFields {
		if !seen[f] {
			missing = append(missing, f.name())
		}
	}
	if len(missing) > 0 {
		return layout{}, fmt.Errorf("required headers are missing: %s", strings.Join(missing, ", "))
	}
	return l, nil
}

func (d *rowDecoder) setRow(row []string, l *layout) {
	d.reset()
	n := min(len(row), l.width)
	for i := 0; i < n; i++ {
		if f := l.positions[i]; f < numFields {
			d.vals[f] = trimSpace(row[i])
		}
	}
}

func (d *rowDecoder) setLine(line string, l *layout) int {
	d.reset()
	count := 0
	for {
		i := strings.IndexByte(line, ';')
		value := line
		if i >= 0 {
			value = line[:i]
		}
		if count < l.width {
			if f := l.positions[count]; f < numFields {
				d.vals[f] = trimSpace(value)
			}
		}
		count++
		if i < 0 {
			return count
		}
		line = line[i+1:]
	}
}
