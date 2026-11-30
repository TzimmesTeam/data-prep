package prep

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"unicode"
)

type chunker struct {
	r     io.Reader
	size  int
	carry []byte
	eof   bool
	pool  sync.Pool
}

func newChunker(r io.Reader, size int) *chunker {
	c := &chunker{r: r, size: size}
	c.pool.New = func() any {
		buf := make([]byte, size)
		return &buf
	}
	return c
}

func (c *chunker) next() (*[]byte, []byte, error) {
	if c.eof && len(c.carry) == 0 {
		return nil, nil, nil
	}
	bufp := c.pool.Get().(*[]byte)
	buf := (*bufp)[:cap(*bufp)]
	if len(c.carry) >= len(buf) {

		buf = make([]byte, 2*len(c.carry))
	}
	n := copy(buf, c.carry)
	c.carry = c.carry[:0]
	for {
		if !c.eof {
			m, err := io.ReadFull(c.r, buf[n:])
			n += m
			switch {
			case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF):
				c.eof = true
			case err != nil:
				return nil, nil, err
			}
		}
		data := buf[:n]
		if c.eof {
			*bufp = buf
			if n == 0 {
				c.release(bufp)
				return nil, nil, nil
			}
			return bufp, data, nil
		}
		if i := bytes.LastIndexByte(data, '\n'); i >= 0 {
			c.carry = append(c.carry, data[i+1:]...)
			*bufp = buf
			return bufp, data[:i+1], nil
		}

		grown := make([]byte, 2*len(buf))
		copy(grown, data)
		buf = grown
	}
}

func (c *chunker) release(bufp *[]byte) {
	if cap(*bufp) == c.size {
		c.pool.Put(bufp)
	}
}

func nextLine(data []byte) (line, rest []byte) {
	i := bytes.IndexByte(data, '\n')
	if i < 0 {
		line, rest = data, nil
	} else {
		line, rest = data[:i], data[i+1:]
	}
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line, rest
}

func nextTextLine(text string) (line, rest string) {
	i := strings.IndexByte(text, '\n')
	if i < 0 {
		line, rest = text, ""
	} else {
		line, rest = text[:i], text[i+1:]
	}
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line, rest
}

type csvHeader struct {
	fields []string
	lines  int
}

func readCSVHeader(c *chunker) (csvHeader, *[]byte, []byte, error) {
	header := csvHeader{}
	for {
		bufp, data, err := c.next()
		if err != nil {
			return header, nil, nil, err
		}
		if bufp == nil {
			return header, nil, nil, fmt.Errorf("read headers: %w", io.EOF)
		}
		for len(data) > 0 {
			var line []byte
			line, data = nextLine(data)
			header.lines++
			if len(line) == 0 {
				continue
			}
			if bytes.IndexByte(line, '"') >= 0 {
				c.release(bufp)
				return header, nil, nil, ErrQuotedCSV
			}
			for _, value := range strings.Split(string(line), ";") {
				header.fields = append(header.fields, strings.TrimLeftFunc(value, unicode.IsSpace))
			}
			return header, bufp, data, nil
		}
		c.release(bufp)
	}
}

func (p *Parser) parseCSV(ctx context.Context, in Input, sink Sink) (Summary, error) {
	c := newChunker(in.Body, p.opts.ChunkSize)
	header, bufp, rest, err := readCSVHeader(c)
	if err != nil {
		return Summary{}, err
	}
	lay, err := buildLayout(header.fields, p.log)
	if err != nil {
		c.release(bufp)
		return Summary{}, err
	}
	pl := p.newPipeline(ctx, &lay, decodeOptions{}, in.SizeHint, sink)
	pl.state.records = 1
	pl.state.lines = header.lines
	pl.release = c.release
	return pl.run(func(emit func(*batch) error) error {
		if len(rest) > 0 {
			if err := emit(&batch{data: rest, buf: bufp}); err != nil {
				return err
			}
		} else {
			c.release(bufp)
		}
		for {
			bufp, data, err := c.next()
			if err != nil || bufp == nil {
				return err
			}
			if err := emit(&batch{data: data, buf: bufp}); err != nil {
				return err
			}
		}
	})
}

func (w *worker) processLines(b *batch, res *batchResult, skip map[int]struct{}) error {
	if res != nil && bytes.IndexByte(b.data, '"') >= 0 {
		return ErrQuotedCSV
	}
	text := string(b.data)
	local, line := 0, 0
	for text != "" {
		var raw string
		raw, text = nextTextLine(text)
		line++
		if len(raw) == 0 {
			continue
		}
		record := local
		local++
		if isSkipped(skip, record) {
			continue
		}
		count := w.dec.setLine(raw, w.layout)
		if count != w.layout.width {
			res.rejectFieldCount(record, line, w.dec.raw(fDealID))
			continue
		}
		if err := w.record(record, res); err != nil {
			return err
		}
	}
	if res != nil {
		res.records, res.lines = local, line
	}
	return nil
}
