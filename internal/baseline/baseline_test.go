//go:build integration

package baseline

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

func TestGeneratorBaseline(t *testing.T) {
	input, output := os.Getenv("BASELINE_CURATED_PARQUET"), os.Getenv("BASELINE_CASHFLOW_INPUT")
	if input == "" || output == "" {
		t.Skip("set BASELINE_CURATED_PARQUET and BASELINE_CASHFLOW_INPUT to replay the generated input")
	}
	data, err := os.ReadFile(input)
	if err != nil {
		t.Fatal(err)
	}
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	deals, err := readDeals(data)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(deals)) != file.NumRows() {
		t.Fatalf("decoded %d deals, expected %d", len(deals), file.NumRows())
	}
	t.Logf("stage=parquet_decode elapsed=%s deals=%d bytes=%d row_groups=%d",
		time.Since(start), len(deals), len(data), len(file.RowGroups()))

	out, err := os.Create(output)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	writer := bufio.NewWriter(out)
	for _, deal := range deals {
		if _, err := fmt.Fprintln(writer, deal.Line()); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}
