//go:build integration

package prep

import (
	"context"
	"os"
	"testing"
	"time"

	prepparser "github.com/TzimmesTeam/data-prep/internal/handler/prep"
)

func TestGeneratorBaseline(t *testing.T) {
	input, output := os.Getenv("BASELINE_RAW_CSV"), os.Getenv("BASELINE_CURATED_PARQUET")
	if input == "" || output == "" {
		t.Skip("set BASELINE_RAW_CSV and BASELINE_CURATED_PARQUET to replay the generated input")
	}

	csv, err := os.ReadFile(input)
	if err != nil {
		t.Fatal(err)
	}
	store := &memStore{src: csv}
	svc := newTestService(store, prepparser.Options{Workers: 4}, Options{})
	start := time.Now()
	result, err := svc.Prep(context.Background(), &testDelivery)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("stage=prep elapsed=%s deals_in=%d deals_ok=%d deals_rejected=%d",
		time.Since(start), result.Stats.DealsIn, result.Stats.DealsOK, result.Stats.DealsRejected)
	if result.Stats.DealsOK == 0 || (result.Stats.DealsRejected != 0 && os.Getenv("BASELINE_PROFILE") != "coverage") {
		t.Fatalf("expected the valid generator profile, got %+v", result.Stats)
	}
	if err := os.WriteFile(output, store.objects[curatedURI], 0o600); err != nil {
		t.Fatal(err)
	}
}
