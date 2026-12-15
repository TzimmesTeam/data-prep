package prep

import (
	"bytes"
	"testing"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
	prepparser "github.com/TzimmesTeam/data-prep/internal/handler/prep"
	"github.com/parquet-go/parquet-go"
)

func TestFinancialInputRoundTrip(t *testing.T) {
	const schedule = "2024-06-30,20 2024-03-31,10 2024-06-30,20"
	store := &memStore{src: []byte("deal_id;report_dttm;discriminator;current_principal_amt;maturity_dttm;rate_type_cd;interest_rate;day_convention_cd;deal_dttm;value_dttm;accrued_interest;repricing_rule_first_event_flg;behavior_model_cd;principal_payment\n" +
		"1;2024-01-01;SIMPLE;100;2025-01-01;FIXED;0.05;ACT/365;2023-01-01;2023-12-31;;0;MODEL;" + schedule + "\n" +
		"2;2024-01-01;SIMPLE;100;2025-01-01;FIXED;0.05;ACT/365;2023-01-01;;0;;;\n")}
	service := newTestService(store, prepparser.Options{Workers: 2, ChunkSize: 64}, Options{})
	if _, err := service.Prep(t.Context(), &testDelivery); err != nil {
		t.Fatal(err)
	}
	data := store.objects[curatedURI]
	file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if revision, ok := file.Lookup("source_revision"); !ok || revision != "r" {
		t.Fatal("missing source revision")
	}
	rows := readRows[models.Deal](t, data)
	if len(rows) != 2 || rows[0].SourceRow != 2 || rows[1].SourceRow != 3 {
		t.Fatal("source row identity changed")
	}
	if rows[0].AccruedInterest != nil || rows[1].ValueDt != nil || rows[1].RepricingRuleFirstEventFlg != nil {
		t.Fatal("empty inputs must stay null")
	}
	checkField(t, rows[1].AccruedInterest, 0)
	checkField(t, rows[0].ValueDt, 1703980800)
	checkField(t, rows[0].RepricingRuleFirstEventFlg, 0)
	checkField(t, rows[0].BehaviorModelCd, "MODEL")
	checkField(t, rows[0].SourcePrincipalPayment, schedule)
}

func checkField[Value comparable](test *testing.T, got *Value, want Value) {
	test.Helper()
	if got == nil || *got != want {
		test.Fatalf("expected non-null %v", want)
	}
}
