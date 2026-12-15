package prep

import (
	"strings"
	"testing"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
)

func TestValidateConstraints(t *testing.T) {
	const header = "report_dttm;deal_id;discriminator;current_principal_amt;deal_dttm;maturity_dttm;rate_type_cd;interest_rate;day_convention_cd;"
	const row = "31.08.2022;51;SIMPLE;10000;01.01.2022;01.01.2024;FIXED;0.05;ACT/365;"
	const bounds = "floor_limit_interest_rate;cap_limit_interest_rate"
	const sub = "sub_floor_limit_interest_rate;sub_cap_limit_interest_rate"
	const schedule = "interest_payment_rule_start_dttm;interest_payment_rule_period_cd;interest_payment_rule_day_num"
	for _, tc := range []struct{ name, columns, values, want string }{
		{"inverted before FIXED cleanup", bounds, "0.1;0.01", "floor_limit_interest_rate (0.1) exceeds cap_limit_interest_rate (0.01)"},
		{"zero cap", sub, "0.03;0", "sub_floor_limit_interest_rate (0.03) exceeds sub_cap_limit_interest_rate (0)"},
		{"negative limits", bounds, "-0.01;-0.02", "exceeds cap_limit"},
		{"negative valid", bounds, "-0.02;-0.01", ""},
		{"zero floor", sub, "0;0.03", ""},
		{"equal", bounds, "0;0", ""},
		{"missing floor", bounds, ";-0.1", ""},
		{"missing cap", bounds, "0.1;", ""},
		{"date conflict", "deal_report_dttm", "01.09.2022", "must equal report_dttm"},
		{"flag", "repricing_rule_first_event_flg", "2", "must be 0 or 1"},
		{"sub flag", "sub_repricing_rule_first_event_flg", "-1", "must be 0 or 1"},
		{"calendar starts late", schedule, "02.01.2024;1M;1", "must not be after maturity_dttm"},
		{"bad day", schedule, "01.01.2022;1M;32", "interest_payment_rule_day_num"},
		{"month end", schedule, "01.01.2022;1M;-1", ""},
		{"start day", schedule, "01.01.2022;1M;0", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := header + tc.columns + "\n" + row + tc.values + "\n"
			got, _, err := parseWith(t, Options{}, Input{Body: strings.NewReader(input), Format: models.FormatCSV})
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if len(got.deals) != 1 || len(got.rejected) != 0 {
					t.Fatal(got.rejected)
				}
				return
			}
			if len(got.deals) != 0 || len(got.rejected) != 1 || !strings.Contains(strings.Join(got.rejected[0].Reasons, " "), tc.want) {
				t.Fatalf("expected rejection %q, got %+v", tc.want, got.rejected)
			}
		})
	}
}

func TestValidateConstraintsQuarantine(t *testing.T) {
	t.Parallel()
	const input = `report_dttm;deal_id;discriminator;current_principal_amt;deal_dttm;maturity_dttm;rate_type_cd;interest_rate;day_convention_cd;sub_rate_type_cd;sub_interest_rate;sub_float_indicator;sub_payment_rule_period_cd;sub_payment_rule_start_dttm;sub_cap_limit_interest_rate;sub_floor_limit_interest_rate
31.08.2022;49;SIMPLE;10000;01.01.2022;01.01.2024;FIXED;0.05;ACT/365;FLOAT;-0.031;CBKEY1M;1M;01.01.2022;0.03;0
31.08.2022;50;SIMPLE;10000;01.01.2022;01.01.2024;FIXED;0.05;ACT/365;FLOAT;-0.031;CBKEY1M;1M;01.01.2022;0;0.03
`
	got, _, err := parseWith(t, Options{}, Input{Body: strings.NewReader(input), Format: models.FormatCSV})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.deals) != 1 || *got.deals[0].DealID != 49 || len(got.rejected) != 1 || *got.rejected[0].DealID != "50" || got.rejected[0].Row != 3 {
		t.Fatalf("accepted %d rejected %+v", len(got.deals), got.rejected)
	}
}
