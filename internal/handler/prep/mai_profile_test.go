package prep

import (
	"github.com/TzimmesTeam/data-prep/internal/domain/models"
	"strings"
	"testing"
)

func TestMAIProfileIsOptIn(t *testing.T) {
	input := "report_dttm;deal_id;discriminator;current_principal_amt;deal_dttm;maturity_dttm;rate_type_cd;interest_rate;day_convention_cd;source_cd;capitalization_flg;coeff_index;current_period_interest_rate;current_period_base_indicator_rate\n31.08.2022;5;ANN;500000;03.11.2020;13.01.2023;FIXED;0.16;ACT/365;PORT_RISKS;1;0.9;0;0.08\n"
	for _, source := range []string{"", "OTHER", "PORT_RISKS"} {
		got, _, err := parseWith(t, Options{MAIProfileSource: source}, Input{Body: strings.NewReader(input), Format: models.FormatCSV})
		if err != nil {
			t.Fatal(err)
		}
		if source != "PORT_RISKS" {
			if len(got.rejected) != 1 {
				t.Fatal("unexpected fallback")
			}
			continue
		}
		if len(got.deals) != 1 {
			t.Fatal(got.rejected)
		}
		d := got.deals[0]
		if *d.RegularPaymentRulePeriodCd != 0 || *d.MAIProfile != 1 || *d.Capitalization != 1 || *d.CoeffIndex != .9 || *d.CurrentPeriodRate != 0 || *d.CurrentPeriodBase != .08 {
			t.Fatal("incorrect MAI fields")
		}
	}
}

func TestPrepaymentSchedule(t *testing.T) {
	const base = "report_dttm;deal_id;discriminator;current_principal_amt;deal_dttm;maturity_dttm;rate_type_cd;interest_rate;day_convention_cd;source_cd;account_cd;prepayment_schedule\n31.08.2022;5;SIMPLE;500000;03.11.2020;13.01.2023;FIXED;0.16;ACT/365;PORT_RISKS;TEST;"
	for _, s := range []string{"2022-10-10,0.15 2022-09-10,0.2", "2022-08-31,0.1", "2023-01-13,0.1", "2022-10-10,1.1", "2022-10-10,-0.1"} {
		got, _, err := parseWith(t, Options{MAIProfileSource: "PORT_RISKS"}, Input{Body: strings.NewReader(base + s + "\n"), Format: models.FormatCSV})
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(s, " ") {
			if len(got.deals) != 1 {
				t.Fatal(got.rejected)
			}
			d := got.deals[0]
			if *d.MAIAccount != "TEST" || len(d.PrepaymentDates) != 2 || d.PrepaymentFractions[0] != .2 {
				t.Fatal(s)
			}
		} else if len(got.rejected) != 1 {
			t.Fatal(s)
		}
	}
}
