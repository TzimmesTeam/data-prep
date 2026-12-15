package prep

import (
	"fmt"

	"github.com/TzimmesTeam/data-prep/internal/domain/models"
)

// Validate the original values before normalization clears inactive rules.
func validateConstraints(row *models.Deal, d *rowDecoder) {
	checkLimits := func(floorField, capField field, floor, ceiling *float64) {
		if floor != nil && ceiling != nil && *floor > *ceiling {
			d.add(floorField, fmt.Sprintf("(%g) exceeds %s (%g)", *floor, capField.name(), *ceiling))
		}
	}
	checkLimits(fFloorLimitInterestRate, fCapLimitInterestRate, row.FloorLimitInterestRate, row.CapLimitInterestRate)
	checkLimits(fSubFloorLimitInterestRate, fSubCapLimitInterestRate, row.SubFloorLimitInterestRate, row.SubCapLimitInterestRate)

	if row.ReportDt != nil && row.DealReportDt != nil && *row.ReportDt != *row.DealReportDt {
		d.add(fDealReportDttm, "must equal report_dttm")
	}
	for _, flag := range []struct {
		field field
		value *int32
	}{
		{fRepricingRuleFirstEventFlg, row.RepricingRuleFirstEventFlg},
		{fSubRepricingRuleFirstEventFlg, row.SubRepricingRuleFirstEventFlg},
		{fCapitalization, row.Capitalization},
	} {
		if flag.value != nil && *flag.value != 0 && *flag.value != 1 {
			d.add(flag.field, "must be 0 or 1")
		}
	}
}

func validateCalendars(row *models.Deal, d *rowDecoder) {
	// Only active calendars remain here. Daily intervals do not use a day of month.
	check := func(startField, dayField field, start *int64, period, day *int32) {
		if period == nil || *period == 0 {
			return
		}
		if start != nil && row.MaturityDt != nil && *start > *row.MaturityDt {
			d.add(startField, "must not be after maturity_dttm")
		}
		if *period < 1000000 && day != nil && (*day < -1 || *day > 31) {
			d.add(dayField, "must be -1 (month end), 0 (start day), or 1..31")
		}
	}
	check(fInterestPaymentRuleStartDttm, fInterestPaymentRuleDayNum, row.InterestPaymentRuleStartDt, row.InterestPaymentRulePeriodCd, row.InterestPaymentRuleDayNum)
	check(fRegularPaymentRuleStartDttm, fRegularPaymentRuleDayNum, row.RegularPaymentRuleStartDt, row.RegularPaymentRulePeriodCd, row.RegularPaymentRuleDayNum)
	check(fRepricingRuleStartDttm, fRepricingRuleDayNum, row.RepricingRuleStartDt, row.RepricingRulePeriodCd, row.RepricingRuleDayNum)
	check(fSubPaymentRuleStartDttm, fSubPaymentRuleDayNum, row.SubPaymentRuleStartDt, row.SubPaymentRulePeriodCd, row.SubPaymentRuleDayNum)
	check(fSubRepricingRuleStartDttm, fSubRepricingRuleDayNum, row.SubRepricingRuleStartDt, row.SubRepricingRulePeriodCd, row.SubRepricingRuleDayNum)
}
