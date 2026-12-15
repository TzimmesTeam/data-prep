package prep

import (
	"github.com/TzimmesTeam/data-prep/internal/domain/models"
)

func decodeDeal(d *rowDecoder, deal *models.Deal) []string {
	parseDeal(d, deal)
	return normalizeDeal(deal, d)
}

func parseDeal(d *rowDecoder, deal *models.Deal) {
	*deal = models.Deal{
		ValueDt:                       d.timestamp(fValueDttm),
		RepricingRuleFirstEventFlg:    d.int32(fRepricingRuleFirstEventFlg),
		SourcePrincipalPayment:        d.string(fPrincipalPayment),
		ReportDt:                      d.timestamp(fReportDttm),
		Discriminator:                 d.enum(fDiscriminator, discriminatorCodes),
		DealID:                        d.int64(fDealID),
		CurrencyID:                    d.currency(fCurrencyID),
		StartPrincipalAmt:             d.float64(fStartPrincipalAmt),
		CurrentPrincipalAmt:           d.float64(fCurrentPrincipalAmt),
		DealDt:                        d.timestamp(fDealDttm),
		MaturityDt:                    d.timestamp(fMaturityDttm),
		RateTypeCd:                    d.enum(fRateTypeCd, rateTypeCodes),
		InterestRate:                  d.float64(fInterestRate),
		BaseIndicatorRate:             d.float64(fBaseIndicatorRate),
		BaseIndicator:                 d.string(fBaseIndicator),
		InterestPaymentRuleStartDt:    d.timestamp(fInterestPaymentRuleStartDttm),
		InterestPaymentRulePeriodCd:   d.period(fInterestPaymentRulePeriodCd),
		InterestPaymentRuleDayNum:     d.int32(fInterestPaymentRuleDayNum),
		DayConventionCd:               d.enum(fDayConventionCd, dayConventionCodes),
		RegularPaymentRuleStartDt:     d.timestamp(fRegularPaymentRuleStartDttm),
		RegularPaymentRulePeriodCd:    d.period(fRegularPaymentRulePeriodCd),
		RegularPaymentRuleDayNum:      d.int32(fRegularPaymentRuleDayNum),
		RepricingRuleStartDt:          d.timestamp(fRepricingRuleStartDttm),
		RepricingRulePeriodCd:         d.period(fRepricingRulePeriodCd),
		RepricingRuleDayNum:           d.int32(fRepricingRuleDayNum),
		AccruedInterest:               d.float64(fAccruedInterest),
		Product:                       d.string(fProduct),
		BehaviorModelCd:               d.string(fBehaviorModelCd),
		InterestPayment:               d.dates(fInterestPayment),
		CapLimitInterestRate:          d.float64(fCapLimitInterestRate),
		FloorLimitInterestRate:        d.float64(fFloorLimitInterestRate),
		SubRateTypeCd:                 d.enum(fSubRateTypeCd, rateTypeCodes),
		SubInterestRate:               d.float64(fSubInterestRate),
		SubFloatIndicator:             d.string(fSubFloatIndicator),
		SubPaymentRulePeriodCd:        d.period(fSubPaymentRulePeriodCd),
		SubPaymentRuleDayNum:          d.int32(fSubPaymentRuleDayNum),
		SubPaymentRuleStartDt:         d.timestamp(fSubPaymentRuleStartDttm),
		SubRepricingRuleStartDt:       d.timestamp(fSubRepricingRuleStartDttm),
		SubRepricingRulePeriodCd:      d.period(fSubRepricingRulePeriodCd),
		SubRepricingRuleDayNum:        d.int32(fSubRepricingRuleDayNum),
		SubCapLimitInterestRate:       d.float64(fSubCapLimitInterestRate),
		SubFloorLimitInterestRate:     d.float64(fSubFloorLimitInterestRate),
		SubCoeffIndex:                 d.float64(fSubCoeffIndex),
		DealReportDt:                  d.timestamp(fDealReportDttm),
		SubRepricingRuleFirstEventFlg: d.int32(fSubRepricingRuleFirstEventFlg),
		IndicatorLagCd:                d.lag(fIndicatorLagCd),
		SubIndicatorLagCd:             d.lag(fSubIndicatorLagCd),
	}

	if d.opts.maiSource != "" && d.raw(fSourceCd) == d.opts.maiSource {
		deal.MAIAccount = d.string(fAccountCd)
		deal.MAIProfile = d.arena.i32.one(1)
		deal.CurrentPeriodRate = d.float64(fCurrentPeriodRate)
		deal.CurrentPeriodBase = d.float64(fCurrentPeriodBase)
		deal.CoeffIndex = d.float64(fCoeffIndex)
		deal.Capitalization = d.int32(fCapitalization)
		if flag := deal.Capitalization; flag != nil && *flag != 0 && *flag != 1 {
			d.add(fCapitalization, "must be 0 or 1")
		}
	}
	deal.PrepaymentDates, deal.PrepaymentFractions = d.datedNumbers(fPrepaymentSchedule)
	for i, date := range deal.PrepaymentDates {
		rate := deal.PrepaymentFractions[i]
		if !(rate > 0 && rate <= 1) || (deal.ReportDt != nil && date <= *deal.ReportDt) || (deal.DealDt != nil && date <= *deal.DealDt) || (deal.MaturityDt != nil && date >= *deal.MaturityDt) {
			d.add(fPrepaymentSchedule, "expected fraction in (0,1] after report and start, before maturity")
		}
	}
	deal.PrincipalPaymentDates, deal.PrincipalPaymentAmounts = d.datedNumbers(fPrincipalPayment)
	deal.RepricingDtSchedule = d.dates(fRepricingDttmSchedule)
	deal.RepricingDtRateScheduleDates, deal.RepricingDtRateScheduleRates = d.datedNumbers(fRepricingDttmRateSchedule)
	deal.RepricingDtRateScheduleFixedDates, deal.RepricingDtRateScheduleFixedRates = d.datedNumbers(fRepricingDttmRateScheduleFixed)
}

func normalizeDeal(deal *models.Deal, d *rowDecoder) []string {
	normalizeCommon(deal, d)
	warnings := normalizeDiscriminator(deal, d)
	normalizeRateType(deal, d)
	normalizeSubsidy(deal, d)
	normalizeRepricingRules(deal, d)
	normalizeCalendars(deal, &d.arena)
	validateMaturity(deal, d)
	return warnings
}

func normalizeCommon(deal *models.Deal, d *rowDecoder) {
	for _, f := range requiredFields {
		if d.raw(f) == "" {
			d.add(f, "is required")
		}
	}
	if deal.DealDt == nil {
		if deal.AccruedInterest != nil {
			deal.DealDt = d.arena.copyI64(deal.ReportDt)
		} else {
			d.add(fDealDttm, "is required when accrued_interest is empty")
		}
	}
	if deal.DealReportDt == nil {
		deal.DealReportDt = d.arena.copyI64(deal.ReportDt)
	}
}

const rgmNoRuleWarning = "RGM has no regular or interest payment rule; all payments are due at maturity"

func isMAISinglePayment(deal *models.Deal) bool {
	return deal.MAIProfile != nil &&
		deal.RegularPaymentRulePeriodCd == nil &&
		deal.RegularPaymentRuleStartDt == nil &&
		deal.RegularPaymentRuleDayNum == nil &&
		deal.InterestPaymentRulePeriodCd == nil &&
		deal.InterestPaymentRuleStartDt == nil &&
		deal.InterestPaymentRuleDayNum == nil &&
		len(deal.InterestPayment) == 0 &&
		len(deal.PrincipalPaymentDates) == 0
}

func normalizeDiscriminator(deal *models.Deal, d *rowDecoder) []string {
	if deal.Discriminator == nil {
		return nil
	}
	var warnings []string
	switch *deal.Discriminator {
	case 1:
		// The MAI export also uses ANN for single payments without a schedule.
		if isMAISinglePayment(deal) {
			deal.RegularPaymentRulePeriodCd = d.arena.i32.one(0)
		}
		requireCalendar(deal.RegularPaymentRuleStartDt, deal.RegularPaymentRulePeriodCd, "regular_payment_rule", d)
		clearInterestRule(deal)
	case 2:
		if deal.RegularPaymentRulePeriodCd != nil {
			requireCalendar(deal.RegularPaymentRuleStartDt, deal.RegularPaymentRulePeriodCd, "regular_payment_rule", d)
		} else if deal.InterestPaymentRulePeriodCd == nil {
			warnings = rgmWarnings
		}
	case 3:
		if deal.RegularPaymentRulePeriodCd != nil {
			requireCalendar(deal.RegularPaymentRuleStartDt, deal.RegularPaymentRulePeriodCd, "regular_payment_rule", d)
		}
	}
	if *deal.Discriminator != 1 && deal.InterestPaymentRulePeriodCd != nil {
		requireCalendar(deal.InterestPaymentRuleStartDt, deal.InterestPaymentRulePeriodCd, "interest_payment_rule", d)
	}
	return warnings
}

var rgmWarnings = []string{rgmNoRuleWarning}

func normalizeRateType(deal *models.Deal, d *rowDecoder) {
	if deal.RateTypeCd == nil {
		return
	}
	switch *deal.RateTypeCd {
	case 1:
		clearFloating(deal)
	case 2:
		if deal.BaseIndicator == nil {
			d.add(fBaseIndicator, "is required for FLOAT")
		}
	}
}

func normalizeSubsidy(deal *models.Deal, d *rowDecoder) {
	if deal.SubRateTypeCd == nil {
		clearSubsidy(deal)
		return
	}
	if deal.SubInterestRate == nil {
		d.add(fSubInterestRate, "is required for subsidy")
	}
	requireCalendar(deal.SubPaymentRuleStartDt, deal.SubPaymentRulePeriodCd, "sub_payment_rule", d)
	if *deal.SubRateTypeCd == 2 && deal.SubFloatIndicator == nil {
		d.add(fSubFloatIndicator, "is required for FLOAT subsidy")
	}
	if *deal.SubRateTypeCd == 2 && deal.SubCoeffIndex == nil {
		deal.SubCoeffIndex = d.arena.f64.one(1)
	}
	if *deal.SubRateTypeCd == 1 {
		clearFloatingSubsidy(deal)
	}
}

func normalizeRepricingRules(deal *models.Deal, d *rowDecoder) {
	if deal.RepricingRulePeriodCd != nil {
		requireCalendar(deal.RepricingRuleStartDt, deal.RepricingRulePeriodCd, "repricing_rule", d)
	}
	if deal.SubRepricingRulePeriodCd != nil {
		requireCalendar(deal.SubRepricingRuleStartDt, deal.SubRepricingRulePeriodCd, "sub_repricing_rule", d)
	}
}

func normalizeCalendars(deal *models.Deal, a *arena) {
	normalizeCalendar(&deal.InterestPaymentRuleStartDt, deal.InterestPaymentRulePeriodCd, &deal.InterestPaymentRuleDayNum, true, a)
	normalizeCalendar(&deal.RegularPaymentRuleStartDt, deal.RegularPaymentRulePeriodCd, &deal.RegularPaymentRuleDayNum, true, a)
	normalizeCalendar(&deal.RepricingRuleStartDt, deal.RepricingRulePeriodCd, &deal.RepricingRuleDayNum, false, a)
	normalizeCalendar(&deal.SubPaymentRuleStartDt, deal.SubPaymentRulePeriodCd, &deal.SubPaymentRuleDayNum, true, a)
	normalizeCalendar(&deal.SubRepricingRuleStartDt, deal.SubRepricingRulePeriodCd, &deal.SubRepricingRuleDayNum, true, a)
}

func validateMaturity(deal *models.Deal, d *rowDecoder) {
	if deal.DealDt != nil && deal.MaturityDt != nil && *deal.MaturityDt <= *deal.DealDt {
		d.add(fMaturityDttm, "must be after deal_dttm")
	} else if deal.ReportDt != nil && deal.MaturityDt != nil && *deal.MaturityDt <= *deal.ReportDt {
		d.add(fMaturityDttm, "must be after report_dttm")
	}
	if deal.DayConventionCd != nil && (*deal.DayConventionCd < 1 || *deal.DayConventionCd > 3) {
		d.add(fDayConventionCd, "unsupported by cashflow engine")
	}
	if deal.CurrentPrincipalAmt != nil && *deal.CurrentPrincipalAmt == 0 {
		d.add(fCurrentPrincipalAmt, "zero balance produces no cashflows")
	}
}

func requireCalendar(start *int64, period *int32, prefix string, d *rowDecoder) {
	if period == nil {
		d.addName(prefix+"_period_cd", "is required")
		return
	}
	if *period != 0 && start == nil {
		d.addName(prefix+"_start_dttm", "is required for a non-ENDDATE period")
	}
}

func normalizeCalendar(start **int64, period *int32, day **int32, defaultDay bool, a *arena) {
	if period == nil || *period == 0 {
		*start = nil
		*day = nil
		return
	}
	if *start == nil {
		return
	}
	if defaultDay && *day == nil {
		*day = a.i32.one(dayOfMonth(**start))
	}
}

func clearInterestRule(deal *models.Deal) {
	deal.InterestPaymentRuleStartDt = nil
	deal.InterestPaymentRulePeriodCd = nil
	deal.InterestPaymentRuleDayNum = nil
}

func clearFloating(deal *models.Deal) {
	deal.BaseIndicator = nil
	deal.CapLimitInterestRate = nil
	deal.FloorLimitInterestRate = nil
	deal.IndicatorLagCd = nil
	deal.RepricingRuleStartDt = nil
	deal.RepricingRulePeriodCd = nil
	deal.RepricingRuleDayNum = nil
	deal.RepricingDtSchedule = []int64{}
	deal.RepricingDtRateScheduleDates = []int64{}
	deal.RepricingDtRateScheduleRates = []float64{}
	deal.RepricingDtRateScheduleFixedDates = []int64{}
	deal.RepricingDtRateScheduleFixedRates = []float64{}
}

func clearSubsidy(deal *models.Deal) {
	deal.SubInterestRate = nil
	deal.SubFloatIndicator = nil
	deal.SubPaymentRulePeriodCd = nil
	deal.SubPaymentRuleDayNum = nil
	deal.SubPaymentRuleStartDt = nil
	deal.SubCoeffIndex = nil
	clearFloatingSubsidy(deal)
	deal.SubRepricingRuleFirstEventFlg = nil
}

func clearFloatingSubsidy(deal *models.Deal) {
	deal.SubFloatIndicator = nil
	deal.SubRepricingRuleStartDt = nil
	deal.SubRepricingRulePeriodCd = nil
	deal.SubRepricingRuleDayNum = nil
	deal.SubCapLimitInterestRate = nil
	deal.SubFloorLimitInterestRate = nil
	deal.SubIndicatorLagCd = nil
}
