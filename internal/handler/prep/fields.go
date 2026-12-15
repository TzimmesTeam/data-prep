package prep

type field uint8

const (
	fReportDttm field = iota
	fDiscriminator
	fDealID
	fCurrencyID
	fStartPrincipalAmt
	fCurrentPrincipalAmt
	fDealDttm
	fMaturityDttm
	fRateTypeCd
	fInterestRate
	fBaseIndicatorRate
	fBaseIndicator
	fInterestPaymentRuleStartDttm
	fInterestPaymentRulePeriodCd
	fInterestPaymentRuleDayNum
	fDayConventionCd
	fRegularPaymentRuleStartDttm
	fRegularPaymentRulePeriodCd
	fRegularPaymentRuleDayNum
	fRepricingRuleStartDttm
	fRepricingRulePeriodCd
	fRepricingRuleDayNum
	fAccruedInterest
	fProduct
	fBehaviorModelCd
	fInterestPayment
	fPrincipalPayment
	fRepricingDttmSchedule
	fRepricingDttmRateSchedule
	fRepricingDttmRateScheduleFixed
	fCapLimitInterestRate
	fFloorLimitInterestRate
	fSubRateTypeCd
	fSubInterestRate
	fSubFloatIndicator
	fSubPaymentRulePeriodCd
	fSubPaymentRuleDayNum
	fSubPaymentRuleStartDttm
	fSubRepricingRuleStartDttm
	fSubRepricingRulePeriodCd
	fSubRepricingRuleDayNum
	fSubCapLimitInterestRate
	fSubFloorLimitInterestRate
	fSubCoeffIndex
	fDealReportDttm
	fSubRepricingRuleFirstEventFlg
	fIndicatorLagCd
	fSubIndicatorLagCd
	fValueDttm
	fRepricingRuleFirstEventFlg
	fSourceCd
	fCurrentPeriodRate
	fCurrentPeriodBase
	fCoeffIndex
	fCapitalization
	fAccountCd
	fPrepaymentSchedule
	numFields
)

var knownHeaders = [numFields]string{
	"report_dttm", "discriminator", "deal_id", "currency_id", "start_principal_amt",
	"current_principal_amt", "deal_dttm", "maturity_dttm", "rate_type_cd", "interest_rate",
	"base_indicator_rate", "base_indicator", "interest_payment_rule_start_dttm",
	"interest_payment_rule_period_cd", "interest_payment_rule_day_num", "day_convention_cd",
	"regular_payment_rule_start_dttm", "regular_payment_rule_period_cd", "regular_payment_rule_day_num",
	"repricing_rule_start_dttm", "repricing_rule_period_cd", "repricing_rule_day_num",
	"accrued_interest", "product", "behavior_model_cd", "interest_payment", "principal_payment",
	"repricing_dttm_schedule", "repricing_dttm_rate_schedule", "repricing_dttm_rate_schedule_fixed",
	"cap_limit_interest_rate", "floor_limit_interest_rate", "sub_rate_type_cd", "sub_interest_rate",
	"sub_float_indicator", "sub_payment_rule_period_cd", "sub_payment_rule_day_num",
	"sub_payment_rule_start_dttm", "sub_repricing_rule_start_dttm", "sub_repricing_rule_period_cd",
	"sub_repricing_rule_day_num", "sub_cap_limit_interest_rate", "sub_floor_limit_interest_rate",
	"sub_coeff_index", "deal_report_dttm", "sub_repricing_rule_first_event_flg", "indicator_lag_cd",
	"sub_indicator_lag_cd", "value_dttm", "repricing_rule_first_event_flg",
	"source_cd", "current_period_interest_rate", "current_period_base_indicator_rate", "coeff_index", "capitalization_flg", "account_cd", "prepayment_schedule",
}

var requiredFields = [...]field{
	fReportDttm, fDealID, fDiscriminator, fCurrentPrincipalAmt,
	fMaturityDttm, fRateTypeCd, fInterestRate, fDayConventionCd,
}

var knownHeaderIndex = func() map[string]field {
	result := make(map[string]field, numFields)
	for f := range numFields {
		result[knownHeaders[f]] = f
	}
	return result
}()

func (f field) name() string { return knownHeaders[f] }

var discriminatorCodes = map[string]int32{"ANN": 1, "RGM": 2, "SIMPLE": 3}
var rateTypeCodes = map[string]int32{"FIXED": 1, "FLOAT": 2}
var dayConventionCodes = map[string]int32{
	"ACT/ACT": 1, "ACT/ACT ISDA": 2, "ACT/365": 3,
	"ACT/360": 4, "30/360": 5, "30E/360": 6,
}
