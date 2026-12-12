//go:build integration

package baseline

import (
	"bytes"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/parquet-go/parquet-go"
)

type DealRow struct {
	DealID                              int64     `parquet:"deal_id"`
	ReportDttm                          int64     `parquet:"report_dttm"`
	MaturityDttm                        int64     `parquet:"maturity_dttm"`
	DealDttm                            *int64    `parquet:"deal_dttm,optional"`
	Discriminator                       int32     `parquet:"discriminator"`
	CurrencyID                          *int32    `parquet:"currency_id,optional"`
	StartPrincipalAmt                   *float64  `parquet:"start_principal_amt,optional"`
	CurrentPrincipalAmt                 float64   `parquet:"current_principal_amt"`
	RateTypeCd                          int32     `parquet:"rate_type_cd"`
	InterestRate                        float64   `parquet:"interest_rate"`
	BaseIndicatorRate                   *float64  `parquet:"base_indicator_rate,optional"`
	BaseIndicator                       *string   `parquet:"base_indicator,optional"`
	InterestPaymentRuleStartDttm        *int64    `parquet:"interest_payment_rule_start_dttm,optional"`
	InterestPaymentRulePeriodCd         *int32    `parquet:"interest_payment_rule_period_cd,optional"`
	InterestPaymentRuleDayNum           *int32    `parquet:"interest_payment_rule_day_num,optional"`
	DayConventionCd                     int32     `parquet:"day_convention_cd"`
	RegularPaymentRuleStartDttm         *int64    `parquet:"regular_payment_rule_start_dttm,optional"`
	RegularPaymentRulePeriodCd          *int32    `parquet:"regular_payment_rule_period_cd,optional"`
	RegularPaymentRuleDayNum            *int32    `parquet:"regular_payment_rule_day_num,optional"`
	RepricingRuleStartDttm              *int64    `parquet:"repricing_rule_start_dttm,optional"`
	RepricingRulePeriodCd               *int32    `parquet:"repricing_rule_period_cd,optional"`
	RepricingRuleDayNum                 *int32    `parquet:"repricing_rule_day_num,optional"`
	AccruedInterest                     *float64  `parquet:"accrued_interest,optional"`
	Product                             *string   `parquet:"product,optional"`
	BehaviorModelCd                     *string   `parquet:"behavior_model_cd,optional"`
	InterestPayment                     []int64   `parquet:"interest_payment"`
	PrincipalPaymentDates               []int64   `parquet:"principal_payment_dates"`
	PrincipalPaymentAmounts             []float64 `parquet:"principal_payment_amounts"`
	RepricingDttmSchedule               []int64   `parquet:"repricing_dttm_schedule"`
	RepricingDttmRateScheduleDates      []int64   `parquet:"repricing_dttm_rate_schedule_dates"`
	RepricingDttmRateScheduleRates      []float64 `parquet:"repricing_dttm_rate_schedule_rates"`
	RepricingDttmRateScheduleFixedDates []int64   `parquet:"repricing_dttm_rate_schedule_fixed_dates"`
	RepricingDttmRateScheduleFixedRates []float64 `parquet:"repricing_dttm_rate_schedule_fixed_rates"`
	CapLimitInterestRate                *float64  `parquet:"cap_limit_interest_rate,optional"`
	FloorLimitInterestRate              *float64  `parquet:"floor_limit_interest_rate,optional"`
	SubRateTypeCd                       *int32    `parquet:"sub_rate_type_cd,optional"`
	SubInterestRate                     *float64  `parquet:"sub_interest_rate,optional"`
	SubFloatIndicator                   *string   `parquet:"sub_float_indicator,optional"`
	SubPaymentRuleStartDttm             *int64    `parquet:"sub_payment_rule_start_dttm,optional"`
	SubPaymentRulePeriodCd              *int32    `parquet:"sub_payment_rule_period_cd,optional"`
	SubPaymentRuleDayNum                *int32    `parquet:"sub_payment_rule_day_num,optional"`
	SubRepricingRuleStartDttm           *int64    `parquet:"sub_repricing_rule_start_dttm,optional"`
	SubRepricingRulePeriodCd            *int32    `parquet:"sub_repricing_rule_period_cd,optional"`
	SubRepricingRuleDayNum              *int32    `parquet:"sub_repricing_rule_day_num,optional"`
	SubCapLimitInterestRate             *float64  `parquet:"sub_cap_limit_interest_rate,optional"`
	SubFloorLimitInterestRate           *float64  `parquet:"sub_floor_limit_interest_rate,optional"`
	SubCoeffIndex                       *float64  `parquet:"sub_coeff_index,optional"`
	DealReportDttm                      *int64    `parquet:"deal_report_dttm,optional"`
	SubRepricingRuleFirstEventFlg       *int32    `parquet:"sub_repricing_rule_first_event_flg,optional"`
	IndicatorLagCd                      *int32    `parquet:"indicator_lag_cd,optional"`
	SubIndicatorLagCd                   *int32    `parquet:"sub_indicator_lag_cd,optional"`
}

type Deal struct {
	ID     int64
	Fields [46]string
}

func readDeals(data []byte) ([]Deal, error) {
	pr := parquet.NewGenericReader[DealRow](bytes.NewReader(data))
	defer pr.Close()

	rows := make([]DealRow, 256)
	var deals []Deal

	for {
		n, err := pr.Read(rows)
		for i := 0; i < n; i++ {
			row := rows[i]
			deals = append(deals, rowToDeal(row))
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("read parquet: %w", err)
		}
	}
	return deals, nil
}

func rowToDeal(r DealRow) Deal {
	var f [46]string
	f[0] = strconv.FormatInt(r.DealID, 10)
	f[1] = strconv.FormatInt(r.ReportDttm, 10)
	f[2] = strconv.FormatInt(r.MaturityDttm, 10)
	f[3] = optInt64(r.DealDttm)
	f[4] = strconv.FormatInt(int64(r.Discriminator), 10)
	f[5] = strconv.FormatInt(int64(r.RateTypeCd), 10)
	f[6] = strconv.FormatFloat(r.InterestRate, 'g', -1, 64)
	f[7] = optFloat64(r.BaseIndicatorRate)
	f[8] = optString(r.BaseIndicator)
	f[9] = optInt64(r.InterestPaymentRuleStartDttm)
	f[10] = optInt32(r.InterestPaymentRulePeriodCd)
	f[11] = optInt32(r.InterestPaymentRuleDayNum)
	f[12] = strconv.FormatInt(int64(r.DayConventionCd), 10)
	f[13] = optInt64(r.RegularPaymentRuleStartDttm)
	f[14] = optInt32(r.RegularPaymentRulePeriodCd)
	f[15] = optInt32(r.RegularPaymentRuleDayNum)
	f[16] = optInt64(r.RepricingRuleStartDttm)
	f[17] = optInt32(r.RepricingRulePeriodCd)
	f[18] = optInt32(r.RepricingRuleDayNum)
	f[19] = optFloat64(r.AccruedInterest)
	f[20] = strconv.FormatFloat(r.CurrentPrincipalAmt, 'g', -1, 64)
	f[21] = sortedInt64List(r.InterestPayment)
	f[22] = sortedInt64List(r.PrincipalPaymentDates)
	f[23] = float64List(r.PrincipalPaymentAmounts)
	f[24] = sortedInt64List(r.RepricingDttmSchedule)
	f[25] = sortedInt64List(r.RepricingDttmRateScheduleDates)
	f[26] = float64List(r.RepricingDttmRateScheduleRates)
	f[27] = sortedInt64List(r.RepricingDttmRateScheduleFixedDates)
	f[28] = float64List(r.RepricingDttmRateScheduleFixedRates)
	f[29] = optFloat64(r.CapLimitInterestRate)
	f[30] = optFloat64(r.FloorLimitInterestRate)
	f[31] = optInt32(r.IndicatorLagCd)
	f[32] = optInt32(r.SubRateTypeCd)
	f[33] = optFloat64(r.SubInterestRate)
	f[34] = optString(r.SubFloatIndicator)
	f[35] = optFloat64(r.SubCoeffIndex)
	f[36] = optInt64(r.SubPaymentRuleStartDttm)
	f[37] = optInt32(r.SubPaymentRulePeriodCd)
	f[38] = optInt32(r.SubPaymentRuleDayNum)
	f[39] = optInt64(r.SubRepricingRuleStartDttm)
	f[40] = optInt32(r.SubRepricingRulePeriodCd)
	f[41] = optInt32(r.SubRepricingRuleDayNum)
	f[42] = optFloat64(r.SubCapLimitInterestRate)
	f[43] = optFloat64(r.SubFloorLimitInterestRate)
	f[44] = optInt32(r.SubIndicatorLagCd)
	f[45] = optString(r.BehaviorModelCd)
	return Deal{ID: r.DealID, Fields: f}
}

func (d Deal) Line() string { return strings.Join(d.Fields[:], ";") }

func optInt64(v *int64) string {
	if v == nil {
		return ""
	}
	return strconv.FormatInt(*v, 10)
}

func optInt32(v *int32) string {
	if v == nil {
		return ""
	}
	return strconv.FormatInt(int64(*v), 10)
}

func optFloat64(v *float64) string {
	if v == nil {
		return ""
	}
	return strconv.FormatFloat(*v, 'g', -1, 64)
}

func optString(v *string) string {
	if v == nil {
		return ""
	}
	return strings.TrimSpace(*v)
}

func sortedInt64List(v []int64) string {
	if len(v) == 0 {
		return ""
	}
	sorted := make([]int64, len(v))
	copy(sorted, v)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	parts := make([]string, len(sorted))
	for i, x := range sorted {
		parts[i] = strconv.FormatInt(x, 10)
	}
	return strings.Join(parts, ",")
}

func float64List(v []float64) string {
	if len(v) == 0 {
		return ""
	}
	parts := make([]string, len(v))
	for i, x := range v {
		parts[i] = strconv.FormatFloat(x, 'g', -1, 64)
	}
	return strings.Join(parts, ",")
}
