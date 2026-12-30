package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// UnmarshalJSONNumbers decodes exactly one JSON value into v like json.Unmarshal,
// but keeps numbers in any-typed values as json.Number so integers beyond 2^53
// survive a decode and encode round trip. Matrix values preserve exact, canonical JSON literals.
func UnmarshalJSONNumbers(data []byte, v any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(v); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return fmt.Errorf("unexpected data after top-level JSON value")
	}
	if vars, ok := v.(*map[string]any); ok {
		NormalizeVars(*vars)
	}
	return nil
}

// Preserve the v1 spelling of equivalent numbers without rounding large integers.
func NormalizeVars(vars map[string]any) {
	for key, v := range vars {
		vars[key] = canonicalValue(v)
	}
}

func (p PlanSpec) NormalizeMatrix() {
	for _, values := range p.Matrix {
		canonicalValue(values)
	}
	for _, arm := range p.Arms {
		NormalizeVars(arm.Vars)
	}
	if p.Research != nil {
		NormalizeVars(p.Research.ChangedVars)
		for _, vars := range p.Research.ChangedVarsByArm {
			NormalizeVars(vars)
		}
		NormalizeVars(p.Research.ControlledVars)
		for i := range p.Research.AcceptanceCriteria {
			NormalizeVars(p.Research.AcceptanceCriteria[i].Condition)
		}
	}
}

func canonicalValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		NormalizeVars(v)
	case []any:
		for i := range v {
			v[i] = canonicalValue(v[i])
		}
	case json.Number:
		return canonicalNumber(v)
	}
	return value
}

func canonicalNumber(n json.Number) json.Number {
	digits := string(n)
	if len(digits) > 0 && digits[0] == '-' {
		digits = digits[1:]
	}
	if n == "0" || (len(digits) > 0 && len(digits) <= 15 && digits[0] != '0' && decimalDigits(digits)) {
		return n
	}
	// Move the decimal point without converting the significand to float64.
	// Keep encoding/json's fixed-point window and bound expansion even for
	// exponents outside the floating-point range.
	var exponent int64
	if i := strings.IndexAny(digits, "eE"); i >= 0 {
		e, err := strconv.ParseInt(digits[i+1:], 10, 32)
		if err != nil {
			return n
		}
		exponent = e
		digits = digits[:i]
	}
	whole, frac, _ := strings.Cut(digits, ".")
	digits = whole + frac
	if len(digits) == 0 || !decimalDigits(digits) {
		return n
	}
	significant := strings.TrimLeft(digits, "0")
	if significant == "" {
		return "0"
	}
	power := int(exponent) + len(significant) - len(frac) - 1
	// Preserve out-of-range literals.
	if power > 308 || power < -324 {
		return n
	}
	significant = strings.TrimRight(significant, "0")
	sign := ""
	if n[0] == '-' {
		sign = "-"
	}
	switch {
	case power < -6 || power >= 21:
		mantissa := significant[:1]
		if len(significant) > 1 {
			mantissa += "." + significant[1:]
		}
		e := strconv.Itoa(power)
		if power >= 0 {
			e = "+" + e
		}
		return json.Number(sign + mantissa + "e" + e)
	case power < 0:
		return json.Number(sign + "0." + strings.Repeat("0", -power-1) + significant)
	case power+1 >= len(significant):
		return json.Number(sign + significant + strings.Repeat("0", power+1-len(significant)))
	default:
		return json.Number(sign + significant[:power+1] + "." + significant[power+1:])
	}
}

func decimalDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
