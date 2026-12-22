package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"strconv"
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
	f, err := strconv.ParseFloat(string(n), 64)
	if err != nil || math.IsInf(f, 0) || math.IsNaN(f) || len(n) > 64 {
		return n
	}
	// Match encoding/json's exponent thresholds and remove the padded zero in e-09.
	format := byte('f')
	if abs := math.Abs(f); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	var buf [32]byte
	canonical := strconv.AppendFloat(buf[:0], f, format, -1, 64)
	if i := len(canonical) - 4; format == 'e' && i >= 0 && string(canonical[i:i+3]) == "e-0" {
		canonical[i+2] = canonical[i+3]
		canonical = canonical[:i+3]
	}
	if string(canonical) == string(n) {
		return n
	}
	exact, ok := new(big.Rat).SetString(string(n))
	if !ok {
		return n
	}
	if rounded, ok := new(big.Rat).SetString(string(canonical)); ok && exact.Cmp(rounded) == 0 {
		return json.Number(canonical)
	}
	return n
}

func decimalDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
