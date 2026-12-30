package domain

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
)

const (
	planArmVariantKeyPrefix       = "arm:"
	planArmReportVariantKeyPrefix = "plan-arm:v1:"
)

// PlanArmVariantKey returns the plan slot VariantKey of a Named Arm matrix slot.
func PlanArmVariantKey(armName string) string {
	return planArmVariantKeyPrefix + armName
}

// ParsePlanArmVariantKey returns the arm name of a Named Arm slot VariantKey.
func ParsePlanArmVariantKey(variantKey string) (string, bool) {
	name, ok := strings.CutPrefix(variantKey, planArmVariantKeyPrefix)
	if !ok || name == "" {
		return "", false
	}
	return name, true
}

// PlanArmReportVariantKey returns the idempotency VariantKey of a scope="plan" step in a Named Arm plan,
// so a report run never reuses one from another Named Arm plan.
func PlanArmReportVariantKey(codeKey, planID, targetSlotID string) string {
	digest, err := CanonicalDigest(struct {
		CodeKey      string `json:"code_key"`
		PlanID       string `json:"plan_id"`
		TargetSlotID string `json:"target_slot_id"`
	}{codeKey, planID, targetSlotID})
	if err != nil {
		panic(err) // A struct of strings always encodes.
	}
	return planArmReportVariantKeyPrefix + digest
}

// AssembleArmCommand returns a new argv of the step command followed by the arm's extra args.
// The result never shares a backing array with stepCmd.
func AssembleArmCommand(stepCmd []string, extraArgs []string) []string {
	return slices.Concat(stepCmd, extraArgs)
}

// NormalizeGroupBy trims each axis, rejects empty and duplicate axes, and returns a sorted copy.
func NormalizeGroupBy(axes []string) ([]string, error) {
	if len(axes) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(axes))
	for _, axis := range axes {
		axis = strings.TrimSpace(axis)
		if axis == "" {
			return nil, fmt.Errorf("%w: group_by axis cannot be empty", ErrInvalidArgument)
		}
		if slices.Contains(out, axis) {
			return nil, fmt.Errorf("%w: duplicate group_by axis %q", ErrInvalidArgument, axis)
		}
		out = append(out, axis)
	}
	slices.Sort(out)
	return out, nil
}

// ResidualMatrixVars returns matrixVars without excludeAxes and its canonical JSON key.
// The key is "{}" when no axis remains, so with no excluded axes it equals the run's cell_key.
func ResidualMatrixVars(matrixVars map[string]any, excludeAxes []string) (map[string]any, string) {
	residual := maps.Clone(matrixVars)
	if residual == nil {
		residual = map[string]any{}
	}
	for _, axis := range excludeAxes {
		delete(residual, axis)
	}
	if len(residual) == 0 {
		return residual, "{}"
	}
	key, err := CanonicalJSON(residual)
	if err != nil {
		// Match the existing cell_key encoding of unencodable vars.
		return residual, "{}"
	}
	return residual, string(key)
}

// CanonicalGroupValuesKey returns "" for no group values, otherwise their canonical JSON.
// Group values come from decoded matrix vars and must be JSON-encodable.
func CanonicalGroupValuesKey(groupValues map[string]any) string {
	if len(groupValues) == 0 {
		return ""
	}
	key, err := CanonicalJSON(groupValues)
	if err != nil {
		panic(fmt.Sprintf("group values are not JSON-encodable: %v", err))
	}
	return string(key)
}

// CanonicalDigest returns the lowercase hex SHA-256 of CanonicalJSON(v).
func CanonicalDigest(v any) (string, error) {
	data, err := CanonicalJSON(v)
	if err != nil {
		return "", err
	}
	return digestHex(data), nil
}

// The Worker substitutes {key} tokens from matrix vars; ${...} is an environment reference.
var commandPlaceholder = regexp.MustCompile(`\$\{[^{}]*\}|\$PERILEA_[A-Za-z0-9_]+|\{[^{}]+\}`)

var perileaArgumentName = regexp.MustCompile(`^PERILEA_[A-Za-z0-9_]+$`)

// ExtractCommandPlaceholders returns the distinct {key} placeholder keys of argv in first-seen order.
// It ignores ${...} environment references.
func ExtractCommandPlaceholders(argv []string) []string {
	var keys []string
	for _, arg := range argv {
		for _, token := range commandPlaceholder.FindAllString(arg, -1) {
			if strings.HasPrefix(token, "$") {
				continue
			}
			if key := token[1 : len(token)-1]; !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}
	return keys
}

// ExpandCommandArgument substitutes matrix and Perilea environment tokens in one
// pass. Shell references and unknown names survive verbatim.
func ExpandCommandArgument(arg string, vars map[string]any, env map[string]string) string {
	return commandPlaceholder.ReplaceAllStringFunc(arg, func(token string) string {
		if name, ok := strings.CutPrefix(token, "$"); ok {
			name = strings.Trim(name, "{}")
			if value, found := env[name]; found && perileaArgumentName.MatchString(name) {
				return value
			}
		} else if value, found := vars[token[1:len(token)-1]]; found {
			return fmt.Sprint(value)
		}
		return token
	})
}
