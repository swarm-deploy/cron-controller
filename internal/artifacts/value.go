// Package artifacts validates artifact rules and projects typed values from log lines.
package artifacts

import (
	"errors"
	"regexp"
	"strconv"
	"strings"
)

// Type identifies the original scalar type.
type Type string

// Supported scalar types.
const (
	String  Type = "string"
	Number  Type = "number"
	Boolean Type = "boolean"
)

// Value stores a scalar in canonical text form.
type Value struct {
	// Type is the original scalar type.
	Type Type `json:"type"`
	// Text is the normalized scalar value.
	Text string `json:"text"`
}

const maxDecimal = 128

var (
	decimalPattern = regexp.MustCompile(`^([+-]?)([0-9]*)(?:\.([0-9]*))?(?:[eE]([+-]?[0-9]+))?$`)
	errDecimal     = errors.New("invalid or oversized decimal")
	errScalar      = errors.New("invalid scalar type or value")
)

// Scalar validates an externally supplied field value and canonicalizes its text.
func Scalar(kind Type, input string) (Value, error) {
	switch kind {
	case Number:
		text, err := decimal(input)
		return Value{Type: kind, Text: text}, err
	case Boolean:
		if input != "true" && input != "false" {
			return Value{}, errScalar
		}
	case String:
	default:
		return Value{}, errScalar
	}
	return Value{Type: kind, Text: input}, nil
}

func decimal(input string) (string, error) {
	if len(input) > maxDecimal {
		return "", errDecimal
	}
	match := decimalPattern.FindStringSubmatch(input)
	if match == nil || (match[2] == "" && match[3] == "") {
		return "", errDecimal
	}
	digits := match[2] + match[3]
	significant := strings.TrimLeft(digits, "0")
	if significant == "" {
		return "0", nil
	}
	exponent := 0
	if match[4] != "" {
		parsed, err := strconv.Atoi(match[4])
		if err != nil || parsed < -2*maxDecimal || parsed > 2*maxDecimal {
			return "", errDecimal
		}
		exponent = parsed
	}
	point := len(match[2]) + exponent - (len(digits) - len(significant))
	significant = strings.TrimRight(significant, "0")
	sign := strings.TrimSuffix(match[1], "+")
	return formatDecimal(sign, significant, point)
}

// YAML may tag out-of-range plain numbers as strings after numeric resolution fails.
func looksDecimal(value string) bool {
	digits := strings.TrimLeft(strings.TrimPrefix(strings.TrimPrefix(value, "+"), "-"), ".")
	return digits != "" && digits[0] >= '0' && digits[0] <= '9' && decimalPattern.MatchString(value)
}

func formatDecimal(sign, digits string, point int) (string, error) {
	switch {
	case point <= 0:
		if len(sign)+2-point+len(digits) > maxDecimal {
			return "", errDecimal
		}
		return sign + "0." + strings.Repeat("0", -point) + digits, nil
	case point >= len(digits):
		if len(sign)+point > maxDecimal {
			return "", errDecimal
		}
		return sign + digits + strings.Repeat("0", point-len(digits)), nil
	default:
		if len(sign)+len(digits)+1 > maxDecimal {
			return "", errDecimal
		}
		return sign + digits[:point] + "." + digits[point:], nil
	}
}
