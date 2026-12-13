package artifacts

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
)

var (
	errLine      = errors.New("malformed_line")
	errDuplicate = errors.New("duplicate_line_key")
)

// Project checks the original keys, then returns only the mapped fields.
// A diagnostic contains a stable reason and never includes original line contents.
func (r Rules) Project(line []byte) (map[string]Value, string) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 {
		return nil, ""
	}
	var fields map[string]Value
	var err error
	if line[0] == '{' {
		fields, err = r.jsonFields(line)
	} else {
		fields, err = r.textFields(string(line))
	}
	if err != nil {
		return nil, err.Error()
	}
	for key, expected := range r.Match {
		value, ok := fields[key]
		if !ok || fingerprint(value) != expected {
			return nil, ""
		}
	}
	projected := make(map[string]Value, len(r.Mapping))
	sensitive := false
	for key, field := range r.Mapping {
		value, ok := fields[key]
		if !ok {
			return nil, ""
		}
		sensitive = sensitive || field.Sensitive || Sensitive(value.Text)
		projected[field.Name] = value
	}
	if sensitive {
		return nil, "sensitive_projection"
	}
	return projected, ""
}

func (r Rules) jsonFields(line []byte) (map[string]Value, error) {
	decoder := json.NewDecoder(bytes.NewReader(line))
	if _, err := decoder.Token(); err != nil {
		return nil, errLine
	}
	seen := map[string]bool{}
	fields := map[string]Value{}
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return nil, errLine
		}
		if seen[key] {
			return nil, errDuplicate
		}
		seen[key] = true
		var raw json.RawMessage
		if decoder.Decode(&raw) != nil {
			return nil, errLine
		}
		hash := keyFingerprint(key)
		if !r.wants(hash) {
			continue
		}
		scalar, err := jsonScalar(raw)
		if err != nil {
			return nil, err
		}
		if scalar.Type != "" {
			fields[hash] = scalar
		}
	}
	if _, err := decoder.Token(); err != nil {
		return nil, errLine
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errLine
	}
	return fields, nil
}

func jsonScalar(raw json.RawMessage) (Value, error) {
	switch raw[0] {
	case '"':
		var val string
		if json.Unmarshal(raw, &val) != nil {
			return Value{}, errLine
		}
		return Scalar(String, val)
	case 't', 'f':
		return Scalar(Boolean, string(raw))
	case 'n', '{', '[':
		return Value{}, nil
	default:
		if len(raw) > maxDecimal {
			return Value{}, errDecimal
		}
		return Scalar(Number, string(raw))
	}
}

func (r Rules) textFields(line string) (map[string]Value, error) {
	fields := map[string]Value{}
	seen := map[string]bool{}
	for line = trimSeparators(line); line != ""; line = trimSeparators(line) {
		key, rest, err := textToken(line, true)
		if err != nil || rest == "" || rest[0] != '=' || key == "" {
			return nil, errLine
		}
		if seen[key] {
			return nil, errDuplicate
		}
		value, next, err := textToken(rest[1:], false)
		if err != nil || (next != "" && trimSeparators(next) == next) {
			return nil, errLine
		}
		seen[key] = true
		if hash := keyFingerprint(key); r.wants(hash) {
			fields[hash] = Value{Type: String, Text: value}
		}
		line = next
	}
	return fields, nil
}

func (r Rules) wants(source string) bool {
	_, mapped := r.Mapping[source]
	_, matched := r.Match[source]
	return mapped || matched
}

func textToken(line string, key bool) (string, string, error) {
	if strings.HasPrefix(line, `"`) {
		quoted, err := strconv.QuotedPrefix(line)
		if err != nil {
			return "", "", errLine
		}
		value, err := strconv.Unquote(quoted)
		return value, line[len(quoted):], err
	}
	separators := " \t\r\n"
	if key {
		separators += "="
	}
	if end := strings.IndexAny(line, separators); end >= 0 {
		return line[:end], line[end:], nil
	}
	return line, "", nil
}

func trimSeparators(value string) string { return strings.TrimLeft(value, " \t\r\n") }
