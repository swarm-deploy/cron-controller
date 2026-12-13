package artifacts

import (
	"bufio"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

func TestRuleSelection(t *testing.T) {
	image := map[string]string{MappingLabel: "{database: name}"}
	for _, tc := range []struct {
		name       string
		service    map[string]string
		imageKnown bool
		source     string
		status     domain.CollectionStatus
	}{
		{"unresolved image", nil, false, Unknown, domain.CollectionPending},
		{"image", nil, true, Image, domain.CollectionPending},
		{"service", map[string]string{MappingLabel: "{db: out}"}, true, Service, domain.CollectionPending},
		{"disabled override", map[string]string{MappingLabel: "{}"}, true, Service, domain.CollectionDisabled},
		{"invalid override", map[string]string{MatchLabel: "{}"}, true, Service, domain.CollectionInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, rules, state := Select(tc.service, image, tc.imageKnown)
			assert.Equal(t, tc.source, source)
			assert.Equal(t, tc.status, state)
			if tc.name == "service" {
				assert.Equal(t, []string{"out"}, rules.OutputFields())
			} else if tc.name == "image" {
				assert.Equal(t, []string{"name"}, rules.OutputFields())
			}
		})
	}
	_, _, state := Select(nil, nil, true)
	assert.Equal(t, domain.CollectionDisabled, state)
}

func TestInvalidRules(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mapping string
		match   *string
	}{
		{"empty mapping label", "", nil},
		{"empty match label", "{a: out}", new("")},
		{"empty mapping with match", "{}", new("{}")},
		{"duplicate source", "{a: out, a: other}", nil},
		{"duplicate output", "{a: out, b: out}", nil},
		{"duplicate match", "{a: out}", new("{a: 1, a: 2}")},
		{"nested mapping", "{a: {b: out}}", nil},
		{"nested match", "{a: out}", new("{a: [1]}")},
		{"mapping array", "[a, out]", nil},
		{"multiple YAML documents", "{a: out}\n---\n{b: two}", nil},
		{"mapping non-string output", "{a: 1}", nil},
		{"non-string key", "{1: out}", nil},
		{"empty key", `{"": out}`, nil},
		{"null", "{a: out}", new("{a: null}")},
		{"date", "{a: out}", new("{a: 2026-01-02}")},
		{"timestamp", "{a: out}", new("{a: 2026-01-02T00:00:00Z}")},
		{"custom tag", "{a: out}", new("{a: !opaque value}")},
		{"explicit type tag", "{a: out}", new("{a: !!str value}")},
		{"anchor", "{a: &out name}", nil},
		{"alias", "{a: &o name, b: *o}", nil},
		{"merge", "{<<: out}", nil},
		{"quoted merge", `{"<<": out}`, nil},
		{"infinity", "{a: out}", new("{a: .inf}")},
		{"NaN", "{a: out}", new("{a: .nan}")},
		{"hex", "{a: out}", new("{a: 0x10}")},
		{"oversized exponent", "{a: out}", new("{a: 1e128}")},
		{"YAML numeric overflow", "{a: out}", new("{a: 1e9999}")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			labels := map[string]string{MappingLabel: tc.mapping}
			if tc.match != nil {
				labels[MatchLabel] = *tc.match
			}
			_, rules, state := Select(labels, nil, false)
			assert.Equal(t, domain.CollectionInvalid, state)
			assert.Empty(t, rules.OutputFields())
		})
	}
}

func TestProjection(t *testing.T) {
	for _, tc := range []struct {
		name, match, line string
		found             bool
		diagnostic        string
	}{
		{"JSON boolean", "{code: true}", `{"code":true,"selected":"a"}`, true, ""},
		{"JSON boolean versus text", "{code: true}", `{"code":"true","selected":"a"}`, false, ""},
		{"text boolean is string", "{code: true}", `code=true selected=a`, false, ""},
		{"text boolean matches text", `{code: "true"}`, `code=true selected="a"`, true, ""},
		{"numbers canonicalize", "{code: 200}", `{"code":200.0,"selected":"a"}`, true, ""},
		{"numeric string distinct", "{code: 200}", `{"code":"200","selected":"a"}`, false, ""},
		{"text number is string", "{code: 200}", `code=200 selected=a`, false, ""},
		{"text number matches text", `{code: "200"}`, `code=200 selected=a`, true, ""},
		{"empty JSON string", `{code: ""}`, `{"code":"","selected":""}`, true, ""},
		{"empty text string", `{code: ""}`, `code="" selected=""`, true, ""},
		{"null never equals empty", `{code: ""}`, `{"code":null,"selected":"a"}`, false, ""},
		{"missing match", "{code: true}", `{"selected":"a"}`, false, ""},
		{"object on match key", "{code: true}", `{"code":{"nested":true},"selected":"a"}`, false, ""},
		{"nested unrelated value", "{}", `{"nested":{"nested":[{}]},"selected":"a"}`, true, ""},
		{"oversized unrelated number", "{}", `{"nested":1e9999,"selected":"a"}`, true, ""},
		{"missing projection", "{}", `{"other":"a"}`, false, ""},
		{"null projection", "{}", `{"selected":null}`, false, ""},
		{"nested projection", "{}", `{"selected":{"value":"a"}}`, false, ""},
		{"array projection", "{}", `{"selected":["a"]}`, false, ""},
		{"case sensitive", "{Code: true}", `{"code":true,"selected":"a"}`, false, ""},
		{"literal dot", "{code.name: true}", `{"code.name":true,"selected":"a"}`, true, ""},
		{"no nested traversal", "{code.name: true}", `{"code":{"name":true},"selected":"a"}`, false, ""},
		{"duplicate unrelated JSON key", "{}", `{"selected":"a","x":1,"\u0078":2}`, false, "duplicate_line_key"},
		{"duplicate slog key", "{}", `selected=a database=a database=b`, false, "duplicate_line_key"},
		{"trailing JSON", "{}", `{"selected":"a"}{}`, false, "malformed_line"},
		{"oversized number", "{}", `{"selected":1e128}`, false, "invalid or oversized decimal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, rules, state := Select(map[string]string{MappingLabel: "{selected: output}", MatchLabel: tc.match}, nil, false)
			require.Equal(t, domain.CollectionPending, state)
			fields, reason := rules.Project([]byte(tc.line))
			assert.Equal(t, tc.found, fields != nil)
			assert.Equal(t, tc.diagnostic, reason)
			if tc.found {
				assert.Len(t, fields, 1)
			}
		})
	}
}

func TestSlogEscapesAndTypes(t *testing.T) {
	_, rules, status := Select(map[string]string{MappingLabel: `{"key space": "field", count: count}`}, nil, false)
	require.Equal(t, domain.CollectionPending, status)
	fields, reason := rules.Project([]byte(`time=2026-01-02T00:00:00Z msg="backup finished" "key space"="a \"quoted\" value\\path\n" count=200`))
	require.Empty(t, reason)
	assert.Equal(t, Value{Type: String, Text: "a \"quoted\" value\\path\n"}, fields["field"])
	assert.Equal(t, Value{Type: String, Text: "200"}, fields["count"])
}

func TestDecimalNormalization(t *testing.T) {
	for input, want := range map[string]string{
		"200.0": "200", "-0.00": "0", "0e999999999": "0", "1.2300e+2": "123", "001.200": "1.2",
		"+.35": "0.35", "1e127": "1" + strings.Repeat("0", 127), "1e-126": "0." + strings.Repeat("0", 125) + "1",
		"-2.50E-2": "-0.025",
	} {
		t.Run(input, func(t *testing.T) {
			got, err := Scalar(Number, input)
			require.NoError(t, err)
			assert.Equal(t, want, got.Text)
		})
	}
	for _, input := range []string{"1e128", "-1e127", "1e-127", "NaN", "Inf", "0x45", "1_000", "1e999999999", strings.Repeat("1", 129)} {
		_, err := Scalar(Number, input)
		assert.ErrorIs(t, err, errDecimal, input)
	}
}

func TestPostgresBackupJSONL(t *testing.T) {
	_, rules, status := Select(nil, map[string]string{
		MappingLabel: "{database: database, bytes: size, uri: location}", MatchLabel: "{success: true}",
	}, true)
	require.Equal(t, domain.CollectionPending, status)
	file, err := os.Open("testdata/postgres-backup.jsonl")
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	scanner := bufio.NewScanner(file)
	require.True(t, scanner.Scan())
	fields, reason := rules.Project(scanner.Bytes())
	assert.Nil(t, fields)
	assert.Empty(t, reason)
	require.True(t, scanner.Scan())
	fields, reason = rules.Project(scanner.Bytes())
	require.Empty(t, reason)
	assert.Equal(t, map[string]Value{
		"database": {Type: String, Text: "warehouse"}, "size": {Type: Number, Text: "300"},
		"location": {Type: String, Text: "s3://backups/warehouse.sql"},
	}, fields)
	require.True(t, scanner.Scan())
	fields, reason = rules.Project(scanner.Bytes())
	assert.Nil(t, fields)
	assert.Equal(t, "sensitive_projection", reason)
	require.False(t, scanner.Scan())
	require.NoError(t, scanner.Err())
}

func TestSensitiveProjection(t *testing.T) {
	_, rules, status := Select(map[string]string{MappingLabel: "{key: value}"}, nil, false)
	require.Equal(t, domain.CollectionPending, status)
	for _, input := range []string{
		`key="postgresql://db:secret@db.example/app"`,
		`key="redis://:secret@redis.example/app"`,
		`key="https://object.example/path?X-Amz-%53ignature=hidden"`,
		`key="https://object.example/path?Signature=hidden&AWSAccessKeyId=hidden"`,
		`key="Bearer bearer-credential"`, `key=eyJhbGciOi.test.test`,
		`key="-----BEGIN OPENSSH PRIVATE KEY-----"`,
		`key="Authorization: Basic dXNlcjpzZWNyZXQ="`,
	} {
		fields, reason := rules.Project([]byte(input))
		assert.Nil(t, fields)
		assert.Equal(t, "sensitive_projection", reason)
	}
	_, restricted, state := Select(map[string]string{MappingLabel: "{key: Authorization}"}, nil, false)
	require.Equal(t, domain.CollectionPending, state)
	assert.Empty(t, restricted.OutputFields())
	fields, reason := restricted.Project([]byte("key=secret"))
	assert.Nil(t, fields)
	assert.Equal(t, "sensitive_projection", reason)
	const sensitiveKey = "https://object.example/path?X-Amz-Signature=hidden"
	_, redactedRules, state := Select(map[string]string{MappingLabel: `{"` + sensitiveKey + `": safe}`}, nil, false)
	require.Equal(t, domain.CollectionPending, state)
	fields, reason = redactedRules.Project([]byte(`{"` + sensitiveKey + `":"safe"}`))
	assert.Nil(t, fields)
	assert.Equal(t, "sensitive_projection", reason)
	assert.NotContains(t, redactedRules.Snapshot(), "hidden")
	_, match, state := Select(map[string]string{
		MappingLabel: "{key: value}", MatchLabel: "{unmapped: safe-private-literal}",
	}, nil, false)
	require.Equal(t, domain.CollectionPending, state)
	assert.NotContains(t, match.Snapshot(), "safe-private-literal")
}
