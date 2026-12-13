package artifacts

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"unicode"

	"go.yaml.in/yaml/v3"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const (
	// MappingLabel names the source-to-output field projection.
	MappingLabel = "org.swarm-deploy.cron.artifacts.mapping"
	// MatchLabel names the typed conditions evaluated against the source line.
	MatchLabel = "org.swarm-deploy.cron.artifacts.match"
	// Service identifies rules selected from service labels.
	Service = "service"
	// Image identifies rules selected from verified image labels.
	Image = "image"
	// Unknown indicates that image rules have not yet been resolved.
	Unknown = "unknown"
	// InvalidReason is the redacted diagnostic for invalid artifact rules.
	InvalidReason = "invalid_mapping"
)

var errRules = errors.New(InvalidReason)

// Rules contains a validated projection and typed comparison fingerprints.
type Rules struct {
	// Mapping maps source field fingerprints to their projection instructions.
	Mapping map[string]projectionField `json:"mapping"`
	// Match maps source field fingerprints to hashes of typed canonical literals.
	Match map[string]string `json:"match"`
}

type projectionField struct {
	// Name is the public output field name, when safe to expose.
	Name string `json:"name,omitempty"`
	// Sensitive indicates that either field name denotes or contains a credential.
	Sensitive bool `json:"sensitive,omitempty"`
}

// Select applies service label precedence and reports the rules' collection state.
func Select(service, image map[string]string, imageKnown bool) (string, Rules, domain.CollectionStatus) {
	switch {
	case HasLabels(service):
		rules, state := parse(service)
		return Service, rules, state
	case !imageKnown:
		return Unknown, Rules{}, domain.CollectionPending
	default:
		rules, state := parse(image)
		return Image, rules, state
	}
}

// HasLabels reports whether the source defines either artifact contract label.
func HasLabels(labels map[string]string) bool {
	_, mapping := labels[MappingLabel]
	_, match := labels[MatchLabel]
	return mapping || match
}

func parse(labels map[string]string) (Rules, domain.CollectionStatus) {
	if !HasLabels(labels) {
		return Rules{}, domain.CollectionDisabled
	}
	mapping, err := flatMap(labels[MappingLabel])
	if err != nil {
		return Rules{}, domain.CollectionInvalid
	}
	matchText, hasMatch := labels[MatchLabel]
	if len(mapping) == 0 {
		if hasMatch {
			return Rules{}, domain.CollectionInvalid
		}
		return Rules{}, domain.CollectionDisabled
	}
	rules := Rules{Mapping: map[string]projectionField{}, Match: map[string]string{}}
	outputs := map[string]bool{}
	for key, val := range mapping {
		if val.Type != String || !ValidKey(val.Text) || outputs[val.Text] {
			return Rules{}, domain.CollectionInvalid
		}
		outputs[val.Text] = true
		rules.Mapping[keyFingerprint(key)] = projection(key, val.Text)
	}
	if hasMatch {
		match, matchErr := flatMap(matchText)
		if matchErr != nil {
			return Rules{}, domain.CollectionInvalid
		}
		for key, val := range match {
			rules.Match[keyFingerprint(key)] = fingerprint(val)
		}
	}
	return rules, domain.CollectionPending
}

func flatMap(input string) (map[string]Value, error) {
	decoder := yaml.NewDecoder(strings.NewReader(input))
	var document, extra yaml.Node
	if decoder.Decode(&document) != nil || !errors.Is(decoder.Decode(&extra), io.EOF) ||
		len(document.Content) != 1 {
		return nil, errRules
	}
	root := document.Content[0]
	if root.Kind != yaml.MappingNode || root.Tag != "!!map" || !plainNode(root) {
		return nil, errRules
	}
	const pairSize = 2
	fields := make(map[string]Value, len(root.Content)/pairSize)
	for i := 0; i < len(root.Content); i += pairSize {
		key := root.Content[i]
		if key.Tag != "!!str" || !plainNode(key) || !ValidKey(key.Value) {
			return nil, errRules
		}
		if _, exists := fields[key.Value]; exists {
			return nil, errRules
		}
		val, err := literal(root.Content[i+1])
		if err != nil {
			return nil, err
		}
		fields[key.Value] = val
	}
	return fields, nil
}

func plainNode(node *yaml.Node) bool {
	return node.Anchor == "" && node.Kind != yaml.AliasNode && node.Style&yaml.TaggedStyle == 0
}

func literal(node *yaml.Node) (Value, error) {
	if node.Kind != yaml.ScalarNode || !plainNode(node) {
		return Value{}, errRules
	}
	switch node.Tag {
	case "!!str":
		if node.Style == 0 && looksDecimal(node.Value) {
			return Scalar(Number, node.Value)
		}
		return Scalar(String, node.Value)
	case "!!int", "!!float":
		return Scalar(Number, node.Value)
	case "!!bool":
		return Scalar(Boolean, strings.ToLower(node.Value))
	default:
		return Value{}, errRules
	}
}

// ValidKey checks a source or output field name before reading any lines.
func ValidKey(key string) bool {
	const maxKey = 256
	return len(key) > 0 && len(key) <= maxKey && key != "<<" && !strings.ContainsFunc(key, unicode.IsControl)
}

func projection(key, name string) projectionField {
	if Sensitive(name) || SensitiveKey(name) {
		return projectionField{Sensitive: true}
	}
	return projectionField{Name: name, Sensitive: Sensitive(key) || SensitiveKey(key)}
}

func keyFingerprint(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

func fingerprint(val Value) string {
	sum := sha256.Sum256([]byte(string(val.Type) + "\x00" + val.Text))
	return hex.EncodeToString(sum[:])
}

// OutputFields returns sorted, public field names from valid rules.
func (r Rules) OutputFields() []string {
	fields := []string{}
	for field := range maps.Values(r.Mapping) {
		if field.Name != "" {
			fields = append(fields, field.Name)
		}
	}
	slices.Sort(fields)
	return fields
}

// Snapshot encodes validated rules without storing match literals.
func (r Rules) Snapshot() string {
	var result bytes.Buffer
	// Rules contain only string maps, so encoding to a bytes.Buffer cannot fail.
	_ = json.NewEncoder(&result).Encode(r)
	return strings.TrimSuffix(result.String(), "\n")
}
