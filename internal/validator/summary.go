package validator

import (
	_ "crypto/sha256" // Register OCI digest validation.
	_ "crypto/sha512" // Register OCI SHA-384 and SHA-512 digest validation.

	"github.com/distribution/reference"
	"github.com/docker/docker/api/types/swarm"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
)

// SpecSummary is the complete allowlist of service fields persisted and shown in previews.
type SpecSummary struct {
	// ServiceID is the Swarm service identity.
	ServiceID string `json:"service_id"`
	// ServiceVersion is the observed optimistic version.
	ServiceVersion uint64 `json:"service_version"`
	// Image is the normalized reference.
	Image string `json:"image"`
	// ImageDigest is the immutable digest if the reference supplies one.
	ImageDigest string `json:"image_digest"`
	// Mode is the service scheduling mode.
	Mode string `json:"mode"`
	// Replicas is the desired replica count when it is defined.
	Replicas *uint64 `json:"replicas"`
	// RestartPolicyCondition is the configured restart condition.
	RestartPolicyCondition string `json:"restart_policy_condition"`
	// UpdateFailureAction is the configured update failure action.
	UpdateFailureAction string `json:"update_failure_action"`
	// Schedule is the validated cron expression.
	Schedule string `json:"schedule"`
	// EffectiveTZ is the resolved cron timezone.
	EffectiveTZ string `json:"effective_tz"`
	// RulesSource identifies the source of artifact rules.
	RulesSource string `json:"rules_source"`
	// OutputFields lists artifact output field names.
	OutputFields []string `json:"output_fields"`
	// EnvCount is the count of configured environment entries.
	EnvCount int `json:"env_count"`
	// ArgsCount is the argument count.
	ArgsCount int `json:"args_count"`
	// MountsCount is the mount count.
	MountsCount int `json:"mounts_count"`
	// SecretsCount is the count of secret references.
	SecretsCount int `json:"secrets_count"`
	// ConfigsCount is the count of config references.
	ConfigsCount int `json:"configs_count"`
}

// Summary copies only allowed fields from the Swarm service specification.
func Summary(service swarm.Service, expression, zone string) SpecSummary {
	spec := service.Spec
	source, rules, _ := artifacts.Select(spec.Labels, nil, false)
	summary := SpecSummary{
		ServiceID: service.ID, ServiceVersion: service.Version.Index,
		Schedule: expression, EffectiveTZ: zone, RulesSource: source,
	}
	if source != artifacts.Unknown {
		summary.OutputFields = rules.OutputFields()
	}
	switch {
	case spec.Mode.Replicated != nil:
		summary.Mode = "replicated"
		summary.Replicas = spec.Mode.Replicated.Replicas
	case spec.Mode.Global != nil:
		summary.Mode = "global"
	case spec.Mode.ReplicatedJob != nil:
		summary.Mode = "replicated-job"
	case spec.Mode.GlobalJob != nil:
		summary.Mode = "global-job"
	}
	if spec.TaskTemplate.RestartPolicy != nil {
		summary.RestartPolicyCondition = string(spec.TaskTemplate.RestartPolicy.Condition)
	}
	if spec.UpdateConfig != nil {
		summary.UpdateFailureAction = spec.UpdateConfig.FailureAction
	}
	if container := spec.TaskTemplate.ContainerSpec; container != nil {
		summary.Image, summary.ImageDigest = Image(container.Image)
		summary.EnvCount = len(container.Env)
		summary.ArgsCount = len(container.Args)
		summary.MountsCount = len(container.Mounts)
		summary.SecretsCount = len(container.Secrets)
		summary.ConfigsCount = len(container.Configs)
	}
	return summary
}

// Image normalizes a valid image reference, omitting malformed or credential-bearing values.
func Image(value string) (string, string) {
	named, err := reference.ParseNormalizedNamed(value)
	if err != nil {
		return "", ""
	}
	if canonical, ok := named.(reference.Canonical); ok {
		return named.String(), canonical.Digest().String()
	}
	return reference.TagNameOnly(named).String(), ""
}
