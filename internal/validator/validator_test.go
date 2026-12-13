package validator

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/api/types/swarm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/swarm-deploy/cron-controller/internal/domain"
)

func validService() swarm.Service {
	one := uint64(1)
	return swarm.Service{
		ID: "service", Meta: swarm.Meta{Version: swarm.Version{Index: 4}},
		Spec: swarm.ServiceSpec{
			Annotations: swarm.Annotations{Labels: map[string]string{ScheduleLabel: "* * * * *"}},
			Mode:        swarm.ServiceMode{Replicated: &swarm.ReplicatedService{Replicas: &one}},
			TaskTemplate: swarm.TaskSpec{
				RestartPolicy: &swarm.RestartPolicy{Condition: swarm.RestartPolicyConditionNone},
			},
		},
	}
}

func TestServiceContract(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*swarm.ServiceSpec)
		code domain.Code
	}{
		{"valid", nil, ""},
		{"removed label", func(s *swarm.ServiceSpec) { s.Labels = nil }, domain.ScheduleRemoved},
		{"empty label", func(s *swarm.ServiceSpec) { s.Labels[ScheduleLabel] = "" }, domain.InvalidSchedule},
		{"global", func(s *swarm.ServiceSpec) {
			s.Mode = swarm.ServiceMode{Global: &swarm.GlobalService{}}
		}, domain.UnsupportedServiceMode},
		{"missing count", func(s *swarm.ServiceSpec) { s.Mode.Replicated.Replicas = nil }, domain.UnsupportedReplicas},
		{"zero replicas", func(s *swarm.ServiceSpec) { *s.Mode.Replicated.Replicas = 0 }, ""},
		{"two replicas", func(s *swarm.ServiceSpec) { *s.Mode.Replicated.Replicas = 2 }, domain.UnsupportedReplicas},
		{"missing restart policy", func(s *swarm.ServiceSpec) {
			s.TaskTemplate.RestartPolicy = nil
		}, domain.RestartPolicyMustBeNone},
		{"restarts", func(s *swarm.ServiceSpec) {
			s.TaskTemplate.RestartPolicy.Condition = swarm.RestartPolicyConditionAny
		}, domain.RestartPolicyMustBeNone},
		{"automatic rollback", func(s *swarm.ServiceSpec) {
			s.UpdateConfig = &swarm.UpdateConfig{FailureAction: swarm.UpdateFailureActionRollback}
		}, domain.AutomaticRollback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := validService()
			if tc.edit != nil {
				tc.edit(&svc.Spec)
			}
			parsed, code := New("Europe/Moscow").Validate(svc)
			assert.Equal(t, tc.code, code)
			if tc.code == "" {
				assert.Equal(t, "Europe/Moscow", parsed.Timezone())
			}
		})
	}
}

func TestSummaryAllowlist(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	svc := validService()
	svc.Spec.Labels["private"] = "excluded-label"
	svc.Spec.TaskTemplate.ContainerSpec = &swarm.ContainerSpec{
		Image: "busybox:1@" + digest, Env: []string{"TEST=excluded-env"},
		Command: []string{"excluded-cmd"}, Args: []string{"excluded-arg"},
		Mounts:  []mount.Mount{{Source: "/home/excluded-path"}},
		Secrets: []*swarm.SecretReference{{SecretName: "excluded-secret"}},
		Configs: []*swarm.ConfigReference{{ConfigName: "excluded-config"}},
	}
	summary := Summary(svc, "* * * * *", "UTC")
	assert.Equal(t, "docker.io/library/busybox:1@"+digest, summary.Image)
	assert.Equal(t, digest, summary.ImageDigest)
	assert.Equal(t, 1, summary.EnvCount)
	assert.Equal(t, 1, summary.ArgsCount)
	assert.Equal(t, 1, summary.MountsCount)
	assert.Equal(t, 1, summary.SecretsCount)
	assert.Equal(t, 1, summary.ConfigsCount)
	body, err := json.Marshal(summary)
	require.NoError(t, err)
	assert.NotContains(t, string(body), "excluded-")
	var fields map[string]any
	require.NoError(t, json.Unmarshal(body, &fields))
	require.Len(t, fields, 17)
	for _, field := range []string{
		"service_id", "service_version", "image", "image_digest", "mode", "replicas",
		"restart_policy_condition", "update_failure_action", "schedule", "effective_tz",
		"rules_source", "output_fields", "env_count", "args_count", "mounts_count", "secrets_count", "configs_count",
	} {
		assert.Contains(t, fields, field)
	}
	svc.Spec.TaskTemplate.ContainerSpec.Image = "https://user:password@registry.test/image:tag"
	unsafe := Summary(svc, "* * * * *", "UTC")
	assert.Empty(t, unsafe.Image)
	assert.Empty(t, unsafe.ImageDigest)
}
