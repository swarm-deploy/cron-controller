package metrics

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

func TestBlockedRuleAndSeriesLifecycle(t *testing.T) {
	file, err := os.Open("../../monitoring/prometheus-rules.yaml")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	type rule struct {
		Alert       string            `yaml:"alert"`
		Expr        string            `yaml:"expr"`
		For         string            `yaml:"for"`
		Labels      map[string]string `yaml:"labels"`
		Annotations map[string]string `yaml:"annotations"`
	}
	var document struct {
		Groups []struct {
			Name  string `yaml:"name"`
			Rules []rule `yaml:"rules"`
		} `yaml:"groups"`
	}
	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)
	require.NoError(t, decoder.Decode(&document))
	require.Len(t, document.Groups, 1)
	require.Len(t, document.Groups[0].Rules, 1)
	got := document.Groups[0].Rules[0]
	assert.Equal(t, "CronJobBlocked", got.Alert)
	assert.Equal(t, "cron_jobs_blocked == 1", got.Expr)
	duration, err := time.ParseDuration(got.For)
	require.NoError(t, err)
	assert.Equal(t, 5*time.Minute, duration)
	assert.Equal(t, "warning", got.Labels["severity"])
	assert.NotEmpty(t, got.Annotations["summary"])

	m := New()
	m.Jobs(map[string]string{"job": "previous_uncertain"})
	assert.Equal(t, float64(1), testutil.ToFloat64(m.blocked.WithLabelValues("job", "previous_uncertain")))
	m.Jobs(map[string]string{"job": "invalid_schedule", "other": "invalid_schedule"})
	assert.Equal(t, float64(0), testutil.ToFloat64(m.blocked.WithLabelValues("job", "previous_uncertain")))
	assert.Equal(t, float64(1), testutil.ToFloat64(m.blocked.WithLabelValues("job", "invalid_schedule")))
	m.Jobs(map[string]string{"job": "", "other": "invalid_schedule"})
	assert.Equal(t, float64(0), testutil.ToFloat64(m.blocked.WithLabelValues("job", "invalid_schedule")))
	m.Jobs(map[string]string{"other": "invalid_schedule"})
	expect := `# HELP cron_jobs_blocked Whether a job is blocked by slot uncertainty or an invalid specification.
# TYPE cron_jobs_blocked gauge
cron_jobs_blocked{job_id="other",reason="invalid_schedule"} 1
`
	assert.NoError(t, testutil.GatherAndCompare(m.registry, strings.NewReader(expect), "cron_jobs_blocked"))
}

func TestCountersAndReconcileTimestamp(t *testing.T) {
	m := New()
	m.Unknown()
	m.Skipped("previous_uncertain")
	m.Skipped("previous_active")
	m.Skipped("previous_active")
	m.Reconciled(time.Unix(42, 0))
	assert.Equal(t, float64(1), testutil.ToFloat64(m.unknown))
	assert.Equal(t, float64(1), testutil.ToFloat64(m.skipped.WithLabelValues("previous_uncertain")))
	assert.Equal(t, float64(2), testutil.ToFloat64(m.skipped.WithLabelValues("previous_active")))
	assert.Equal(t, float64(42), testutil.ToFloat64(m.lastSuccess))
}
