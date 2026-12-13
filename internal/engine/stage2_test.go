package engine

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/metrics"
)

func TestTaskUsesRulesCapturedAtDispatch(t *testing.T) {
	for _, tc := range []struct {
		name, mapping string
		want          domain.CollectionStatus
	}{
		{"captured projection", "{db: name}", domain.CollectionPending},
		{"disabled", "{}", domain.CollectionDisabled},
		{"invalid mapping", "{db: [bad]}", domain.CollectionInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			svc := service(0)
			svc.Spec.Labels[artifacts.MappingLabel] = tc.mapping
			svc.Spec.TaskTemplate.ContainerSpec.TTY = true
			job := f.start(svc)
			run, updated := f.launch(job, svc, nil)
			task := taskFor(updated, "confirmed", f.now.Add(time.Second), swarm.TaskStateComplete)
			updated.Spec.Labels[artifacts.MappingLabel] = "{changed: wrong}"
			f.now = f.now.Add(3 * time.Second)
			f.expectObservation(updated, []swarm.Node{readyNode("node")}, task)
			require.NoError(t, f.engine.Poll(f.ctx))
			saved, err := f.store.Task(f.ctx, run.ID, task.ID)
			require.NoError(t, err)
			assert.Equal(t, artifacts.Service, saved.RulesSource)
			assert.Equal(t, tc.want, saved.CollectionStatus)
			assert.True(t, value(saved.TTY))
			if tc.want == domain.CollectionPending {
				require.NotNil(t, saved.RulesJSON)
				assert.Contains(t, *saved.RulesJSON, "name")
				assert.NotContains(t, *saved.RulesJSON, "wrong")
				require.NotNil(t, run.SpecSummaryJSON)
				assert.Contains(t, *run.SpecSummaryJSON, `"output_fields":["name"]`)
			}
			if tc.want == domain.CollectionInvalid {
				assert.Equal(t, domain.Code(artifacts.InvalidReason), value(job.MappingError))
			}
			final, err := f.store.Run(f.ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, domain.Succeeded, final.Status)
			assert.Equal(t, tc.want, final.CollectionStatus)
		})
	}
}

func TestSchedulerMetricsIgnoreFailedPassAndRepeatedUnknown(t *testing.T) {
	f := newFixture(t)
	instruments := metrics.New()
	f.engine.options.Metrics = instruments
	svc := service(0)
	job := f.start(svc)
	last := f.now
	run, updated := f.launch(job, svc, context.DeadlineExceeded)
	assert.Equal(t, uint64(1), f.engine.UnknownCount())
	f.now = f.now.Add(time.Second)
	f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(swarm.Service{}, errors.New("offline"))
	require.NoError(t, f.engine.Poll(f.ctx))
	assert.Equal(t, last, f.engine.LastReconcile())

	task := taskFor(updated, "first", f.now, swarm.TaskStateRunning)
	f.now = f.now.Add(time.Second)
	node := []swarm.Node{readyNode("node")}
	f.expectObservation(updated, node, task)
	require.NoError(t, f.engine.Poll(f.ctx))
	assert.Equal(t, f.now, f.engine.LastReconcile())
	active, err := f.store.Run(f.ctx, run.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.Executing, active.Status)
	require.True(t, active.EverUnknown)

	f.now = f.now.Add(time.Second)
	f.docker.EXPECT().InspectService(gomock.Any(), svc.ID).Return(swarm.Service{}, errors.New("offline"))
	require.NoError(t, f.engine.Poll(f.ctx))
	assert.Equal(t, uint64(1), f.engine.UnknownCount())
	response := httptest.NewRecorder()
	instruments.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Contains(t, response.Body.String(), "cron_runs_unknown_total 1")
	assert.Contains(t, response.Body.String(), `cron_jobs_blocked{job_id="`+job.ID+`",reason="previous_uncertain"} 1`)

	f.docker.EXPECT().ListServices(f.ctx).Return(nil, nil)
	require.NoError(t, f.engine.Discover(f.ctx))
	response = httptest.NewRecorder()
	instruments.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.NotContains(t, response.Body.String(), job.ID)
}
