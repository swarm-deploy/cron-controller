package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/config"
	"github.com/swarm-deploy/cron-controller/internal/health"
	"github.com/swarm-deploy/cron-controller/internal/metrics"
	"github.com/swarm-deploy/cron-controller/internal/storage"
)

func TestHealthEndpoints(t *testing.T) {
	for _, tc := range []struct {
		path   string
		ready  bool
		status int
	}{
		{"/healthz", false, http.StatusServiceUnavailable},
		{"/healthz", true, http.StatusOK},
		{"/metrics", true, http.StatusOK},
		{"/readyz", false, http.StatusServiceUnavailable},
		{"/readyz", true, http.StatusOK},
	} {
		t.Run(tc.path+"/"+http.StatusText(tc.status), func(t *testing.T) {
			check := func(context.Context) error { return nil }
			handler := health.Handler(func() bool { return tc.ready }, time.Now, check, check, metrics.New().Handler())
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, tc.path, nil))
			assert.Equal(t, tc.status, recorder.Code)
		})
	}
}

func TestProcessLockPrecedesStorageAndDocker(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller.db")
	lock, err := storage.AcquireLock(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, lock.Close()) })
	cfg := config.Config{Storage: config.Storage{Path: path}, Docker: config.Docker{Host: "invalid"}}
	err = serve(t.Context(), cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.ErrorIs(t, err, storage.ErrLockContention)
	_, err = os.Stat(path)
	assert.ErrorIs(t, err, os.ErrNotExist)
}

func TestHealthReportsFailures(t *testing.T) {
	success := func(context.Context) error { return nil }
	failure := func(context.Context) error { return errors.New("offline") }
	handler := health.Handler(func() bool { return true }, time.Now, failure, success, metrics.New().Handler())
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	assert.Equal(t, http.StatusServiceUnavailable, response.Code)
	assert.Contains(t, response.Body.String(), `"docker_reachable":false`)
	assert.Contains(t, response.Body.String(), `"sqlite_writable":true`)
}

func TestSafeErrorRedactsSecrets(t *testing.T) {
	assert.Equal(t, "dial tcp https://docker.internal:2376 failed",
		artifacts.SafeError(errors.New("dial tcp https://admin:secret@docker.internal:2376\nfailed")))
	assert.Equal(t, "[redacted]",
		artifacts.SafeError(errors.New("Authorization: Bearer super-secret-token")))
}
