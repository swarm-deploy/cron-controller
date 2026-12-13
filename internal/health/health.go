// Package health serves controller health, readiness, and metrics.
package health

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

const probeTimeout = 2 * time.Second

type state struct {
	// DockerReachable reports the live Docker ping result.
	DockerReachable bool `json:"docker_reachable"`
	// SQLiteWritable reports the live database write probe result.
	SQLiteWritable bool `json:"sqlite_writable"`
	// LastReconcile is the most recent successful pass, if observed.
	LastReconcile *time.Time `json:"last_reconcile_at"`
	// Ready reports whether the startup barrier has opened.
	Ready bool `json:"ready"`
}

// Handler creates the health and metrics routes.
func Handler(ready func() bool, lastReconcile func() time.Time, ping, writable func(context.Context) error,
	metrics http.Handler,
) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if ready() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), probeTimeout)
		defer cancel()
		dockerResult := make(chan bool, 1)
		go func() { dockerResult <- ping(ctx) == nil }()
		report := state{Ready: ready(), SQLiteWritable: writable(ctx) == nil, DockerReachable: <-dockerResult}
		if last := lastReconcile(); !last.IsZero() {
			report.LastReconcile = &last
		}
		w.Header().Set("Content-Type", "application/json")
		if !report.Ready || !report.DockerReachable || !report.SQLiteWritable || report.LastReconcile == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(report)
	})
	return mux
}
