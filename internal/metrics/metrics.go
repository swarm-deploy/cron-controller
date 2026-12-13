// Package metrics exports bounded controller metrics through a dedicated Prometheus registry.
package metrics

import (
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics contains the scheduler's Prometheus instruments.
type Metrics struct {
	registry    *prometheus.Registry
	blocked     *prometheus.GaugeVec
	unknown     prometheus.Counter
	skipped     *prometheus.CounterVec
	lastSuccess prometheus.Gauge
	mu          sync.Mutex
	known       map[string]string
}

// New registers the controller metrics in an isolated registry.
func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		blocked: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cron_jobs_blocked", Help: "Whether a job is blocked by slot uncertainty or an invalid specification.",
		}, []string{"job_id", "reason"}),
		unknown: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cron_runs_unknown_total", Help: "Runs entering the unknown state for the first time in their lifetime.",
		}),
		skipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cron_runs_skipped_total", Help: "Scheduled runs skipped by reason.",
		}, []string{"reason"}),
		lastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "cron_scheduler_last_success_timestamp_seconds",
			Help: "Unix timestamp of the last successful scheduler reconcile.",
		}),
		known: map[string]string{},
	}
	m.registry.MustRegister(m.blocked, m.unknown, m.skipped, m.lastSuccess)
	return m
}

// Handler serves Prometheus exposition for these instruments.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// Jobs publishes the blocked reason for each discovered job. An empty reason clears the gauge.
func (m *Metrics) Jobs(reasons map[string]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, previous := range m.known {
		reason, exists := reasons[id]
		switch {
		case !exists:
			m.blocked.DeletePartialMatch(prometheus.Labels{"job_id": id})
		case previous != "" && previous != reason:
			m.blocked.WithLabelValues(id, previous).Set(0)
		}
	}
	for id, reason := range reasons {
		if reason != "" {
			m.blocked.WithLabelValues(id, reason).Set(1)
		}
	}
	m.known = reasons
}

// Unknown counts a newly persisted first transition into unknown.
func (m *Metrics) Unknown() { m.unknown.Inc() }

// Skipped counts one committed skipped occurrence.
func (m *Metrics) Skipped(reason string) { m.skipped.WithLabelValues(reason).Inc() }

// Reconciled records the latest successful reconcile instant.
func (m *Metrics) Reconciled(at time.Time) { m.lastSuccess.Set(float64(at.Unix())) }
