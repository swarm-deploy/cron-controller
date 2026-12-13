package config_test

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/swarm-deploy/cron-controller/internal/config"
)

func TestDefaults(t *testing.T) {
	t.Setenv("TZ", "")
	cfg, err := config.Decode(strings.NewReader("storage:\n  path: state.db\n"))
	require.NoError(t, err)
	assert.Equal(t, "state.db", cfg.Storage.Path)
	assert.Equal(t, 90, cfg.Storage.RetentionDays)
	assert.Empty(t, cfg.Docker.Host)
	assert.Empty(t, cfg.Scheduler.Timezone)
	assert.Equal(t, 30*time.Second, cfg.Scheduler.DiscoveryInterval)
	assert.Equal(t, 2*time.Second, cfg.Scheduler.PollInterval)
	assert.Equal(t, ":8081", cfg.HealthServer.Address)
	assert.Empty(t, cfg.GRPC.Listen)
	assert.Equal(t, slog.LevelInfo, cfg.Log.Level)
}

func TestConfigurationValidation(t *testing.T) {
	t.Setenv("TZ", "")
	file := filepath.Join(t.TempDir(), "readable.pem")
	require.NoError(t, os.WriteFile(file, []byte("fixture"), 0o600))
	for _, tc := range []struct{ name, input, failure string }{
		{"missing db", "storage: {}", "storage.path"},
		{"blank db", "storage: {path: '  '}", "storage.path"},
		{"retention", "storage: {path: db, retentionDays: 0}", "retentionDays"},
		{"discovery", "storage: {path: db}\nscheduler: {discoveryInterval: -1s}", "intervals"},
		{"poll", "storage: {path: db}\nscheduler: {pollInterval: 0s}", "intervals"},
		{"timezone", "storage: {path: db}\nscheduler: {timezone: Wrong/Zone}", "timezone"},
		{"log", "storage: {path: db}\nlog: {level: verbose}", "level"},
		{"unknown key", "storage: {path: db}\nscheduler: {poll: 1s}", "field poll"},
		{"multiple YAML documents", "storage: {path: db}\n---\n{}", "one YAML document"},
		{"partial TLS", "storage: {path: db}\ngrpc: {tls: {keyFile: key}}", "requires grpc.listen"},
		{"plaintext gRPC", "storage: {path: db}\ngrpc: {listen: ':8080'}", ""},
		{"partial TLS missing identity", fmt.Sprintf("storage: {path: db}\ngrpc: {listen: ':8080', tls: {certFile: %s}}", file), "clientDNSName"},
		{"unreadable TLS", "storage: {path: db}\ngrpc: {listen: ':8080', tls: {clientDNSName: client}}", "certFile"},
		{"TLS", fmt.Sprintf("storage: {path: db}\ngrpc: {listen: ':8080', tls: {certFile: %s, keyFile: %s, clientCAFile: %s, clientDNSName: operator.example}}", file, file, file), ""},
		{"invalid registry CIDR", "storage: {path: db}\nregistries: [{host: docker.io, apiHost: registry.example, allowedCIDRs: [bad]}]", "allowedCIDRs"},
		{"missing registry host", "storage: {path: db}\nregistries: [{apiHost: registry.example}]", "host and apiHost"},
		{"invalid token host", "storage: {path: db}\nregistries: [{host: docker.io, apiHost: registry.example, tokenHosts: ['https://auth.example']}]", "tokenHosts"},
		{"registry", "storage: {path: db}\nregistries: [{host: docker.io, apiHost: registry.example, tokenHosts: [auth.example], allowedCIDRs: ['192.0.2.0/24', '2001:db8::/32']}]", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.Decode(strings.NewReader(tc.input))
			if tc.failure == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.failure)
			}
		})
	}
}
