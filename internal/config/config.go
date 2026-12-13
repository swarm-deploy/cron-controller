// Package config loads and validates the controller's YAML settings.
package config

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/swarm-deploy/cron-controller/internal/schedule"
	"go.yaml.in/yaml/v3"
)

// Config contains the controller's startup configuration.
type Config struct {
	// Storage configures SQLite and retention.
	Storage Storage `yaml:"storage"`
	// Docker configures the Swarm endpoint.
	Docker Docker `yaml:"docker"`
	// Scheduler configures discovery and polling.
	Scheduler Scheduler `yaml:"scheduler"`
	// HealthServer configures the health HTTP endpoint.
	HealthServer HealthServer `yaml:"healthServer"`
	// GRPC configures the optional gRPC API.
	GRPC GRPC `yaml:"grpc"`
	// Registries optionally configures private OCI registries, custom CAs, allowed CIDRs, or credentials.
	Registries []Registry `yaml:"registries"`
	// Log controls JSON log verbosity.
	Log Log `yaml:"log"`
}

// Storage contains database settings.
type Storage struct {
	// Path is the SQLite file path.
	Path string `yaml:"path"`
	// RetentionDays sets the history retention window.
	RetentionDays int `yaml:"retentionDays"`
}

// Docker contains Docker endpoint settings.
type Docker struct {
	// Host overrides the Docker endpoint selected from the environment.
	Host string `yaml:"host"`
}

// Scheduler contains runtime scheduling settings.
type Scheduler struct {
	// Timezone overrides the TZ environment variable.
	Timezone string `yaml:"timezone"`
	// DiscoveryInterval is the interval between service discoveries.
	DiscoveryInterval time.Duration `yaml:"discoveryInterval"`
	// PollInterval is the interval between run polls.
	PollInterval time.Duration `yaml:"pollInterval"`
}

// HealthServer contains health endpoint settings.
type HealthServer struct {
	// Address is the listen address of the health HTTP server.
	Address string `yaml:"address"`
}

// GRPC contains API endpoint settings.
type GRPC struct {
	// Listen enables the gRPC listener when set.
	Listen string `yaml:"listen"`
	// TLS contains optional mutual TLS settings.
	TLS TLS `yaml:"tls"`
}

// TLS contains optional API mutual TLS settings.
type TLS struct {
	// CertFile is the path to the server certificate.
	CertFile string `yaml:"certFile"`
	// KeyFile is the path to the server private key.
	KeyFile string `yaml:"keyFile"`
	// ClientCAFile is the path to the trusted client CA.
	ClientCAFile string `yaml:"clientCAFile"`
	// ClientDNSName is the required DNS identity of clients.
	ClientDNSName string `yaml:"clientDNSName"`
}

// Enabled reports whether mutual TLS settings are configured.
func (t TLS) Enabled() bool {
	return strings.TrimSpace(t.CertFile) != "" ||
		strings.TrimSpace(t.KeyFile) != "" ||
		strings.TrimSpace(t.ClientCAFile) != "" ||
		strings.TrimSpace(t.ClientDNSName) != ""
}

// Registry describes a trusted registry and its token endpoints.
type Registry struct {
	// Host is the authority used in image references.
	Host string `yaml:"host"`
	// APIHost is the registry API authority.
	APIHost string `yaml:"apiHost"`
	// TokenHosts lists permitted token endpoint authorities.
	TokenHosts []string `yaml:"tokenHosts"`
	// AllowedCIDRs lists permitted registry address ranges.
	AllowedCIDRs []string `yaml:"allowedCIDRs"`
	// CAFile optionally supplies a trusted registry CA.
	CAFile string `yaml:"caFile"`
	// DockerConfigFile optionally supplies registry credentials.
	DockerConfigFile string `yaml:"dockerConfigFile"`
}

// Log contains logging settings.
type Log struct {
	// Level is the minimum structured log level.
	Level slog.Level `yaml:"level"`
}

// Load opens and validates one YAML document.
func Load(path string) (Config, error) {
	file, err := os.Open(path) // #nosec G304 -- The operator selects this startup configuration.
	if err != nil {
		return Config{}, fmt.Errorf("open configuration: %w", err)
	}
	defer func() { _ = file.Close() }()
	return Decode(file)
}

// Decode reads one YAML document, applying defaults before decoding.
func Decode(reader io.Reader) (Config, error) {
	const retention = 90
	const discovery = 30 * time.Second
	const polling = 2 * time.Second
	cfg := Config{
		Storage:      Storage{RetentionDays: retention},
		Scheduler:    Scheduler{DiscoveryInterval: discovery, PollInterval: polling},
		HealthServer: HealthServer{Address: ":8081"},
	}
	decoder := yaml.NewDecoder(reader)
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode configuration: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return Config{}, errors.New("configuration must contain one YAML document")
	}
	if cfg.HealthServer.Address == "" {
		cfg.HealthServer.Address = ":8081"
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validate() error {
	switch {
	case strings.TrimSpace(c.Storage.Path) == "":
		return errors.New("storage.path is required")
	case c.Storage.RetentionDays <= 0:
		return errors.New("storage.retentionDays must be positive")
	case c.Scheduler.DiscoveryInterval <= 0 || c.Scheduler.PollInterval <= 0:
		return errors.New("scheduler intervals must be positive")
	}
	if _, err := schedule.Location(c.Scheduler.Timezone); err != nil {
		return fmt.Errorf("validate scheduler timezone: %w", err)
	}
	if err := c.GRPC.validate(); err != nil {
		return err
	}
	for i, registry := range c.Registries {
		if err := registry.validate(); err != nil {
			return fmt.Errorf("registries[%d]: %w", i, err)
		}
	}
	return nil
}
