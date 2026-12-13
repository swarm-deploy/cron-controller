// Package registry reads immutable OCI image metadata from HTTPS registries.
package registry

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/config"
	"github.com/swarm-deploy/cron-controller/internal/domain"
)

const (
	fetchLimit    = 10 * time.Second
	documentLimit = 4 << 20
	cacheLimit    = 64
	headerLimit   = 64 << 10
)

type reason string

func (r reason) Error() string { return string(r) }

// Client resolves saved image digests over HTTPS, using system roots for public
// registries and operator-configured overrides for private endpoints or credentials.
type Client struct {
	endpoints    map[string]*endpoint
	publicClient *http.Client
	publicBlobs  *http.Client
	publicErr    error
	mu           sync.Mutex
	labels       map[digest.Digest]map[string]string
}

type endpoint struct {
	host              string
	client            *http.Client
	blobs             *http.Client
	tokenHosts        map[string]bool
	allowAnyTokenHost bool
	auth              map[string]credential
	setupErr          error
}

type credential struct {
	user, password string
}

// New prepares default public HTTPS transport and each configured registry's overrides.
// A configuration error is isolated to the corresponding registry.
func New(registries []config.Registry) *Client {
	client := &Client{endpoints: map[string]*endpoint{}, labels: map[digest.Digest]map[string]string{}}
	client.publicClient, client.publicBlobs, client.publicErr = newHTTPClients(config.Registry{})
	for _, cfg := range registries {
		host := authority(cfg.Host)
		if _, exists := client.endpoints[host]; exists {
			client.endpoints[host] = &endpoint{setupErr: reason("registry_duplicate_configuration")}
			continue
		}
		client.endpoints[host] = newEndpoint(cfg)
	}
	return client
}

func newHTTPClients(cfg config.Registry) (client, blobs *http.Client, err error) {
	roots, guard, err := transportPolicy(cfg)
	if err != nil {
		return nil, nil, err
	}
	transport := &http.Transport{
		DialContext: guard.dial, TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		DisableCompression: true, ResponseHeaderTimeout: fetchLimit, MaxResponseHeaderBytes: headerLimit,
	}
	return &http.Client{Transport: transport, CheckRedirect: rejectRedirect},
		&http.Client{Transport: transport, CheckRedirect: blobRedirect},
		nil
}

func defaultAPIHost(host string) string {
	if host == "docker.io" || host == "index.docker.io" {
		return "registry-1.docker.io"
	}
	return host
}

func newEndpoint(cfg config.Registry) *endpoint {
	apiHost := authority(cfg.APIHost)
	if apiHost == "" {
		apiHost = defaultAPIHost(authority(cfg.Host))
	}
	entry := &endpoint{
		host:              apiHost,
		tokenHosts:        map[string]bool{},
		allowAnyTokenHost: len(cfg.TokenHosts) == 0,
	}
	for _, host := range cfg.TokenHosts {
		entry.tokenHosts[authority(host)] = true
	}
	entry.auth, entry.setupErr = loadCredentials(cfg.DockerConfigFile)
	if entry.setupErr != nil {
		return entry
	}
	entry.client, entry.blobs, entry.setupErr = newHTTPClients(cfg)
	return entry
}

// Close releases idle registry connections.
func (c *Client) Close() {
	if c.publicClient != nil {
		c.publicClient.CloseIdleConnections()
	}
	for _, entry := range c.endpoints {
		if entry.client != nil {
			entry.client.CloseIdleConnections()
		}
	}
}

// Labels resolves the task image config, returning only the artifact contract labels.
func (c *Client) Labels(ctx context.Context, task domain.RunTask) (map[string]string, error) {
	named, err := reference.ParseNormalizedNamed(task.Image)
	if err != nil {
		return nil, reason("image_reference_invalid")
	}
	host := authority(reference.Domain(named))
	if host == "" {
		return nil, reason("image_reference_invalid")
	}
	entry := c.endpoints[host]
	if entry == nil {
		entry = &endpoint{
			host:              defaultAPIHost(host),
			client:            c.publicClient,
			blobs:             c.publicBlobs,
			allowAnyTokenHost: true,
			setupErr:          c.publicErr,
		}
	}
	if entry.setupErr != nil {
		return nil, entry.setupErr
	}
	saved := digest.Digest(task.ImageDigest)
	if saved == "" {
		return nil, reason("image_digest_missing")
	}
	if !validDigest(saved) {
		return nil, reason("image_digest_unsupported")
	}
	if pinned, ok := named.(reference.Canonical); ok && pinned.Digest() != saved {
		return nil, reason("image_digest_mismatch")
	}
	ctx, cancel := context.WithTimeout(ctx, fetchLimit)
	defer cancel()
	repo := reference.Path(named)
	if host == "docker.io" && !strings.Contains(repo, "/") {
		repo = "library/" + repo
	}
	session := session{endpoint: entry, repo: repo}
	configDigest, resolveErr := session.configDigest(ctx, saved, task.NodeOS, task.NodeArch)
	if resolveErr != nil {
		return nil, resolveErr
	}
	return c.configLabels(ctx, &session, configDigest)
}

func (c *Client) configLabels(ctx context.Context, session *session, id digest.Digest) (map[string]string, error) {
	c.mu.Lock()
	cached, ok := c.labels[id]
	c.mu.Unlock()
	if ok {
		return maps.Clone(cached), nil
	}
	body, err := session.fetch(ctx, "blobs", id, true)
	if err != nil {
		return nil, err
	}
	cfg, err := decodeDocument[v1.Image](body)
	if err != nil {
		return nil, err
	}
	labels := map[string]string{}
	for _, key := range []string{artifacts.MappingLabel, artifacts.MatchLabel} {
		if value, present := cfg.Config.Labels[key]; present {
			labels[key] = value
		}
	}
	c.mu.Lock()
	if len(c.labels) >= cacheLimit {
		for key := range c.labels {
			delete(c.labels, key)
			break
		}
	}
	c.labels[id] = labels
	c.mu.Unlock()
	return maps.Clone(labels), nil
}

func validDigest(id digest.Digest) bool {
	return id.Validate() == nil && id.Algorithm() == digest.SHA256
}

func authority(host string) string {
	address, err := url.Parse("https://" + host)
	if err != nil {
		return ""
	}
	name := strings.ToLower(strings.TrimSuffix(address.Hostname(), "."))
	if port := address.Port(); port != "" {
		return joinAuthority(name, port)
	}
	if strings.Contains(name, ":") {
		return "[" + name + "]"
	}
	return name
}

func rejectRedirect(_ *http.Request, _ []*http.Request) error {
	return reason("registry_redirect_forbidden")
}

func blobRedirect(req *http.Request, via []*http.Request) error {
	const maxRedirects = 3
	if len(via) > maxRedirects || req.URL.Scheme != "https" || req.URL.User != nil || req.URL.Host == "" {
		return reason("blob_redirect_forbidden")
	}
	// A previous blob hop may include a presigned URL in the default Referer.
	req.Header.Del("Referer")
	for _, previous := range via {
		if authority(req.URL.Host) != authority(previous.URL.Host) {
			req.Header.Del("Authorization")
			req.Header.Del("Cookie")
			req.Header.Del("Proxy-Authorization")
			break
		}
	}
	return nil
}

func readBody(response *http.Response) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(response.Body, documentLimit+1))
	if err != nil || len(body) > documentLimit {
		return nil, reason("registry_document_unreadable_or_oversized")
	}
	return body, nil
}

func requestError(err error) error {
	var failure reason
	if errors.As(err, &failure) {
		return failure
	}
	return reason("registry_request_failed")
}
