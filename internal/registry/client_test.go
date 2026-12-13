package registry

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/test/bufconn"

	"github.com/swarm-deploy/cron-controller/internal/artifacts"
	"github.com/swarm-deploy/cron-controller/internal/config"
	"github.com/swarm-deploy/cron-controller/internal/domain"
	"github.com/swarm-deploy/cron-controller/internal/testutil"
)

const configJSON = `{"config":{"Labels":{"org.swarm-deploy.cron.artifacts.mapping":"{db: name}","arbitrary":"never return"}}}`

func TestGuardUsesTheVettedAddress(t *testing.T) {
	public := netip.MustParseAddr("93.184.215.14")
	loopback := netip.MustParseAddr("127.0.0.1")
	var calls int
	guard := guardedDialer{
		resolve: func(_ context.Context, family, name string) ([]netip.Addr, error) {
			assert.Equal(t, "ip", family)
			assert.Equal(t, "registry.test", name)
			calls++
			if calls == 1 {
				return []netip.Addr{loopback, public}, nil
			}
			return []netip.Addr{loopback}, nil
		},
		connect: func(_ context.Context, network, address string) (net.Conn, error) {
			assert.Equal(t, "tcp", network)
			assert.Equal(t, "93.184.215.14:443", address)
			a, b := net.Pipe()
			t.Cleanup(func() { _ = b.Close() })
			return a, nil
		},
	}
	conn, err := guard.dial(t.Context(), "tcp", "registry.test:443")
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	_, err = guard.dial(t.Context(), "tcp", "registry.test:443")
	require.ErrorIs(t, err, reason("registry_address_blocked"))
}

func TestRegistryAddressPolicy(t *testing.T) {
	for _, ip := range []string{
		"127.0.0.1", "::1", "169.254.169.254", "fd00:ec2::254", "10.0.0.1", "172.16.0.1", "192.168.10.1",
		"224.0.0.1", "ff02::1", "0.0.0.0", "::", "100.64.0.23", "192.0.2.1", "240.0.0.1",
		"2001:db8::1", "64:ff9b::a00:1", "::ffff:127.0.0.1",
	} {
		t.Run(ip, func(t *testing.T) {
			addr := netip.MustParseAddr(ip).Unmap()
			assert.False(t, (guardedDialer{}).permits(addr))
			allowed := guardedDialer{allowed: []netip.Prefix{netip.PrefixFrom(addr, addr.BitLen())}}
			assert.True(t, allowed.permits(addr))
		})
	}
	assert.True(t, (guardedDialer{}).permits(netip.MustParseAddr("2606:4700:4700::1111")))
	assert.True(t, (guardedDialer{}).permits(netip.MustParseAddr("1.1.1.1")))
}

func TestRegistryLookupUsesDefaultPublicAPIHostsAndRequiresDigest(t *testing.T) {
	client := New(nil)
	t.Cleanup(client.Close)
	for _, image := range []string{"postgres-backup:1.0", "library/alpine", "user/repo", "ghcr.io/org/app:1", "registry.test:5000/repo"} {
		_, err := client.Labels(t.Context(), domain.RunTask{Image: image})
		assert.ErrorIs(t, err, reason("image_digest_missing"))
	}
	assert.Equal(t, "registry-1.docker.io", defaultAPIHost("docker.io"))
	assert.Equal(t, "registry-1.docker.io", defaultAPIHost("index.docker.io"))
	assert.Equal(t, "ghcr.io", defaultAPIHost("ghcr.io"))

	configured := New([]config.Registry{{Host: "DOCKER.IO"}})
	t.Cleanup(configured.Close)
	assert.Equal(t, "registry-1.docker.io", configured.endpoints["docker.io"].host)
	assert.True(t, configured.endpoints["docker.io"].allowAnyTokenHost)
}

func TestUnconfiguredPublicRegistrySupportsAnonymousBearerAndBlocksPrivateIPs(t *testing.T) {
	imageConfig := digest.FromString(configJSON)
	manifest := manifestBytes(t, imageConfig)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Host {
		case "token.test":
			assert.Equal(t, "repository:org/app:pull", r.URL.Query().Get("scope"))
			_, _ = io.WriteString(w, `{"access_token":"anon-token"}`)
		case "ghcr.io":
			switch {
			case strings.Contains(r.URL.Path, "/blobs/") && r.Header.Get("Authorization") == "Bearer anon-token":
				_, _ = io.WriteString(w, configJSON)
			case r.Header.Get("Authorization") == "Bearer anon-token":
				_, _ = w.Write(manifest)
			default:
				w.Header().Set("WWW-Authenticate", `Bearer realm="https://token.test/token",service="ghcr.io"`)
				w.WriteHeader(http.StatusUnauthorized)
			}
		default:
			t.Errorf("unexpected request to %s", r.Host)
		}
	})
	ca := testutil.NewCA(t)
	cert, _, _ := ca.Issue(t, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, "ghcr.io", "token.test")
	listener := bufconn.Listen(1 << 20)
	server := &http.Server{Handler: handler, ErrorLog: nil}
	done := make(chan error, 1)
	go func() {
		done <- server.Serve(tls.NewListener(listener, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}))
	}()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
		err := <-done
		assert.True(t, errors.Is(err, http.ErrServerClosed) || errors.Is(err, net.ErrClosed), "%v", err)
	})

	client := New(nil)
	t.Cleanup(client.Close)
	guard := guardedDialer{
		resolve: func(_ context.Context, _, host string) ([]netip.Addr, error) {
			if host == "private.internal" {
				return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
			}
			return []netip.Addr{netip.MustParseAddr("93.184.215.14")}, nil
		},
		connect: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		},
	}
	transport := &http.Transport{
		DialContext: guard.dial, TLSClientConfig: &tls.Config{RootCAs: ca.Pool, MinVersion: tls.VersionTLS12},
	}
	client.publicClient = &http.Client{Transport: transport, CheckRedirect: rejectRedirect}
	client.publicBlobs = &http.Client{Transport: transport, CheckRedirect: blobRedirect}

	labels, err := client.Labels(t.Context(), domain.RunTask{
		Image: "ghcr.io/org/app:1", ImageDigest: digest.FromBytes(manifest).String(),
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{artifacts.MappingLabel: "{db: name}"}, labels)

	_, err = client.Labels(t.Context(), domain.RunTask{
		Image: "private.internal/org/app:1", ImageDigest: digest.FromBytes(manifest).String(),
	})
	require.ErrorIs(t, err, reason("registry_address_blocked"))
}

func TestRegistryCredentialsFailClosed(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		directory  bool
		want       reason
	}{
		{name: "missing", want: "image_digest_missing"},
		{name: "unreadable directory", directory: true, want: "registry_credentials_unreadable"},
		{name: "malformed JSON", data: "{", want: "registry_credentials_malformed"},
		{name: "malformed base64", data: `{"auths":{"registry.test":{"auth":"!"}}}`, want: "registry_credentials_malformed"},
		{name: "null document", data: "null", want: "registry_credentials_malformed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "docker.json")
			if tc.directory {
				require.NoError(t, os.Mkdir(path, 0o700))
			} else if tc.data != "" {
				require.NoError(t, os.WriteFile(path, []byte(tc.data), 0o600))
			}
			client := New([]config.Registry{{Host: "registry.test", APIHost: "registry.test", DockerConfigFile: path}})
			_, err := client.Labels(t.Context(), domain.RunTask{Image: "registry.test/repo"})
			assert.ErrorIs(t, err, tc.want)
		})
	}
}

func TestRegistryTLSBearerAndBlobRedirect(t *testing.T) {
	for _, tc := range []struct {
		name, realm, redirect                                         string
		untrusted, blockCDN, manifestRedirect, tokenRedirect, badBlob bool
		want                                                          error
	}{
		{name: "verified config and cache", realm: "token.test", redirect: "https://cdn.test/blob"},
		{name: "untrusted CA", untrusted: true, want: reason("registry_request_failed")},
		{name: "forbidden token host", realm: "unexpected.test", want: reason("registry_token_host_forbidden")},
		{name: "forbidden token port", realm: "token.test:444", want: reason("registry_token_host_forbidden")},
		{name: "forbidden HTTP blob redirect", realm: "token.test", redirect: "http://cdn.test/blob", want: reason("blob_redirect_forbidden")},
		{name: "private blob redirect", realm: "token.test", redirect: "https://cdn.test/blob", blockCDN: true, want: reason("registry_address_blocked")},
		{name: "manifest redirect", manifestRedirect: true, want: reason("registry_redirect_forbidden")},
		{name: "token redirect", realm: "token.test", tokenRedirect: true, want: reason("registry_redirect_forbidden")},
		{name: "digest mismatch", realm: "token.test", redirect: "https://cdn.test/blob", badBlob: true, want: reason("registry_digest_mismatch")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			imageConfig := digest.FromString(configJSON)
			manifest := manifestBytes(t, imageConfig)
			var blobs atomic.Int64
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Host {
				case "token.test":
					assert.Equal(t, "repository:library/postgres-backup:pull", r.URL.Query().Get("scope"))
					assert.Equal(t, "test-registry", r.URL.Query().Get("service"))
					assert.Empty(t, r.URL.Query().Get("injected"))
					assert.Empty(t, r.Header.Get("Authorization"))
					if tc.tokenRedirect {
						http.Redirect(w, r, "https://registry.test/token", http.StatusTemporaryRedirect)
						return
					}
					_, _ = io.WriteString(w, `{"access_token":"scoped-token"}`)
				case "registry.test":
					switch {
					case tc.manifestRedirect:
						http.Redirect(w, r, "https://cdn.test/manifest", http.StatusTemporaryRedirect)
					case strings.Contains(r.URL.Path, "/blobs/"):
						assert.Equal(t, "Bearer scoped-token", r.Header.Get("Authorization"))
						assert.Equal(t, "/v2/library/postgres-backup/blobs/"+string(imageConfig), r.URL.Path)
						blobs.Add(1)
						http.Redirect(w, r, tc.redirect, http.StatusTemporaryRedirect)
					case r.Header.Get("Authorization") == "Bearer scoped-token":
						assert.Equal(t, "/v2/library/postgres-backup/manifests/"+digest.FromBytes(manifest).String(), r.URL.Path)
						_, _ = w.Write(manifest)
					default:
						user, pass, ok := r.BasicAuth()
						assert.True(t, ok)
						assert.Equal(t, "build", user)
						assert.Equal(t, "password", pass)
						w.Header().Set("WWW-Authenticate", `Bearer realm="https://`+tc.realm+
							`/token?scope=repository:other:push&injected=1",service="test-registry",scope="repository:other:push"`)
						w.WriteHeader(http.StatusUnauthorized)
					}
				case "cdn.test":
					assert.Empty(t, r.Header.Get("Authorization"))
					assert.Empty(t, r.Header.Get("Cookie"))
					assert.Equal(t, "/blob", r.URL.Path)
					if tc.badBlob {
						_, _ = io.WriteString(w, "{}")
						return
					}
					_, _ = io.WriteString(w, configJSON)
				default:
					t.Errorf("unexpected request to %s", r.Host)
				}
			})
			client := tlsRegistry(t, handler, tc.untrusted, tc.blockCDN)
			task := domain.RunTask{Image: "postgres-backup:1.0", ImageDigest: digest.FromBytes(manifest).String()}
			labels, err := client.Labels(t.Context(), task)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, map[string]string{artifacts.MappingLabel: "{db: name}"}, labels)
			labels[artifacts.MappingLabel] = "changed"
			labels, err = client.Labels(t.Context(), task)
			require.NoError(t, err)
			assert.Equal(t, "{db: name}", labels[artifacts.MappingLabel])
			assert.Equal(t, int64(1), blobs.Load())
		})
	}
}

func TestIndexRequiresUnambiguousSavedPlatform(t *testing.T) {
	child := digest.FromString("manifest")
	for _, tc := range []struct {
		name, os, arch string
		descriptors    []v1.Descriptor
		wantErr        error
	}{
		{"missing platform", "", "", nil, reason("node_platform_missing")},
		{"ambiguous ARM", "linux", "arm", []v1.Descriptor{
			descriptor(child, "linux", "arm", "v6"), descriptor(child, "linux", "arm", "v7"),
		}, reason("node_platform_ambiguous")},
		{"ignore unknown", "linux", "arm", []v1.Descriptor{
			descriptor(child, "unknown", "unknown", ""), descriptor(child, "linux", "arm", "v7"),
		}, nil},
		{"no matching node", "linux", "amd64", []v1.Descriptor{
			descriptor(child, "linux", "arm", "v7"),
		}, reason("node_platform_not_found")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := selectPlatform(&tc.descriptors, tc.os, tc.arch)
			if tc.wantErr != nil {
				assert.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, child, result)
			}
		})
	}
	attestation := descriptor(child, "linux", "arm", "v7")
	attestation.Annotations = map[string]string{"vnd.docker.reference.type": "attestation-manifest"}
	index := []v1.Descriptor{attestation, descriptor(child, "linux", "arm", "v7")}
	got, err := selectPlatform(&index, "linux", "arm")
	require.NoError(t, err)
	assert.Equal(t, child, got)
}

func descriptor(id digest.Digest, os, arch, variant string) v1.Descriptor {
	return v1.Descriptor{Digest: id, Platform: &v1.Platform{OS: os, Architecture: arch, Variant: variant}}
}

func manifestBytes(t *testing.T, id digest.Digest) []byte {
	t.Helper()
	result, err := json.Marshal(manifest{SchemaVersion: 2, MediaType: v1.MediaTypeImageManifest, Config: v1.Descriptor{Digest: id}})
	require.NoError(t, err)
	return result
}

// Use real TLS and HTTP over an in-memory listener so the suite never needs network access.
func tlsRegistry(t *testing.T, handler http.Handler, untrusted, blockCDN bool) *Client {
	t.Helper()
	ca := testutil.NewCA(t)
	cert, _, _ := ca.Issue(t, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, "registry.test", "cdn.test", "token.test")
	listener := bufconn.Listen(1 << 20)
	server := &http.Server{Handler: handler, ErrorLog: nil}
	done := make(chan error, 1)
	go func() {
		done <- server.Serve(tls.NewListener(listener, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}))
	}()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
		err := <-done
		assert.True(t, errors.Is(err, http.ErrServerClosed) || errors.Is(err, net.ErrClosed), "%v", err)
	})
	path := filepath.Join(t.TempDir(), "docker.json")
	auth := base64.StdEncoding.EncodeToString([]byte("build:password"))
	require.NoError(t, os.WriteFile(path, []byte(`{"auths":{"registry.test":{"auth":"`+auth+`"},"cdn.test":{"auth":"`+auth+`"}}}`), 0o600))
	cfg := config.Registry{Host: "docker.io", APIHost: "registry.test", TokenHosts: []string{"token.test"},
		DockerConfigFile: path, CAFile: ca.File}
	if untrusted {
		cfg.CAFile = ""
	}
	client := New([]config.Registry{cfg})
	t.Cleanup(client.Close)
	entry := client.endpoints["docker.io"]
	require.NoError(t, entry.setupErr)
	transport := entry.client.Transport.(*http.Transport)
	guard := guardedDialer{
		resolve: func(_ context.Context, _, host string) ([]netip.Addr, error) {
			if blockCDN && host == "cdn.test" {
				return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
			}
			return []netip.Addr{netip.MustParseAddr("93.184.215.14")}, nil
		},
		connect: func(ctx context.Context, _, target string) (net.Conn, error) {
			assert.Equal(t, "93.184.215.14:443", target)
			return listener.DialContext(ctx)
		},
	}
	transport.DialContext = guard.dial
	return client
}

func TestIndexFetchVerifiesEveryDigestAndStopsAfterOneLevel(t *testing.T) {
	cfgDigest := digest.FromString(configJSON)
	child := manifestBytes(t, cfgDigest)
	leaf := digest.FromBytes(child)
	root := indexBytes(t, descriptor(leaf, "linux", "arm64", "v8"))
	nested := indexBytes(t, descriptor(digest.FromBytes(root), "linux", "arm64", "v8"))
	ambiguous := indexBytes(t, descriptor(leaf, "linux", "arm", "v6"), descriptor(leaf, "linux", "arm", "v7"))
	docs := map[digest.Digest][]byte{
		digest.FromBytes(root): root, digest.FromBytes(nested): nested,
		digest.FromBytes(ambiguous): ambiguous, leaf: child, cfgDigest: []byte(configJSON),
		digest.FromString("missing digest"): child,
	}
	var childRequests atomic.Int64
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := digest.Digest(filepath.Base(r.URL.Path))
		if id == leaf {
			childRequests.Add(1)
		}
		if data, ok := docs[id]; ok {
			_, _ = w.Write(data)
			return
		}
		t.Errorf("unexpected registry request: %s", r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	})
	client := tlsRegistry(t, handler, false, false)
	for _, tc := range []struct {
		name, arch string
		id         digest.Digest
		want       error
	}{
		{"normalizes platform", "aarch64", digest.FromBytes(root), nil},
		{"nested index", "arm64", digest.FromBytes(nested), reason("image_manifest_invalid")},
		{"ambiguous variant", "arm", digest.FromBytes(ambiguous), reason("node_platform_ambiguous")},
		{"missing saved OS architecture", "", digest.FromBytes(root), reason("node_platform_missing")},
		{"manifest digest mismatch", "arm64", digest.FromString("missing digest"), reason("registry_digest_mismatch")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			labels, err := client.Labels(t.Context(), domain.RunTask{
				Image: "postgres-backup:1.0", ImageDigest: tc.id.String(), NodeOS: "linux", NodeArch: tc.arch,
			})
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			} else {
				require.NoError(t, err)
				assert.Contains(t, labels, artifacts.MappingLabel)
			}
		})
	}
	assert.Equal(t, int64(1), childRequests.Load())
}

func indexBytes(t *testing.T, descriptors ...v1.Descriptor) []byte {
	t.Helper()
	data, err := json.Marshal(manifest{SchemaVersion: 2, MediaType: v1.MediaTypeImageIndex, Manifests: &descriptors})
	require.NoError(t, err)
	return data
}

func TestBlobRedirectBudgetDoesNotPropagatePresignedReferer(t *testing.T) {
	imageConfig := digest.FromString(configJSON)
	imageManifest := manifestBytes(t, imageConfig)
	var calls atomic.Int64
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/manifests/"):
			_, _ = w.Write(imageManifest)
		case strings.Contains(r.URL.Path, "/blobs/"):
			assert.NotEmpty(t, r.Header.Get("Authorization"))
			http.Redirect(w, r, "https://cdn.test/one?Signature=hidden", http.StatusTemporaryRedirect)
		default:
			assert.Equal(t, "cdn.test", r.Host)
			assert.Empty(t, r.Header.Get("Authorization"))
			assert.Empty(t, r.Header.Get("Referer"))
			calls.Add(1)
			http.Redirect(w, r, "https://cdn.test/next", http.StatusTemporaryRedirect)
		}
	})
	client := tlsRegistry(t, handler, false, false)
	_, err := client.Labels(t.Context(), domain.RunTask{
		Image: "postgres-backup", ImageDigest: digest.FromBytes(imageManifest).String(),
	})
	require.ErrorIs(t, err, reason("blob_redirect_forbidden"))
	assert.Equal(t, int64(3), calls.Load())
}

func TestRegistryDocumentBudget(t *testing.T) {
	for _, size := range []int{documentLimit, documentLimit + 1} {
		input := &http.Response{Body: io.NopCloser(strings.NewReader(strings.Repeat("x", size)))}
		data, err := readBody(input)
		require.NoError(t, input.Body.Close())
		if size == documentLimit {
			require.NoError(t, err)
			assert.Len(t, data, size)
		} else {
			assert.ErrorIs(t, err, reason("registry_document_unreadable_or_oversized"))
			assert.Nil(t, data)
		}
	}
}
