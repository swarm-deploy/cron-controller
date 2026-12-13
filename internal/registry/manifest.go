package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	dockerManifest = "application/vnd.docker.distribution.manifest.v2+json"
	dockerIndex    = "application/vnd.docker.distribution.manifest.list.v2+json"
)

type session struct {
	endpoint *endpoint
	repo     string
	token    string
}

type manifest struct {
	// SchemaVersion identifies the OCI or Docker manifest schema.
	SchemaVersion int `json:"schemaVersion"`
	// MediaType distinguishes image manifests and indexes.
	MediaType string `json:"mediaType"`
	// Manifests contains the platform descriptors for an index.
	Manifests *[]v1.Descriptor `json:"manifests"`
	// Config identifies the immutable image config for a manifest.
	Config v1.Descriptor `json:"config"`
}

func (s *session) configDigest(ctx context.Context, id digest.Digest, os, arch string) (digest.Digest, error) {
	root, err := s.manifest(ctx, id)
	if err != nil {
		return "", err
	}
	if root.isIndex() {
		child, selectErr := selectPlatform(root.Manifests, os, arch)
		if selectErr != nil {
			return "", selectErr
		}
		root, err = s.manifest(ctx, child)
		if err != nil {
			return "", err
		}
	}
	if root.isIndex() || !validDigest(root.Config.Digest) ||
		(root.MediaType != "" && root.MediaType != v1.MediaTypeImageManifest && root.MediaType != dockerManifest) {
		return "", reason("image_manifest_invalid")
	}
	return root.Config.Digest, nil
}

func (m manifest) isIndex() bool {
	return m.Manifests != nil || m.MediaType == v1.MediaTypeImageIndex || m.MediaType == dockerIndex
}

func selectPlatform(descriptors *[]v1.Descriptor, os, arch string) (digest.Digest, error) {
	os, arch = strings.ToLower(os), platformArch(arch)
	if os == "" || arch == "" || os == "unknown" || arch == "unknown" {
		return "", reason("node_platform_missing")
	}
	if descriptors == nil {
		return "", reason("image_index_invalid")
	}
	var selected *v1.Descriptor
	for i := range *descriptors {
		item := &(*descriptors)[i]
		if item.Platform == nil || strings.ToLower(item.Platform.OS) != os ||
			platformArch(item.Platform.Architecture) != arch ||
			item.Annotations["vnd.docker.reference.type"] == "attestation-manifest" {
			continue
		}
		if selected != nil {
			return "", reason("node_platform_ambiguous")
		}
		selected = item
	}
	if selected == nil {
		return "", reason("node_platform_not_found")
	}
	if !validDigest(selected.Digest) {
		return "", reason("image_manifest_digest_missing_or_unsupported")
	}
	return selected.Digest, nil
}

func platformArch(arch string) string {
	switch normalized := strings.ToLower(arch); normalized {
	case "x86_64":
		return "amd64"
	case "aarch64":
		return "arm64"
	case "armv6l", "armv7l":
		return "arm"
	case "i386", "i686":
		return "386"
	default:
		return normalized
	}
}

func (s *session) manifest(ctx context.Context, id digest.Digest) (manifest, error) {
	body, err := s.fetch(ctx, "manifests", id, false)
	if err != nil {
		return manifest{}, err
	}
	value, err := decodeDocument[manifest](body)
	const supportedSchema = 2
	if err != nil || value.SchemaVersion != supportedSchema {
		return manifest{}, reason("image_manifest_invalid")
	}
	return value, nil
}

func (s *session) fetch(ctx context.Context, path string, id digest.Digest, blob bool) ([]byte, error) {
	response, err := s.get(ctx, path, id, blob)
	if err != nil {
		return nil, err
	}
	if response.StatusCode == http.StatusUnauthorized &&
		authority(response.Request.URL.Host) == s.endpoint.host {
		challenge := response.Header.Get("WWW-Authenticate")
		_ = response.Body.Close()
		s.token, err = s.bearer(ctx, challenge)
		if err != nil {
			return nil, err
		}
		response, err = s.get(ctx, path, id, blob)
		if err != nil {
			return nil, err
		}
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, reason("registry_document_unavailable")
	}
	body, err := readBody(response)
	if err != nil {
		return nil, err
	}
	if digest.FromBytes(body) != id {
		return nil, reason("registry_digest_mismatch")
	}
	return body, nil
}

func (s *session) get(ctx context.Context, path string, id digest.Digest, blob bool) (*http.Response, error) {
	target := url.URL{Scheme: "https", Host: s.endpoint.host, Path: "/v2/" + s.repo + "/" + path + "/" + string(id)}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), http.NoBody)
	if err != nil {
		return nil, reason("registry_request_invalid")
	}
	client := s.endpoint.client
	if blob {
		client = s.endpoint.blobs
	} else {
		req.Header.Set("Accept", strings.Join([]string{
			v1.MediaTypeImageManifest, v1.MediaTypeImageIndex, dockerManifest, dockerIndex,
		}, ", "))
	}
	if s.token != "" {
		req.Header.Set("Authorization", "Bearer "+s.token)
	} else {
		s.endpoint.basic(req)
	}
	response, err := client.Do(req)
	if err != nil {
		return nil, requestError(err)
	}
	return response, nil
}

func decodeDocument[T any](body []byte) (T, error) {
	var result *T
	var extra any
	decoder := json.NewDecoder(bytes.NewReader(body))
	if decoder.Decode(&result) != nil || result == nil || !errors.Is(decoder.Decode(&extra), io.EOF) {
		var zero T
		return zero, reason("registry_document_invalid")
	}
	return *result, nil
}
