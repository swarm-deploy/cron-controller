package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/swarm"
	"github.com/docker/docker/client"
)

// ErrUpdateRejected indicates Docker definitively rejected the update.
var ErrUpdateRejected = errors.New("service update rejected by Docker")

type updateBodyKey struct{}

// UpdateService makes one version-conditional update with existing registry credentials.
func (s *SDK) UpdateService(ctx context.Context, id string, version swarm.Version, spec swarm.ServiceSpec) error {
	body, err := json.Marshal(spec)
	if err != nil {
		return errors.Join(ErrUpdateRejected, fmt.Errorf("encode Docker service update: %w", err))
	}
	// The SDK can normalize the image in-place. Preserve both the caller's spec and the wire image.
	if spec.TaskTemplate.ContainerSpec != nil {
		containerSpec := *spec.TaskTemplate.ContainerSpec
		spec.TaskTemplate.ContainerSpec = &containerSpec
	}
	if spec.TaskTemplate.PluginSpec != nil {
		pluginSpec := *spec.TaskTemplate.PluginSpec
		spec.TaskTemplate.PluginSpec = &pluginSpec
	}
	ctx = context.WithValue(ctx, updateBodyKey{}, body)
	_, err = s.client.ServiceUpdate(ctx, id, version, spec, swarm.ServiceUpdateOptions{
		RegistryAuthFrom: swarm.RegistryAuthFromSpec,
	})
	if err == nil {
		return nil
	}
	if IsUpdateRejected(err) {
		return errors.Join(ErrUpdateRejected, fmt.Errorf("submit Docker service update: %w", err))
	}
	return fmt.Errorf("submit Docker service update: %w", err)
}

// IsUpdateRejected distinguishes explicit Docker rejection from an ambiguous transport failure.
func IsUpdateRejected(err error) bool {
	return err != nil && (errors.Is(err, ErrUpdateRejected) ||
		errdefs.IsConflict(err) || errdefs.IsInvalidArgument(err) || errdefs.IsNotFound(err) ||
		errdefs.IsUnauthorized(err) || errdefs.IsPermissionDenied(err) ||
		(errdefs.IsInternal(err) && strings.HasSuffix(err.Error(), "update out of sequence")))
}

func oneShotUpdates(sdk *client.Client) error {
	httpClient := sdk.HTTPClient()
	base, ok := httpClient.Transport.(*http.Transport)
	if !ok {
		return errors.New("expected Docker HTTP transport")
	}
	transport := base.Clone()
	transport.DisableKeepAlives = true
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)
	// A wrapped transport hides TLS from the SDK's default scheme inference.
	if transport.TLSClientConfig != nil {
		if err := client.WithScheme("https")(sdk); err != nil {
			return err
		}
	}
	httpClient.Transport = updateTransport{base: transport}
	return client.WithHTTPClient(httpClient)(sdk)
}

type updateTransport struct{ base *http.Transport }

func (t updateTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	body, ok := req.Context().Value(updateBodyKey{}).([]byte)
	if ok && req.Method == http.MethodPost {
		if req.Body != nil {
			if err := req.Body.Close(); err != nil {
				return nil, fmt.Errorf("replace SDK request body: %w", err)
			}
		}
		req = req.Clone(req.Context())
		req.Body = io.NopCloser(bytes.NewReader(body))
		req.ContentLength = int64(len(body))
		req.GetBody = nil
	}
	response, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("send Docker HTTP request: %w", err)
	}
	if ok && req.Method == http.MethodPost &&
		response.StatusCode >= http.StatusMultipleChoices && response.StatusCode < http.StatusBadRequest {
		return nil, errors.Join(client.ErrRedirect, response.Body.Close())
	}
	return response, nil
}
