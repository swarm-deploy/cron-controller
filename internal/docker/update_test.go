package docker

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/docker/docker/api/types/swarm"
	"github.com/docker/docker/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type capturedRequest struct {
	method, path, version, auth string
	body                        []byte
	err                         error
}

func TestSDKUpdatePreservesWireSpecAndDoesNotRetry(t *testing.T) {
	for _, tc := range []struct {
		name, response string
		wantError      bool
		rejected       bool
	}{
		{"accepted", "200 OK\r\n\r\n{}", false, false},
		{"version conflict", "409 Conflict\r\n\r\n{\"message\":\"conflict\"}", true, true},
		{"out of sequence", "500 Internal Server Error\r\n\r\n{\"message\":\"rpc error: code = Unknown desc = update out of sequence\"}", true, true},
		{"invalid spec", "400 Bad Request\r\n\r\n{\"message\":\"invalid spec\"}", true, true},
		{"lost response", "", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dockerClient, captured, dials := testWireClient(t, []string{tc.response})
			spec := swarm.ServiceSpec{
				TaskTemplate: swarm.TaskSpec{ContainerSpec: &swarm.ContainerSpec{Image: "docker.io/library/busybox"}},
			}
			err := dockerClient.UpdateService(t.Context(), "service", swarm.Version{Index: 41}, spec)
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.rejected, IsUpdateRejected(err))
			wire := waitForRequest(t, captured)
			assert.Equal(t, int32(1), dials.Load())
			assert.Equal(t, http.MethodPost, wire.method)
			assert.Equal(t, "/v1.51/services/service/update", wire.path)
			assert.Equal(t, "41", wire.version)
			assert.Equal(t, "spec", wire.auth)
			var received swarm.ServiceSpec
			require.NoError(t, json.Unmarshal(wire.body, &received))
			assert.Equal(t, "docker.io/library/busybox", received.TaskTemplate.ContainerSpec.Image)
			assert.Equal(t, received, spec)
		})
	}
}

func TestListTasksAfterServiceDeletion(t *testing.T) {
	dockerClient, captured, dials := testWireClient(t, []string{
		"404 Not Found\r\n\r\n{\"message\":\"not found\"}",
		"200 OK\r\n\r\n[{\"ID\":\"task\",\"ServiceID\":\"service\"},{\"ID\":\"other\",\"ServiceID\":\"other\"}]",
	})
	tasks, err := dockerClient.ListTasks(t.Context(), "service")
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	assert.Equal(t, "task", tasks[0].ID)
	assert.Equal(t, int32(2), dials.Load())
	_ = waitForRequest(t, captured)
	_ = waitForRequest(t, captured)
}

func testWireClient(t *testing.T, responses []string) (*SDK, <-chan capturedRequest, *atomic.Int32) {
	t.Helper()
	captured := make(chan capturedRequest, len(responses))
	var dials atomic.Int32
	dial := func(_ context.Context, _, _ string) (net.Conn, error) {
		index := int(dials.Add(1)) - 1
		if index >= len(responses) {
			return nil, fmt.Errorf("unexpected dial %d", index)
		}
		sender, receiver := net.Pipe()
		go readWireRequest(receiver, captured, responses[index])
		return sender, nil
	}
	dockerClient, err := client.NewClientWithOpts(
		client.WithHost("tcp://127.0.0.1:2375"), client.WithVersion("1.51"),
		client.WithDialContext(dial), client.WithTimeout(time.Second), oneShotUpdates,
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dockerClient.Close()) })
	return &SDK{client: dockerClient}, captured, &dials
}

func readWireRequest(conn net.Conn, captured chan<- capturedRequest, response string) {
	defer func() { _ = conn.Close() }()
	req, err := http.ReadRequest(bufio.NewReader(conn))
	if err != nil {
		captured <- capturedRequest{err: err}
		return
	}
	body, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	capture := capturedRequest{
		method: req.Method, path: req.URL.Path, version: req.URL.Query().Get("version"),
		auth: req.URL.Query().Get("registryAuthFrom"), body: body, err: err,
	}
	captured <- capture
	if response != "" {
		status, content, _ := strings.Cut(response, "\r\n\r\n")
		_, _ = fmt.Fprintf(conn, "HTTP/1.1 %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s",
			status, len(content), content)
	}
}

func waitForRequest(t *testing.T, requests <-chan capturedRequest) capturedRequest {
	t.Helper()
	select {
	case req := <-requests:
		require.NoError(t, req.err)
		return req
	case <-time.After(time.Second):
		t.Fatal("Docker SDK did not send a request")
		return capturedRequest{}
	}
}
