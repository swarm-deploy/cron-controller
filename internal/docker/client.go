// Package docker adapts the official Docker SDK to the controller's Swarm operations.
package docker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/swarm"
	"github.com/docker/docker/client"
)

//go:generate mockgen -source=client.go -destination=mockdocker/client.go -package=mockdocker

// Client is the Swarm API used by scheduling, execution, and collection.
type Client interface {
	// SwarmClusterID reads the cluster identity from a Swarm manager.
	SwarmClusterID(ctx context.Context) (string, error)
	// ListServices returns the full service inventory.
	ListServices(ctx context.Context) ([]swarm.Service, error)
	// InspectService reads a service by its exact ID.
	InspectService(ctx context.Context, id string) (swarm.Service, error)
	// UpdateService makes a single, version-conditional service update.
	UpdateService(ctx context.Context, id string, version swarm.Version, spec swarm.ServiceSpec) error
	// ListTasks returns the tasks associated with the exact service ID.
	ListTasks(ctx context.Context, serviceID string) ([]swarm.Task, error)
	// InspectNode reads the worker's Swarm status and platform.
	InspectNode(ctx context.Context, id string) (swarm.Node, error)
	// TaskTTY inspects the task for its container log framing mode.
	TaskTTY(ctx context.Context, id string) (bool, error)
	// TaskLogs opens the log stream for a task. The caller closes it.
	TaskLogs(ctx context.Context, id string, options container.LogsOptions) (io.ReadCloser, error)
	// Ping checks Docker API connectivity.
	Ping(ctx context.Context) error
}

// SDK adapts the official Docker client.
type SDK struct{ client *client.Client }

const requestTimeout = 30 * time.Second

// NewClient creates a Docker adapter, optionally overriding the host from the environment.
func NewClient(host string) (*SDK, error) {
	opts := []client.Opt{client.FromEnv, client.WithAPIVersionNegotiation(), client.WithTimeout(requestTimeout)}
	if host != "" {
		opts = append(opts, client.WithHost(host))
	}
	sdk, err := client.NewClientWithOpts(append(opts, oneShotUpdates)...)
	if err != nil {
		return nil, fmt.Errorf("configure Docker SDK: %w", err)
	}
	return &SDK{client: sdk}, nil
}

// Close releases idle Docker connections.
func (s *SDK) Close() error { return s.client.Close() }

// SwarmClusterID reads the local manager's Swarm identity.
func (s *SDK) SwarmClusterID(ctx context.Context) (string, error) {
	info, err := s.client.Info(ctx)
	if err != nil {
		return "", fmt.Errorf("inspect Docker info: %w", err)
	}
	if !info.Swarm.ControlAvailable || info.Swarm.Cluster == nil || info.Swarm.Cluster.ID == "" {
		return "", errors.New("endpoint is not a Docker Swarm manager")
	}
	return info.Swarm.Cluster.ID, nil
}

// ListServices returns the full Swarm service inventory.
func (s *SDK) ListServices(ctx context.Context) ([]swarm.Service, error) {
	services, err := s.client.ServiceList(ctx, swarm.ServiceListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list Docker services: %w", err)
	}
	return services, nil
}

// InspectService reads a Swarm service by exact ID.
func (s *SDK) InspectService(ctx context.Context, id string) (swarm.Service, error) {
	service, _, err := s.client.ServiceInspectWithRaw(ctx, id, swarm.ServiceInspectOptions{})
	if err != nil {
		return swarm.Service{}, fmt.Errorf("inspect Docker service: %w", err)
	}
	return service, nil
}

// ListTasks lists tasks filtered to the service ID at the Docker API.
func (s *SDK) ListTasks(ctx context.Context, serviceID string) ([]swarm.Task, error) {
	runtime := filters.NewArgs(
		filters.Arg("runtime", ""), filters.Arg("runtime", string(swarm.RuntimeContainer)),
		filters.Arg("runtime", string(swarm.RuntimePlugin)), filters.Arg("runtime", string(swarm.RuntimeNetworkAttachment)),
	)
	runtime.Add("service", serviceID)
	tasks, err := s.client.TaskList(ctx, swarm.TaskListOptions{Filters: runtime})
	if errdefs.IsNotFound(err) {
		// Docker resolves service filters against the service inventory. After deletion,
		// ask for the task inventory and match the surviving tasks by exact ID locally.
		runtime.Del("service", serviceID)
		tasks, err = s.client.TaskList(ctx, swarm.TaskListOptions{Filters: runtime})
	}
	if err != nil {
		return nil, fmt.Errorf("list Docker tasks: %w", err)
	}
	return slices.DeleteFunc(tasks, func(task swarm.Task) bool { return task.ServiceID != serviceID }), nil
}

// InspectNode reads a Swarm worker.
func (s *SDK) InspectNode(ctx context.Context, id string) (swarm.Node, error) {
	node, _, err := s.client.NodeInspectWithRaw(ctx, id)
	if err != nil {
		return swarm.Node{}, fmt.Errorf("inspect Docker node: %w", err)
	}
	return node, nil
}

// TaskTTY inspects the task for its container log framing mode.
func (s *SDK) TaskTTY(ctx context.Context, id string) (bool, error) {
	task, _, err := s.client.TaskInspectWithRaw(ctx, id)
	if err != nil {
		return false, fmt.Errorf("inspect Docker task: %w", err)
	}
	if task.ID != id || task.Spec.ContainerSpec == nil {
		return false, errors.New("task container framing unavailable")
	}
	return task.Spec.ContainerSpec.TTY, nil
}

// TaskLogs opens the Docker task log stream.
func (s *SDK) TaskLogs(ctx context.Context, id string, options container.LogsOptions) (io.ReadCloser, error) {
	reader, err := s.client.TaskLogs(ctx, id, options)
	if err != nil {
		return nil, fmt.Errorf("open Docker task logs: %w", err)
	}
	return reader, nil
}

// Ping checks Docker API connectivity.
func (s *SDK) Ping(ctx context.Context) error {
	if _, err := s.client.Ping(ctx); err != nil {
		return fmt.Errorf("ping Docker API: %w", err)
	}
	return nil
}
