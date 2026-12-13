// Package grpcserver exposes the controller's gRPC API.
package grpcserver

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/swarm-deploy/cron-controller/internal/collector"
	"github.com/swarm-deploy/cron-controller/internal/config"
	"github.com/swarm-deploy/cron-controller/internal/engine"
	"github.com/swarm-deploy/cron-controller/internal/storage"
	pb "github.com/swarm-deploy/cron-controller/pkg/grpc-api/croncontroller/v1"
)

// Server maps the wire API to controller operations and read models.
type Server struct {
	// UnimplementedCronControllerServiceServer provides forward-compatible RPC embedding.
	pb.UnimplementedCronControllerServiceServer
	store     *storage.Store
	engine    *engine.Engine
	collector *collector.Collector
}

// New assembles the gRPC service implementation.
func New(store *storage.Store, controller *engine.Engine, logs *collector.Collector) *Server {
	return &Server{store: store, engine: controller, collector: logs}
}

// Listener constructs a gRPC server, requiring verified client identity when TLS is enabled.
func (s *Server) Listener(cfg config.TLS) (*grpc.Server, error) {
	if !cfg.Enabled() {
		server := grpc.NewServer(grpc.WaitForHandlers(true))
		pb.RegisterCronControllerServiceServer(server, s)
		return server, nil
	}
	pair, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, err
	}
	content, err := os.ReadFile(cfg.ClientCAFile) // #nosec G304 -- The operator selects the client trust bundle.
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(content) || cfg.ClientDNSName == "" {
		return nil, errors.New("invalid gRPC client CA or DNS identity")
	}
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool,
		VerifyConnection: verifyClient(cfg.ClientDNSName),
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)), grpc.WaitForHandlers(true))
	pb.RegisterCronControllerServiceServer(server, s)
	return server, nil
}

func verifyClient(name string) func(tls.ConnectionState) error {
	return func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || len(state.PeerCertificates) == 0 {
			return errors.New("verified client certificate required")
		}
		cert := state.PeerCertificates[0]
		if !slices.Contains(cert.ExtKeyUsage, x509.ExtKeyUsageClientAuth) || !slices.Contains(cert.DNSNames, name) {
			return errors.New("client certificate does not carry the required identity and usage")
		}
		return nil
	}
}

// Serve starts the configured API and stops it when the controller context ends.
func (s *Server) Serve(ctx context.Context, cfg config.GRPC) error {
	if strings.TrimSpace(cfg.Listen) == "" {
		return nil
	}
	server, err := s.Listener(cfg.TLS)
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return err
	}
	defer func() { _ = listener.Close() }()
	stop := context.AfterFunc(ctx, server.Stop)
	defer stop()
	err = server.Serve(listener)
	if errors.Is(err, grpc.ErrServerStopped) && ctx.Err() != nil {
		return nil
	}
	return err
}
