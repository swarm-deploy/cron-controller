package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"
)

const healthTimeout = 5 * time.Second

func serveHealth(ctx context.Context, address string, handler http.Handler) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", address)
	if err != nil {
		return &phaseError{phase: "health_listen", cause: err}
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: healthTimeout}
	shutdownDone := make(chan error, 1)
	stop := context.AfterFunc(ctx, func() {
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), healthTimeout)
		defer cancel()
		shutdownDone <- server.Shutdown(shutdown)
	})
	if serveErr := server.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		stop()
		return &phaseError{phase: "health_serve", cause: serveErr}
	}
	if !stop() {
		return <-shutdownDone
	}
	return nil
}
