// Command cloudbench serves a local in-memory SQS and S3 emulator.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"cloudbench/internal/server"
)

const (
	defaultAddr     = "127.0.0.1:4566"
	shutdownTimeout = 10 * time.Second
	headerTimeout   = 10 * time.Second
)

func main() {
	addr := flag.String("addr", defaultAddr, "listen address (host:port; port 0 picks a free port)")
	flag.Parse()
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("cloudbench: %v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Restore default handling after the first signal so a second one kills a stuck drain.
	go func() { <-ctx.Done(); stop() }()
	if err := run(ctx, ln); err != nil {
		log.Fatalf("cloudbench: %v", err)
	}
}

// run serves on ln until ctx is cancelled, then shuts down gracefully.
func run(ctx context.Context, ln net.Listener) error {
	srv := &http.Server{
		Handler:           server.New(),
		ReadHeaderTimeout: headerTimeout,
		// In-flight requests (long polls) see the shutdown and return promptly.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	fmt.Fprintf(os.Stderr, "cloudbench listening on http://%s\n", ln.Addr())

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		_ = srv.Close() // drain timed out: drop remaining connections
		return err
	}
	return nil
}
