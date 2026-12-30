//go:build envtest

// This entry point exists only to isolate the process's resource usage
// from the parent test process, kube-apiserver and etcd.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/go-logr/logr"
	"github.com/jmprusi/controller-runtime-blood/test/integration"
	"k8s.io/client-go/rest"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
)

// Make a negotiated downgrade fail the trial. A comparison that silently
// used different protocols would change the amount of work done per request.
type requireHTTP2 struct{ http.RoundTripper }

func (t requireHTTP2) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(req)
	if err == nil && (resp.ProtoMajor != 2 || resp.TLS == nil || resp.TLS.NegotiatedProtocol != "h2") {
		resp.Body.Close()
		return nil, fmt.Errorf("expected HTTP/2 from the benchmark API")
	}
	return resp, err
}

func run() error {
	if len(os.Args) != 4 || os.Args[2] == "" || os.Args[3] == "" {
		return fmt.Errorf("expected fixture endpoint, namespace and service account directory")
	}
	host, err := url.Parse(os.Args[1])
	if err != nil || host.Scheme != "https" || !net.ParseIP(host.Hostname()).IsLoopback() || host.Port() == "" || host.User != nil {
		return fmt.Errorf("expected an HTTPS loopback fixture")
	}
	// Neither host has an additional client-side requests-per-second limit.
	cfg := &rest.Config{
		Host: host.String(), QPS: -1,
		BearerTokenFile: filepath.Join(os.Args[3], "token"),
		TLSClientConfig: rest.TLSClientConfig{CAFile: filepath.Join(os.Args[3], "ca.crt"), NextProtos: []string{"h2"}},
		WrapTransport:   func(base http.RoundTripper) http.RoundTripper { return requireHTTP2{base} },
	}
	ctrllog.SetLogger(logr.FromSlogHandler(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return integration.RunUpstreamGreeting(ctx, cfg, os.Args[2])
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
