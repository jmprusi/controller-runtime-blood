package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"sync/atomic"
	"time"
)

// One bit per controller under the manager's 64-registration limit. The
// handler observes one consistent snapshot even when several watches expire.
type lifecycle struct {
	rest            *restClientMetrics
	consistency     *consistencyMetrics
	handoffs        map[sourceKey]*informerHandoff
	initial         []*cacheSyncLimit
	webhooks        *webhookMetrics
	certificates    *certificateReads
	warming         uint64
	activation      <-chan struct{} // warm standby only, closed after acquisition
	checks          probeChecks
	probeCompat     bool
	probes          probeEndpoints
	reviews         *metricsReviewer
	metricsHandlers map[string]MetricsHandler
	synced          atomic.Uint64
	stopping        <-chan struct{} // Set only when diagnostics can outlive the workers.
	pending         atomic.Int64    // Dynamic sources awaiting a complete initial list or relist.
	all             uint64
	leader          atomic.Uint64
	electionID      string // controller-runtime uses the Lease name without namespace.
	controllers     []controllerMetrics
	typedStages     int
}

// Only projections have independent watches, readiness and mirror_* rows.
// Typed targets occupy the trailing controller-runtime and workqueue rows.
func (l *lifecycle) registrations() []controllerMetrics {
	return l.controllers[:len(l.controllers)-l.typedStages]
}

type diagnostics struct {
	state           *lifecycle
	probes, metrics bool
}

func (d diagnostics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.EscapedPath()
	handler := d.state.metricsHandlers[path]
	compat := d.probes && d.state.probeCompat && path != "/metrics" && handler == nil
	if compat {
		if !acceptProbeRequest(w, r) {
			return
		}
	} else if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	switch {
	case d.metrics && (path == "/metrics" || handler != nil):
		if d.state.reviews != nil {
			w.Header().Set("Cache-Control", "no-store")
			if code := d.state.reviews.authorize(r, path); code != http.StatusOK {
				if code == http.StatusUnauthorized {
					w.Header().Set("WWW-Authenticate", "Bearer")
				}
				http.Error(w, http.StatusText(code), code)
				return
			}
		}
		if handler != nil {
			serveMetricsHandler(w, handler, MetricsRequest{Method: r.Method, Path: path, Verbose: metricsVerbose(r.URL.RawQuery), Status: d.state.probeStatus(true)})
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if err := d.state.metrics(w); err != nil {
			http.Error(w, "could not gather queue metrics", http.StatusInternalServerError)
		}
		return
	case d.probes:
		d.state.probe(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (l *lifecycle) setReady(id int, ready bool) {
	bit := uint64(1) << id
	if ready {
		l.initialSync(id)
		l.synced.Or(bit)
	} else {
		l.synced.And(^bit)
	}
}

func (l *lifecycle) readyMask() uint64 {
	select {
	case <-l.stopping:
		return 0
	default:
		return l.synced.Load()
	}
}

func listenAddress(address string) (string, error) {
	if address == "" || address == "0" {
		return "", nil
	}
	addr, err := netip.ParseAddrPort(address)
	if err != nil || addr.Addr() != netip.AddrFrom4([4]byte{127, 0, 0, 1}) || addr.Port() == 0 {
		return "", fmt.Errorf("expected 127.0.0.1:PORT or 0")
	}
	return addr.String(), nil
}

// Bind every diagnostics listener before discovery. Equal addresses share
// one server, and separate addresses only expose the requested endpoints.
func (l *lifecycle) serve(probes, metrics string, secure MetricsTLS, cancel context.CancelCauseFunc) (func(), error) {
	probes, err := listenAddress(probes)
	if err != nil {
		return nil, fmt.Errorf("health probe: %w", err)
	}
	metrics, err = listenAddress(metrics)
	if err != nil {
		return nil, fmt.Errorf("metrics: %w", err)
	}
	config, err := secure.tlsConfig(probes, metrics, l.certificates)
	if err != nil {
		return nil, err
	}
	var stops []func()
	closeAll := func() {
		for _, stop := range stops {
			stop()
		}
	}
	for i, addr := range []string{probes, metrics} {
		if addr == "" || i == 1 && metrics == probes {
			continue
		}
		ln, err := net.Listen("tcp4", addr)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("diagnostics: %w", err)
		}
		handler := diagnostics{state: l, probes: probes == addr, metrics: metrics == addr}
		server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, MaxHeaderBytes: 16 << 10}
		if handler.probes && l.probeCompat {
			server.ReadTimeout = 5 * time.Second
		}
		if config != nil && handler.metrics {
			// Each scrape authenticates afresh. Do not log peer-supplied
			// handshake errors or certificate details.
			ln = tls.NewListener(ln, config)
			server.SetKeepAlivesEnabled(false)
			server.ErrorLog = log.New(io.Discard, "", 0)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := server.Serve(ln); err != nil && err != http.ErrServerClosed {
				cancel(fmt.Errorf("diagnostics: %w", err))
			}
		}()
		stops = append(stops, func() { server.Close(); <-done })
	}
	return closeAll, nil
}
