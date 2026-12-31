package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const minCertificateRefresh = 50 * time.Millisecond

func parseCertificateRefresh(value string) (time.Duration, error) {
	ms, err := strconv.ParseUint(value, 10, 32)
	if err != nil || ms < 50 || ms > 3600000 {
		return 0, errors.New("expected client certificate refresh interval from 50 to 3600000 milliseconds")
	}
	return time.Duration(ms) * time.Millisecond, nil
}

// Each generation has a separate connection pool. A valid change retires
// the pool for new requests and interrupts only managed watches, leaving
// in-flight mutations and other non-resumable operations untouched.
type certificatePool struct {
	mu          sync.Mutex
	identity    *clientIdentity
	template    *http.Transport
	serverName  string
	h2, proxied bool
	next        time.Time
	active      *certificateGeneration
}

type certificateGeneration struct {
	*http.Transport
	retired chan struct{}
	// These fields are protected by the owning pool's mutex. A fresh dial
	// always rereads credentials and can race a replacement between polls.
	connected, mixed bool
	fingerprint      [sha256.Size]byte
}

func newCertificatePool(template *http.Transport, id *clientIdentity, serverName string, h2, proxied bool) *certificatePool {
	p := &certificatePool{identity: id, template: template, serverName: serverName, h2: h2, proxied: proxied}
	p.replace()
	return p
}

func (p *certificatePool) replace() {
	g := &certificateGeneration{Transport: p.template.Clone(), retired: make(chan struct{})}
	p.identity.configure(g.Transport, p.serverName, p.h2, p.proxied, func(fp [sha256.Size]byte) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if !g.connected {
			g.connected, g.fingerprint = true, fp
		} else if g.fingerprint != fp {
			g.mixed = true
		}
	})
	p.active = g
	p.next = time.Now().Add(p.identity.source.refresh)
}

func (p *certificatePool) current() *certificateGeneration {
	p.mu.Lock()
	g := p.active
	if !g.connected || time.Now().Before(p.next) {
		p.mu.Unlock()
		return g
	}
	// Poll only on demand or while watching. Malformed files never retire
	// good connections, but a new physical dial still fails closed.
	candidate, err := p.identity.current()
	p.next = time.Now().Add(p.identity.source.refresh)
	if err != nil || (!g.mixed && candidate.fingerprint == g.fingerprint) {
		p.mu.Unlock()
		return g
	}
	p.replace()
	next := p.active
	close(g.retired)
	p.mu.Unlock()
	g.CloseIdleConnections()
	return next
}

// Re-arm against the actual next poll, including when a worker request
// already checked the files. A periodic tick just before the deadline
// would otherwise add a second polling interval to a quiet watch.
func (p *certificatePool) watchDelay() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.active.connected {
		return p.identity.source.refresh
	}
	return time.Until(p.next)
}

func (p *certificatePool) CloseIdleConnections() {
	p.mu.Lock()
	g := p.active
	p.mu.Unlock()
	g.CloseIdleConnections()
}

func (p *certificatePool) RoundTrip(req *http.Request) (*http.Response, error) {
	return p.current().RoundTrip(req)
}

func (g *certificateGeneration) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := g.Transport.RoundTrip(req)
	if err != nil {
		g.release()
		return nil, err
	}
	resp.Body = &retiringBody{ReadCloser: resp.Body, generation: g}
	return resp, nil
}

type retiringBody struct {
	io.ReadCloser
	generation *certificateGeneration
}

func (b *retiringBody) Close() error {
	err := b.ReadCloser.Close()
	b.generation.release()
	return err
}

func (g *certificateGeneration) release() {
	// HTTP/2 streams may have kept this connection busy at rotation.
	select {
	case <-g.retired:
		g.CloseIdleConnections()
	default:
	}
}

var errWatchRotation = errors.New("client certificate changed")

func (c *apiClient) watchAttempt(parent context.Context, path, accept string, consume func(io.Reader) error) error {
	inner, subject := splitSubjectTransport(c.http.Transport)
	pool, ok := inner.(*certificatePool)
	if !ok {
		_, err := c.callWithAccept(parent, http.MethodGet, path, "", accept, nil, consume)
		return err
	}
	// Each rejected handshake releases its monitor before the retry wait.
	// Rotating the certificate cannot cut short the server's Retry-After.
	monitor := &watchTransport{pool: pool}
	client := *c.http
	client.Transport = withSubject(monitor, subject)
	watcher := *c
	watcher.http = &client
	_, err := watcher.callWithAccept(parent, http.MethodGet, path, "", accept, nil, consume)
	if monitor.retired && parent.Err() == nil && (err == nil || errors.Is(err, context.Canceled) || watchTransportFailure(err)) {
		return errWatchRotation
	}
	return err
}

// One instance per managed watch, used serially. Pin each handshake to
// exactly the generation whose retirement is observed.
type watchTransport struct {
	pool    *certificatePool
	retired bool
}

type watchedBody struct {
	io.ReadCloser
	stop func()
}

func (b *watchedBody) Close() error {
	err := b.ReadCloser.Close()
	b.stop()
	return err
}

func (t *watchTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	pool := t.pool
	gen := pool.current()
	ctx, cancel := context.WithCancel(req.Context())
	done := make(chan bool, 1)
	go func() {
		timer := time.NewTimer(pool.watchDelay())
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				done <- false
				return
			case <-gen.retired:
				cancel()
				done <- true
				return
			case <-timer.C:
				pool.current()
				timer.Reset(pool.watchDelay())
			}
		}
	}()
	stop := sync.OnceFunc(func() {
		cancel()
		t.retired = <-done
	})
	resp, err := gen.RoundTrip(req.WithContext(ctx))
	if err != nil {
		stop()
		return nil, err
	}
	resp.Body = &watchedBody{ReadCloser: resp.Body, stop: stop}
	return resp, nil
}
