package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	webhookBodyLimit   = 3 << 20
	webhookHeaderLimit = 16 << 10
	webhookWorkers     = 8
	webhookDeadline    = 10 * time.Second
)

// WebhookServer serves one TLS-protected HTTP request per connection. A
// bounded worker pool isolates stalled handshakes and partial request bodies.
type WebhookServer struct {
	// An empty Mux preserves the original POST review handler.
	Mux     WebhookMux
	Started *WebhookStarted
	// An optional caller-owned bounded sink for WebhookRequest.AdmissionWebhook.
	// Slow consumers drop entries. Keep the channel open until serving returns.
	AdmissionLogs chan<- AdmissionLog
	// Optional per-decision settings, evaluated only when logging is enabled.
	AdmissionLogConstructor AdmissionLogConstructor
	// Exact routes eligible for manager webhook metrics. An empty list
	// disables observation, independent of the installed review handler.
	MetricPaths                []string
	Address, CertFile, KeyFile string
	// A service name and explicit CA together enable a concrete pod IPv4 bind.
	ServiceName, CAFile string
	ClientCAFile        string        // Startup-pinned roots for mandatory client authentication.
	ReloadInterval      time.Duration // Recheck the PEM pair on demand. Zero keeps the startup identity.
	// Only for co-hosted managers. On clean cancellation finish requests
	// whose headers have been read, up to one shared timeout (max 1 minute).
	// The zero value closes active peers immediately.
	DrainTimeout time.Duration
}

type WebhookHandler func(path string, body []byte) (int, []byte)

func runWebhook(ctx context.Context, args []string) error {
	if len(args) < 3 || len(args) > 10 {
		return fmt.Errorf("usage: webhook IP:PORT --tls-cert-file=PATH --tls-key-file=PATH [--tls-reload-ms=N] [--webhook-service-name=NAME.NAMESPACE.svc --webhook-ca-file=PATH] [--webhook-client-ca-file=PATH] [--webhook-tools] [--webhook-files] [--webhook-responses] [--log-admission]")
	}
	opts := append([]string{"--webhook-bind-address=" + args[0]}, args[1:]...)
	cfg, rest, err := operatorWebhookFlags(opts)
	if err != nil {
		return err
	}
	if cfg == nil || len(rest) != 0 {
		return fmt.Errorf("invalid webhook TLS option")
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return cfg.ServeRequests(ctx, greetingHandler(*cfg))
}

// Serve closes the listener and every accepted socket on cancellation,
// including connections that have yet to send their first TLS record.
func (s WebhookServer) Serve(ctx context.Context, review WebhookHandler) error {
	return s.ServeRequests(ctx, legacyWebhook(review))
}

// ServeRequests supplies request-scoped HTTP metadata to the handler.
func (s WebhookServer) ServeRequests(ctx context.Context, review WebhookHTTPHandler) error {
	if s.DrainTimeout != 0 {
		return fmt.Errorf("webhook drain requires a co-hosted manager")
	}
	listener, config, err := s.listen(review, nil)
	if err != nil {
		return err
	}
	return s.serveBoundWebhook(ctx, listener, config, review, nil, nil)
}

// Load the identity and reserve the address before any controller starts.
// Even a standby must serve conversion and admission traffic.
func (s WebhookServer) listen(review WebhookHTTPHandler, reads *certificateReads) (net.Listener, *tls.Config, error) {
	if s.DrainTimeout < 0 || s.DrainTimeout > time.Minute {
		return nil, nil, fmt.Errorf("invalid webhook drain timeout")
	}
	addr, err := s.bindAddress()
	if err != nil {
		return nil, nil, err
	}
	if s.CertFile == "" || s.KeyFile == "" || review == nil {
		return nil, nil, fmt.Errorf("webhook requires a certificate, key and handler")
	}
	config, err := s.tlsConfig(reads)
	if err != nil {
		return nil, nil, err
	}
	listener, err := net.Listen("tcp4", addr)
	if err != nil {
		return nil, nil, err
	}
	return listener, config, nil
}

func (s WebhookServer) serveBoundWebhook(ctx context.Context, listener net.Listener, config *tls.Config, review WebhookHTTPHandler, metrics *webhookMetrics, drain *webhookDrain) error {
	defer listener.Close()
	if s.Started != nil {
		if !s.Started.running.CompareAndSwap(false, true) {
			return fmt.Errorf("webhook started state is already in use")
		}
		defer s.Started.running.Store(false)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := context.AfterFunc(ctx, func() { listener.Close() })
	defer stop()
	var admitted context.Context
	if drain != nil {
		admitted = drain.active
	}
	review = s.withAdmissionLogs(ctx, review)
	var group sync.WaitGroup
	for range webhookWorkers {
		group.Go(func() {
			for ctx.Err() == nil {
				raw, err := listener.Accept()
				if err != nil {
					if ctx.Err() == nil {
						cancel(err)
						if drain != nil {
							drain.force(nil)
						}
					}
					return
				}
				s.Mux.serveWebhookPeer(ctx, admitted, raw, config, review, metrics)
			}
		})
	}
	group.Wait()
	if errors.Is(context.Cause(ctx), context.Canceled) {
		return nil
	}
	return context.Cause(ctx)
}

func (mux WebhookMux) serveWebhookPeer(ctx, admitted context.Context, raw net.Conn, config *tls.Config, review WebhookHTTPHandler, metrics *webhookMetrics) {
	stop := context.AfterFunc(ctx, func() { raw.Close() })
	defer func() { stop() }()
	defer raw.Close()
	conn := tls.Server(raw, config)
	deadline := time.Now().Add(webhookDeadline)
	if raw.SetDeadline(deadline) != nil || conn.HandshakeContext(ctx) != nil {
		return
	}
	defer conn.Close()
	// Bound the header before net/http parses it, then let its body reader
	// handle framing and trailers. The 3 MiB cap applies after dechunking.
	input := &io.LimitedReader{R: conn, N: webhookHeaderLimit}
	req, err := http.ReadRequest(bufio.NewReader(input))
	if err != nil {
		writeWebhook(conn, nil, http.StatusBadRequest, http.Header{"Content-Type": {"text/plain"}}, nil)
		return
	}
	input.N = 2*webhookBodyLimit + webhookHeaderLimit
	if admitted != nil {
		// Transfer cancellation only at the parsed-header boundary, before
		// metrics and 100 Continue. Handshakes and partial headers never drain.
		if !stop() || ctx.Err() != nil || admitted.Err() != nil {
			return
		}
		ctx = admitted
		stop = context.AfterFunc(ctx, func() { raw.Close() })
	}
	path, _, _ := strings.Cut(req.RequestURI, "?")
	match := mux.match(req.Method, path)
	metric := path
	if len(mux.routes) > 0 {
		metric = match.pattern
	}
	index, started := metrics.begin(metric)
	var response WebhookResponse
	code, media, body := match.handleWebhook(req, conn, func(path, route string, body []byte) (int, []byte) {
		ctx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		request := webhookRequest(req, path)
		request.Route, request.Pattern = route, match.pattern
		request.response = &response
		return review(ctx, request, body)
	})
	response.Code, response.Body = code, body
	code, headers, body := response.prepare(media)
	metrics.finish(index, started, code)
	writeWebhook(conn, req, code, headers, body)
	if code >= 400 && (req.ContentLength > 0 || len(req.TransferEncoding) > 0) {
		// The method, route or framing can reject an upload while it is
		// still in flight. Send the alert and FIN first, then briefly
		// discard ciphertext so a reset cannot race the HTTP response.
		_ = conn.CloseWrite()
		if tcp, ok := raw.(*net.TCPConn); ok && tcp.CloseWrite() == nil {
			if tcp.SetReadDeadline(time.Now().Add(100*time.Millisecond)) == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(tcp, 4<<20))
			}
		}
	}
}

func (match webhookMatch) handleWebhook(req *http.Request, peer io.Writer, review func(string, string, []byte) (int, []byte)) (int, string, []byte) {
	const plain = "text/plain; charset=utf-8"
	if req.Proto != "HTTP/1.1" || req.Host == "" || !strings.HasPrefix(req.RequestURI, "/") {
		return http.StatusBadRequest, plain, nil
	}
	path, _, _ := strings.Cut(req.RequestURI, "?")
	if req.Method == http.MethodGet && path == "/healthz" {
		return http.StatusOK, plain, []byte("ok\n")
	}
	if match.status != 0 {
		return match.status, plain, nil
	}
	if match.name == "" && req.Method != http.MethodPost {
		return http.StatusMethodNotAllowed, plain, nil
	}
	if match.name != "" && len(req.Header.Values("Upgrade")) != 0 {
		return http.StatusMethodNotAllowed, plain, nil
	}
	switch req.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
	default:
		if req.ContentLength != 0 || len(req.TransferEncoding) != 0 {
			return http.StatusBadRequest, plain, nil
		}
		code, result := review(path, match.name, nil)
		return code, "application/json", result
	}
	media, _, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || len(req.Header.Values("Content-Type")) != 1 ||
		len(req.Header.Values("Content-Encoding")) > 1 || (req.Header.Get("Content-Encoding") != "" && !strings.EqualFold(req.Header.Get("Content-Encoding"), "identity")) {
		return http.StatusUnsupportedMediaType, plain, nil
	}
	if req.ContentLength > webhookBodyLimit {
		return http.StatusRequestEntityTooLarge, plain, nil
	}
	if strings.EqualFold(req.Header.Get("Expect"), "100-continue") {
		_, _ = io.WriteString(peer, "HTTP/1.1 100 Continue\r\n\r\n")
	}
	body, err := io.ReadAll(io.LimitReader(req.Body, webhookBodyLimit+1))
	if err != nil {
		return http.StatusBadRequest, plain, nil
	}
	if len(body) > webhookBodyLimit {
		return http.StatusRequestEntityTooLarge, plain, nil
	}
	code, result := review(path, match.name, body)
	return code, "application/json", result
}

func writeWebhook(peer net.Conn, req *http.Request, code int, headers http.Header, data []byte) {
	if peer.SetWriteDeadline(time.Now().Add(webhookDeadline)) != nil {
		return
	}
	resp := &http.Response{
		Request: req, StatusCode: code, ProtoMajor: 1, ProtoMinor: 1, Close: true,
		Header: headers,
		Body:   io.NopCloser(bytes.NewReader(data)), ContentLength: int64(len(data)),
	}
	if code == http.StatusNoContent {
		// Response.Write otherwise forces Content-Length: 0 on POST/PUT.
		resp.ContentLength = -1
	}
	_ = resp.Write(peer)
}
