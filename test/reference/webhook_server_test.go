package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestWebhookTransport(t *testing.T) {
	const head = "POST /review?dryRun=true HTTP/1.1\r\nHost: localhost\r\n"
	const media = "Content-Type: application/json\r\n"
	review := func(path, route string, body []byte) (int, []byte) {
		if route != "" || path != "/review" || string(body) != "{}" {
			t.Fatalf("unexpected callback %q, %q", path, body)
		}
		return 200, []byte("accepted")
	}
	for name, tc := range map[string]struct {
		wire string
		want int
	}{
		"health":    {"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n", 200},
		"method":    {"PUT /review HTTP/1.1\r\nHost: localhost\r\n\r\n", 405},
		"oversize":  {head + media + "Content-Length: 3145729\r\n\r\n", 413},
		"encoding":  {head + media + "Content-Encoding: gzip\r\n\r\n", 415},
		"duplicate": {head + media + media + "\r\n", 415},
		"missing":   {head + "\r\n", 415},
		"truncated": {head + media + "Content-Length: 7\r\n\r\n{}", 400},
		"chunked":   {head + media + "Transfer-Encoding: chunked\r\n\r\n1\r\n{\r\n1\r\n}\r\n0\r\n\r\n", 200},
		"continue":  {head + "Content-Type: Application/JSON; charset=utf-8\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n{}", 200},
	} {
		t.Run(name, func(t *testing.T) {
			req, err := http.ReadRequest(bufio.NewReader(strings.NewReader(tc.wire)))
			if err != nil {
				t.Fatal(err)
			}
			var wire strings.Builder
			status, media, reply := (webhookMatch{}).handleWebhook(req, &wire, review)
			if status != tc.want {
				t.Fatalf("got status %d, want %d", status, tc.want)
			}
			if status == 200 && req.Method == "POST" && (media != "application/json" || string(reply) != "accepted") {
				t.Fatalf("unexpected response %q: %q", media, reply)
			}
			if name == "continue" && !strings.Contains(wire.String(), "100 Continue") {
				t.Fatal("missing continue response")
			}
		})
	}
}

func TestWebhookHandshakeCancellation(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		(WebhookMux{}).serveWebhookPeer(ctx, nil, server, &tls.Config{MinVersion: tls.VersionTLS13}, nil, nil)
	}()
	if _, err := client.Write([]byte{22}); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handshake did not observe cancellation")
	}
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("peer received plaintext or remained open: %v", err)
	}
}
