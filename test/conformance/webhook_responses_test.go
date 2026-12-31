package conformance

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const responsePrefix = "/webhook/responses/"

type webhookReply struct {
	kind        string
	status      int
	media, body string
	headers     map[string]string
}

// Read the single TLS exchange to EOF. A normal HTTP response reader would
// hide an illicit body on HEAD or 204, and can normalize duplicate lengths.
func (w webhook) checkReply(t *testing.T, method string, want webhookReply) {
	t.Helper()
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp4", w.address, w.config)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	path := responsePrefix + want.kind
	if _, err := fmt.Fprintf(c, "%s %s?kind=%s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\nX-Worker: %s\r\nRetry-After: 99\r\n\r\n", method, path, privateMessage, w.address, privateMessage); err != nil {
		t.Fatal(err)
	}
	in := bufio.NewReader(io.LimitReader(c, 32<<10))
	wire := textproto.NewReader(in)
	status, err := wire.ReadLine()
	if err != nil || !strings.HasPrefix(status, fmt.Sprintf("HTTP/1.1 %d ", want.status)) || strings.Contains(status, privateMessage) {
		t.Fatalf("%s %s: unexpected status %q (%v)", method, path, status, err)
	}
	h, err := wire.ReadMIMEHeader()
	if err != nil {
		t.Fatal(err)
	}
	expected := textproto.MIMEHeader{"Connection": {"close"}}
	if want.status != 204 {
		expected.Set("Content-Type", want.media)
		expected.Set("Content-Length", strconv.Itoa(len(want.body)))
	}
	for key, value := range want.headers {
		expected.Set(key, value)
	}
	if !reflect.DeepEqual(h, expected) {
		t.Fatalf("%s %s: headers %v, want %v", method, path, h, expected)
	}
	body, err := io.ReadAll(in)
	payload := want.body
	if method == "HEAD" {
		payload = ""
	}
	if err != nil || string(body) != payload {
		t.Fatalf("%s %s: expected %d body bytes, got %d (%v)", method, path, len(payload), len(body), err)
	}
}

func TestWebhookResponses(t *testing.T) {
	const (
		flag      = "--webhook-responses"
		pattern   = responsePrefix + "{kind}"
		text      = "text/plain; charset=utf-8"
		jsonMedia = "application/json"
	)
	cases := []webhookReply{
		{"text", 200, text, "ready ✓\n", map[string]string{"Cache-Control": "no-store", "ETag": `"v1"`, "X-Worker": "controller"}},
		{"accepted", 202, jsonMedia, `{"accepted":true}`, map[string]string{"X-Result": "queued"}},
		{"empty", 204, "", "", map[string]string{"X-Result": "empty"}},
		{"busy", 429, text, "busy\n", map[string]string{"Retry-After": "3"}},
		{"unavailable", 503, jsonMedia, `{"ready":false}`, map[string]string{"Retry-After": "5"}},
		{privateMessage, 404, jsonMedia, "", nil},
	}
	for _, kind := range []string{"inject", "reserved", "duplicate", "overflow", "oversized", "invalid-empty", "invalid-code"} {
		cases = append(cases, webhookReply{kind, 500, text, "", nil})
	}
	t.Run("disabled", func(t *testing.T) {
		w, _, _ := startWebhook(t)
		w.send(t, "GET", responsePrefix+"text", "", nil, "", 405)
		w.send(t, "POST", responsePrefix+"text", jsonMedia, []byte("{}"), "", 404)
		w, _, _ = startWebhook(t, "--webhook-tools", "--webhook-files")
		w.send(t, "GET", responsePrefix+"text", "", nil, "", 404)
	})
	w, _, _ := startWebhook(t, flag)
	for _, tc := range cases {
		t.Run(tc.kind, func(t *testing.T) {
			w.checkReply(t, "GET", tc)
			w.checkReply(t, "HEAD", tc)
		})
	}
	t.Run("route-guards", func(t *testing.T) {
		for _, suffix := range []string{"", "text/", "a/b", "%74ext", "..", "x%2Fy"} {
			w.send(t, "GET", responsePrefix+suffix, "", nil, "", 404)
		}
		for _, method := range []string{"POST", "PATCH", "DELETE", "OPTIONS"} {
			w.checkReply(t, method, webhookReply{"busy", 405, text, "", nil})
		}
		w.send(t, "GET", responsePrefix+"busy", jsonMedia, []byte("{}"), "", 400)
		w.send(t, "HEAD", responsePrefix+"busy", jsonMedia, []byte("{}"), "chunked", 400)
		w.rejectedFileRequest(t, responsePrefix+"busy", "Upgrade: h2c\r\n", 405)
		w.checkReviews(t)
		w.checkReply(t, "GET", cases[0])
	})
	t.Run("combined-routes", func(t *testing.T) {
		w, _, _ := startWebhook(t, "--webhook-tools", flag, "--webhook-files")
		w.checkReply(t, "GET", cases[3])
		checkClientJSON(t, w.send(t, "GET", itemCurrent, "", nil, "", 200), `{"current":true}`)
		checkClientJSON(t, w.send(t, "GET", "/webhook/files/a/b", "", nil, "", 200), `{"path":"a/b","method":"GET","route":"get"}`)
		w.checkReviews(t)
	})
	ca := newServiceCA(t, "response server")
	pair := ca.issue(t, 2, 0)
	for _, mode := range []string{"manager", "operator"} {
		t.Run(mode, func(t *testing.T) {
			p := loopback(t)
			metrics := p.Addr().String()
			p.Close()
			a, address := startServiceWebhook(t, mode, pair, flag, metricsFlag+metrics)
			held := a.expect("GET", "/apis/lab.example/v1", nil)
			cfg := &tls.Config{RootCAs: ca.roots, MinVersion: tls.VersionTLS13}
			w := webhook{address, cfg, &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}, Timeout: 3 * time.Second}}
			counts := map[webhookCount]int{}
			for _, path := range []string{validatePath, mutatePath, convertPath, auditPath, pattern} {
				counts[webhookCount{path, "200"}] = 0
				counts[webhookCount{path, "500"}] = 0
			}
			checkWebhookMetrics(t, metrics, counts, nil)
			for _, tc := range cases {
				w.checkReply(t, "GET", tc)
				counts[webhookCount{pattern, strconv.Itoa(tc.status)}]++
			}
			w.checkReply(t, "HEAD", cases[2])
			counts[webhookCount{pattern, "204"}]++
			w.checkReply(t, "POST", webhookReply{"busy", 405, text, "", nil})
			counts[webhookCount{pattern, "405"}]++
			w.send(t, "GET", responsePrefix+"text/more", "", nil, "", 404)
			w.checkReviews(t)
			counts[webhookCount{validatePath, "200"}]++
			counts[webhookCount{convertPath, "200"}]++
			checkWebhookMetrics(t, metrics, counts, nil)
			stopManager(a, syscall.SIGTERM, held)
			w.checkClosed(t)
		})
	}
	for _, mode := range []string{"webhook", "manager", "operator"} {
		for name, flags := range map[string][]string{"assigned": {flag + "=true"}, "duplicate": {flag, flag}} {
			t.Run("invalid-"+mode+"-"+name, func(t *testing.T) {
				a, _ := startServiceWebhook(t, mode, pair, flags...)
				a.finish(true)
			})
		}
	}
	for mode, args := range map[string]string{"manager": devController, "operator": "dev"} {
		t.Run("invalid-"+mode+"-missing-tls", func(t *testing.T) {
			startRuntime(t, clientBinary(t), mode, args+" --watch "+flag, false).finish(true)
		})
	}
}
