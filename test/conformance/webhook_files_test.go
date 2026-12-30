package conformance

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Use the wire request target directly for malformed escapes, which the
// standard HTTP client would reject before sending a request.
func (w webhook) rejectedFileRequest(t *testing.T, path, headers string, want int) {
	t.Helper()
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", w.address, w.config)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: %s\r\n%s\r\n", path, w.address, headers); err != nil {
		t.Fatal(err)
	}
	r, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if r.StatusCode != want || r.Header.Get("Location") != "" {
		t.Fatalf("GET %s: expected %d without a redirect, got %s", path, want, r.Status)
	}
}

func TestWebhookFiles(t *testing.T) {
	const (
		files  = "--webhook-files"
		tools  = "--webhook-tools"
		prefix = "/webhook/files/"
		tail   = prefix + "{path...}"
		single = prefix + "{name}"
		media  = "application/json"
	)
	reply := func(path, method, route string) string {
		return fmt.Sprintf(`{"path":%q,"method":%q,"route":%q}`, path, method, route)
	}
	t.Run("disabled", func(t *testing.T) {
		w, _, _ := startWebhook(t)
		w.send(t, "GET", prefix+"folder/item", "", nil, "", 405)
		w.send(t, "POST", prefix+"folder/item", media, []byte("{}"), "", 404)
		w, _, _ = startWebhook(t, tools)
		w.send(t, "GET", prefix+"folder/item", "", nil, "", 404)
	})
	for name, flags := range map[string][]string{"tools-first": {tools, files}, "files-first": {files, tools}} {
		t.Run(name, func(t *testing.T) {
			w, _, _ := startWebhook(t, flags...)
			w.checkReviews(t)
			w.send(t, "HEAD", "/healthz", "", nil, "", 404)
			checkClientJSON(t, w.send(t, "GET", itemCurrent, "", nil, "", 200), `{"current":true}`)
			checkClientJSON(t, w.send(t, "GET", prefix+"current", "", nil, "", 200), reply("current", "GET", "get"))
			w.send(t, "GET", itemPrefix+"nested/file", "", nil, "", 404)
		})
	}
	w, _, _ := startWebhook(t, files)
	t.Run("admission-and-health", func(t *testing.T) {
		w.checkReviews(t)
		w.send(t, "HEAD", "/healthz", "", nil, "", 404)
		w.send(t, "GET", "/webhook/started", "", nil, "", 404)
		w.send(t, "PROPFIND", validatePath, "", nil, "", 405)
		r := w.review(t, validatePath, admissionRequest("CREATE", greeting("kai", "1", "  ")))
		if r["allowed"] != false {
			t.Fatal("invalid review allowed")
		}
	})
	full := strings.Repeat("x", 256-len(prefix))
	t.Run("tail", func(t *testing.T) {
		for _, path := range []string{"", "single", "alpha/BRAVO-1/c._~", "alpha/", "a/b/", ".../a..", "a/" + strings.Repeat("b/", 100), full} {
			raw := w.send(t, "GET", prefix+path+"?path=overridden&x=%2F", "", nil, "", 200)
			checkClientJSON(t, raw, reply(path, "GET", "get"))
		}
	})
	t.Run("head-precedence", func(t *testing.T) {
		// HEAD has a more specific single-segment handler. Elsewhere it
		// inherits GET's representation length, including the empty tail.
		for _, path := range []string{"a", "file-name", full} {
			webhookHead(t, w, prefix+path+"?q=1", `{"head":true}`)
		}
		for _, path := range []string{"", "a/", "a/b", "a/b/"} {
			webhookHead(t, w, prefix+path+"?q=1", reply(path, "GET", "get"))
		}
	})
	t.Run("invalid-paths", func(t *testing.T) {
		for _, path := range []string{"/webhook/files", "/webhook//files/a", "/webhook/%66iles/a", "/Webhook/files/a", "/webhook/filesX/a"} {
			w.send(t, "GET", path, "", nil, "", 404)
		}
		for _, suffix := range []string{"/", "/a", "a//", "a//b", ".", "..", "a/./b", "a/..", "a/../b", "a/%2e/b", "a%2Fb", "a%5Cb", "a/%41", "a+b", "x:y", "%00", "x%20y", full + "x"} {
			w.send(t, "GET", prefix+suffix, "", nil, "", 404)
		}
		for _, suffix := range []string{"%", "a/%1", "b/%zz", "c/%GG/x"} {
			w.rejectedFileRequest(t, prefix+suffix, "", 400)
		}
	})
	for _, tc := range []struct{ method, route string }{
		{"OPTIONS", "options"}, {"PROPFIND", "propfind"}, {"DELETE", "fallback"}, {"REPORT", "fallback"}, {"X-9", "fallback"}, {strings.Repeat("A", 32), "fallback"},
	} {
		t.Run(tc.method, func(t *testing.T) {
			for _, path := range []string{"", "one", "one/two"} {
				raw := w.send(t, tc.method, prefix+path+"?method=GET", "", nil, "", 200)
				checkClientJSON(t, raw, reply(path, tc.method, tc.route))
			}
			for _, transfer := range []string{"", "chunked"} {
				w.send(t, tc.method, prefix+"one", media, []byte("{}"), transfer, 400)
			}
		})
	}
	t.Run("method-guards", func(t *testing.T) {
		for _, method := range []string{"get", "Trace", "TRACE", "CONNECT", "9GET", "A_B", "A.B", strings.Repeat("A", 33)} {
			w.send(t, method, prefix+"one/two", "", nil, "", 405)
		}
		for _, method := range []string{"HEAD", "GET"} {
			w.send(t, method, prefix+"one", media, []byte("{}"), "", 400)
		}
		w.rejectedFileRequest(t, prefix+"one", "Connection: Upgrade\r\nUpgrade: websocket\r\n", 405)
		w.rejectedFileRequest(t, prefix+"one/two", "Upgrade: h2c\r\n", 405)
	})
	for _, method := range []string{"POST", "PUT", "PATCH"} {
		t.Run(method, func(t *testing.T) {
			const path = "folder/a"
			doc := []byte(`{"path":"ignored","method":"GET","route":"get"}`)
			for _, transfer := range []string{"", "100-continue", "chunked"} {
				raw := w.send(t, method, prefix+path, media+"; charset=utf-8", doc, transfer, 200)
				checkClientJSON(t, raw, reply(path, method, "fallback"))
			}
			for _, body := range []string{"{", "null", "[]", "{}{}", `{"x":1,"\u0078":2}`} {
				w.send(t, method, prefix+path, media, []byte(body), "", 400)
			}
			w.send(t, method, prefix+path, "text/plain", doc, "", 415)
			w.send(t, method, prefix+path, media, make([]byte, 3<<20+1), "100-continue", 413)
		})
	}

	ca := newServiceCA(t, "file-route metrics")
	pair := ca.issue(t, 2, 0)
	for _, mode := range []string{"manager", "operator"} {
		t.Run(mode, func(t *testing.T) {
			p := loopback(t)
			metrics := p.Addr().String()
			p.Close()
			opts := []string{files, metricsFlag + metrics}
			paths := []string{validatePath, mutatePath, convertPath, auditPath, tail, single}
			if mode == "operator" {
				opts = append(opts, tools)
				paths = append(paths, "/webhook/started", "/webhook/check-message", itemPattern, itemCurrent)
			}
			a, address := startServiceWebhook(t, mode, pair, opts...)
			held := a.expect("GET", "/apis/lab.example/v1", nil)
			cfg := &tls.Config{RootCAs: ca.roots, MinVersion: tls.VersionTLS13}
			w := webhook{address, cfg, &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}, Timeout: 3 * time.Second}}
			counts := map[webhookCount]int{}
			for _, path := range paths {
				counts[webhookCount{path, "200"}] = 0
				counts[webhookCount{path, "500"}] = 0
			}
			checkWebhookMetrics(t, metrics, counts, nil)
			w.checkReviews(t)
			w.send(t, "HEAD", "/healthz", "", nil, "", 404)
			counts[webhookCount{validatePath, "200"}]++
			counts[webhookCount{convertPath, "200"}]++
			for _, path := range []string{"", "first", "folder/last", privateMessage + "/a/", privateMessage} {
				w.send(t, "GET", prefix+path+"?q="+privateMessage, "", nil, "", 200)
				counts[webhookCount{tail, "200"}]++
			}
			webhookHead(t, w, prefix+privateMessage, `{"head":true}`)
			counts[webhookCount{single, "200"}]++
			webhookHead(t, w, prefix+"two/levels", reply("two/levels", "GET", "get"))
			counts[webhookCount{tail, "200"}]++
			w.send(t, "TRACE", prefix+privateMessage, "", nil, "", 405)
			counts[webhookCount{single, "405"}]++
			w.send(t, "OPTIONS", prefix+privateMessage, media, []byte("{}"), "", 400)
			counts[webhookCount{tail, "400"}]++
			w.send(t, "GET", prefix+privateMessage+"//item", "", nil, "", 404)
			path := privateMessage + "/item"
			_, finish := w.pendingWebhookBody(t, "PUT", prefix+path, []byte("{}"))
			checkWebhookMetrics(t, metrics, counts, map[string]int{tail: 1})
			checkClientJSON(t, finish(), reply(path, "PUT", "fallback"))
			counts[webhookCount{tail, "200"}]++
			checkWebhookMetrics(t, metrics, counts, nil)
			stopManager(a, syscall.SIGTERM, held)
			w.checkClosed(t)
		})
	}
	for _, mode := range []string{"webhook", "manager", "operator"} {
		for name, options := range map[string][]string{"duplicate": {files, files}, "assigned": {files + "=true"}} {
			t.Run("invalid-"+mode+"-"+name, func(t *testing.T) {
				a, _ := startServiceWebhook(t, mode, pair, options...)
				a.finish(true)
			})
		}
	}
	for mode, args := range map[string]string{"manager": devController, "operator": "dev"} {
		t.Run("invalid-"+mode+"-no-webhook", func(t *testing.T) {
			startRuntime(t, clientBinary(t), mode, args+" --watch "+files, false).finish(true)
		})
	}
}
