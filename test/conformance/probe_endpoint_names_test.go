package conformance

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Inspect the bytes after the headers directly for HEAD. A regular HTTP client
// would hide any erroneous response body from its caller.
func probeWire(t *testing.T, addr, method, path, headers, body string, status int) (http.Header, string) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(c, method+" "+path+" HTTP/1.1\r\nHost: "+addr+"\r\nConnection: close\r\n"+headers+"\r\n"+body); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(c)
	res, err := http.ReadResponse(br, &http.Request{Method: method})
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		t.Fatalf("%s %s: got %s, want %d", method, path, res.Status, status)
	}
	payload := res.Body
	if method == "HEAD" {
		payload = io.NopCloser(br)
	}
	b, err := io.ReadAll(io.LimitReader(payload, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if method == "HEAD" && len(b) != 0 {
		t.Fatalf("HEAD %s returned %d body bytes", path, len(b))
	}
	if strings.Contains(string(b), fixtureSecret) {
		t.Fatal("probe reflected a request body")
	}
	return res.Header, string(b)
}

func probeMethod(t *testing.T, addr, method, path string, code int, getBody string, named bool) {
	t.Helper()
	headers, body := probeWire(t, addr, method, path, "", "", code)
	if method == "HEAD" {
		if n := headers.Get("Content-Length"); n != "" && n != fmt.Sprint(len(getBody)) {
			t.Fatalf("HEAD %s length %s, expected %d", path, n, len(getBody))
		}
	} else if body != getBody {
		t.Fatalf("%s %s: got %q, want %q", method, path, body, getBody)
	}
	nosniff := headers.Get("X-Content-Type-Options") == "nosniff"
	if named && code == 200 {
		nosniff = len(headers.Values("X-Content-Type-Options")) == 0
	}
	if !nosniff || headers.Get("Content-Type") != "text/plain; charset=utf-8" {
		t.Fatalf("%s %s headers %v", method, path, headers)
	}
}

func TestProbeEndpointNames(t *testing.T) {
	binary := clientBinary(t)
	const (
		liveness  = "--liveness-endpoint-name="
		readiness = "--readiness-endpoint-name="
		live      = "/probe/live"
		ready     = "/probe/ready"
		paths     = " " + liveness + live + " " + readiness + ready
		manager   = devController + " --watch"
		compat    = manager + paths + " --probe-compat"
		discovery = "/apis/lab.example/v1"
		blocked   = "[-]cache-sync failed: reason withheld\n"
		passed    = "healthz check passed\n"
		failed    = "healthz check failed\n"
		ping      = "[+]ping ok\n"
	)
	t.Run("classic", func(t *testing.T) {
		a, addr, metrics := observedManager(t, binary, manager+paths+" --health-check=alive,ping --ready-check=sync,cache", false)
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		probeBody(t, addr, live, 200, "ok\n")
		probeBody(t, addr, live+"/alive", 200, "ok\n")
		probeBody(t, addr, ready+"?verbose", 503, "[-]sync failed\nnot ready\n")
		probeBody(t, addr, ready+"/sync", 503, "not ready\n")
		for _, p := range []string{"/healthz", "/readyz", "/healthz/alive", live + "/", live + "/alive/", ready + "x", ready + "/alive", "/probe", "/metrics"} {
			checkProbe(t, addr, "GET", p, 404)
		}
		checkProbe(t, metrics, "GET", live, 404)
		for _, m := range []string{"HEAD", "POST", "OPTIONS", "CUSTOM"} {
			h, _ := probeWire(t, addr, m, live, "", "", 405)
			if h.Get("Allow") != "GET" {
				t.Fatalf("wrong allowed methods %v", h)
			}
		}
		page.ok(personList("root"))
		stream := a.watch("root")
		probeBody(t, addr, ready+"?verbose", 200, "[+]sync ok\nok\n")
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("compat-methods", func(t *testing.T) {
		a, addr, _ := observedManager(t, binary, compat+" --health-check=alive,ping --health-check=sync,cache --ready-check=ok,ping", true)
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		for _, m := range []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "REPORT", "check.T_n-3"} {
			probeMethod(t, addr, m, live, 500, "[+]alive ok\n[-]sync failed: reason withheld\n"+failed, false)
			probeMethod(t, addr, m, live+"/?verbose=0&exclude=sync", 200, "[+]alive ok\n[+]sync excluded: ok\n"+passed, false)
			probeMethod(t, addr, m, live+"/sync/?exclude=sync", 500, "internal server error: check failed\n", true)
			probeMethod(t, addr, m, live+"/alive", 200, "ok", true)
			probeMethod(t, addr, m, ready, 500, blocked+"[+]ok ok\n"+failed, false)
			probeMethod(t, addr, m, ready+"/ok/?verbose", 200, "ok", true)
			probeMethod(t, addr, m, ready+"/missing", 404, "404 page not found\n", true)
			if m != "GET" {
				headers, _ := probeWire(t, addr, m, "/metrics?verbose", "", "", 405)
				if headers.Get("Allow") != "GET" {
					t.Fatalf("%s /metrics allows %v", m, headers)
				}
			}
		}
		for _, path := range []string{"/healthz", "/readyz", "/probe", "/probe/Live", "/probe//live", live + "//", live + "/alive//", live + "/alive/no", "/probe/%6cive", "/probe%2Flive", live + "%2Falive", "/probe/./live", "/probe/ready/../live"} {
			checkProbe(t, addr, "GET", path, 404)
		}
		page.ok(personList("root"))
		w := a.watch("root")
		probeMethod(t, addr, "HEAD", ready+"?verbose", 200, "[+]ok ok\n"+passed, false)
		probeMethod(t, addr, "POST", live+"/sync", 200, "ok", true)
		w.sendEvent("ERROR", exchange{}.reject(410).response)
		close(w.done)
		relist := a.page("")
		probeMethod(t, addr, "POST", ready, 500, blocked+"[+]ok ok\n"+failed, false)
		stopManager(a, syscall.SIGTERM, relist)
	})
	t.Run("body-and-method-guards", func(t *testing.T) {
		a, addr := probedManager(t, binary, compat)
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		for _, size := range []int{len(fixtureSecret), 65536, 65537} {
			raw := fixtureSecret + strings.Repeat("x", size-len(fixtureSecret))
			code := 200
			if size > 65536 {
				code = 413
			}
			for _, chunked := range []bool{false, true} {
				payload := raw
				headers := fmt.Sprintf("Content-Length: %d\r\n", size)
				if chunked {
					headers = "Transfer-Encoding: chunked\r\n"
					payload = fmt.Sprintf("1\r\n%s\r\n%x\r\n%s\r\n0\r\n\r\n", raw[:1], size-1, raw[1:])
				}
				_, body := probeWire(t, addr, "POST", live+"?verbose", headers, payload, code)
				if code == 200 && body != ping+passed {
					t.Fatalf("body changed probe response %q", body)
				}
			}
		}
		probeWire(t, addr, "CONNECT", live, "", "", 405)
		probeWire(t, addr, "GET", live, "Connection: Upgrade\r\nUpgrade: websocket\r\n", "", 405)
		probeWire(t, addr, "POST", live, "Transfer-Encoding: chunked\r\n", "invalid\r\n", 400)
		probeWire(t, addr, "BAD(", "/probe/live", "", "", 400)
		probeMethod(t, addr, "HEAD", ready, 500, blocked+ping+failed, false)
		probeMethod(t, addr, "GET", live, 200, "ok", false)
		stopManager(a, syscall.SIGTERM, page)
	})
	t.Run("operator-partial-override", func(t *testing.T) {
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := startRuntime(t, binary, "operator", "dev --watch --probe-compat "+probeFlag+addr+" "+readiness+"/Ops/v1~_test.A-B", false)
		a.discover(discovery, greetingDiscovery, greetings)
		core := a.expect("GET", "/api/v1", nil)
		probeMethod(t, addr, "OPTIONS", "/healthz/", 200, "ok", false)
		checkProbe(t, addr, "GET", "/readyz", 404)
		probeMethod(t, addr, "POST", "/Ops/v1~_test.A-B", 500, blocked+ping+failed, false)
		probeMethod(t, addr, "HEAD", "/Ops/v1~_test.A-B/ping", 200, "ok", true)
		stopManager(a, syscall.SIGTERM, core)
	})
	for mode, livePath := range map[string]string{"max-length": "/" + strings.Repeat("x", 254), "common-prefix": "/ready", "metrics-prefix": "/metrics-live"} {
		t.Run(mode, func(t *testing.T) {
			a, addr := probedManager(t, binary, manager+" "+liveness+livePath)
			first := a.expect("GET", discovery, nil)
			probeBody(t, addr, livePath, 200, "ok\n")
			probeBody(t, addr, "/readyz", 503, "not ready\n")
			stopManager(a, syscall.SIGTERM, first)
		})
	}
	t.Run("without-listener", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", manager+paths, false)
		stopManager(a, syscall.SIGTERM, a.expect("GET", discovery, nil))
	})
	for name, opts := range map[string][]string{
		"empty": {liveness}, "missing": {"--readiness-endpoint-name"}, "duplicate": {liveness + live, liveness + live},
		"duplicate-readiness": {readiness + ready, readiness + "/other"},
		"root":                {liveness + "/"}, "relative": {readiness + "ready"}, "slash": {liveness + "/live/"}, "double": {liveness + "/a//b"},
		"dot": {readiness + "/a/./b"}, "dot-dot": {liveness + "/foo/.."}, "escaped": {liveness + "/%61"},
		"query": {liveness + live + "?extra"}, "fragment": {readiness + ready + "#x"}, "space": {liveness + "/a b"},
		"unicode": {readiness + "/π"}, "too-long": {readiness + "/" + strings.Repeat("x", 255)},
		"same": {liveness + live, readiness + live}, "overlap": {liveness + live, readiness + live + "/nest"},
		"reverse": {liveness + ready + "/child", readiness + ready}, "implicit-default": {readiness + "/healthz/up"},
		"metrics": {liveness + "/metrics"}, "metrics-child": {readiness + "/metrics/other"},
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			q := startScripted(t, binary, func(s *httptest.Server) []string {
				s.Start()
				args := []string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), devController, "--watch"}
				return append(args, opts...)
			})
			q.finish(true)
		})
	}
}
