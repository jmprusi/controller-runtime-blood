package conformance

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// An unopened watch can retry its HTTP handshake. Once the API accepts a
// watch, only the reflector can restart it from a newly observed cursor.
func TestAPIWatchRetries(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person --namespace=dev"
		client    = "watch " + scope
		flag      = " --api-watch-retries="
		once      = flag + "1"
		discovery = "/apis/lab.example/v1"
		manager   = devController + sharedFlags
		streaming = manager + " --watch-list"
	)
	reject := func(r request, code int, hint string) {
		r.ResponseWriter.Header().Set("Retry-After", hint)
		r.reject(code)
	}
	first := func(a *reconcileAPI) request {
		a.t.Helper()
		return a.expect("GET", people, url.Values{
			"watch": {"true"}, "sendInitialEvents": {"true"}, "allowWatchBookmarks": {"true"},
			"resourceVersionMatch": {"NotOlderThan"}, "labelSelector": {label + "=true"},
		})
	}
	bookmark := func(rv string) object {
		return object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": rv}}
	}
	generic := func(t *testing.T, flags string) (*reconcileAPI, func() request) {
		t.Helper()
		a := startRuntime(t, binary, "client", client+flags, false)
		a.discover(discovery, groupDiscovery, people)
		return a, func() request { t.Helper(); return a.expect("GET", people, url.Values{"watch": {"true"}}) }
	}
	t.Run("http2-token-rotation", func(t *testing.T) {
		t.Parallel()
		cert, ca := clientChain(t, "127.0.0.1")
		a := &accountAPI{reconcileAPI: &reconcileAPI{}, dir: t.TempDir()}
		a.rotate(t)
		a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
			startProtocolServer(t, s, cert, "http2")
			args := []string{"client", s.URL, "watch", personVersion, "Person", "--namespace=dev", "--http2", ca, "--token-file=" + filepath.Join(a.dir, "token"),
				"--metadata-only", "--resource-version=v+/=&", "--allow-watch-bookmarks", "--label-selector=tier=a,b!=c", "--timeout-seconds=30"}
			return append(args, strings.TrimSpace(once))
		})
		a.discover(discovery, groupDiscovery, people)
		watch := func() request {
			t.Helper()
			r := a.expect("GET", people, url.Values{"watch": {"true"}, "resourceVersion": {"v+/=&"}, "allowWatchBookmarks": {"true"}, "labelSelector": {"tier=a,b!=c"}, "timeoutSeconds": {"30"}})
			return expectAccept(t, r, acceptPartial)
		}
		r := watch()
		a.rotate(t)
		begin := time.Now()
		reject(r, 429, "1")
		w := watch()
		checkDelay(t, begin, 930*time.Millisecond, 3*time.Second)
		obj := partialObject(ownerRoot("kai"))
		w.sendEvent("ADDED", obj)
		close(w.done)
		a.finish(false)
		want, err := json.Marshal(event("ADDED", obj))
		if err != nil {
			t.Fatal(err)
		}
		checkClientJSON(t, a.output, string(want))
	})
	t.Run("certificate-refresh-preserves-delay", func(t *testing.T) {
		f := newRotationCases(t)
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		flags := " --http2 --reload-client-certificate --client-certificate-refresh-ms=80 --log-watch-errors --rest-metrics=retries "
		a := f.start(t, "manager "+manager+once+flags+metricsFlag+addr, "direct")
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("start"))
		w := a.watch("start")
		checkClientIdentity(t, w, f.first)
		begin := time.Now()
		reject(w, 503, "1")
		// Once the first rejection has been observed, replacing the
		// credential must not shortcut the server's Retry-After floor.
		restObservations{}.check(t, addr, w.Host, 3)
		a.publish(t, f.renewed)
		next := a.watch("start")
		checkDelay(t, begin, 930*time.Millisecond, 3*time.Second)
		checkClientIdentity(t, next, f.renewed)
		next.ResponseWriter.(http.Flusher).Flush()
		restObservations{}.checkWithRetries(t, addr, w.Host, 4, restCounts{{"200", w.Host, "GET"}: 1})
		stopManager(a.reconcileAPI, syscall.SIGTERM, next)
		if len(a.output) != 0 {
			t.Fatalf("unexpected watch error: %s", a.output)
		}
	})
	t.Run("ten-extra-handshakes", func(t *testing.T) {
		a, watch := generic(t, flag+"10")
		for range 10 {
			reject(watch(), 599, "0")
		}
		w := watch()
		io.WriteString(w.ResponseWriter, added)
		close(w.done)
		a.finish(false)
		checkClientJSON(t, a.output, added)
	})
	t.Run("exhausted-final-status", func(t *testing.T) {
		a, watch := generic(t, flag+"2 --api-max-retries=3 --status-json")
		reject(watch(), 500, "0")
		reject(watch(), 429, "0")
		reject(watch(), 503, "0")
		a.finish(true)
		checkClientJSON(t, a.output, `{"apiVersion":"v1","kind":"Status","status":"Failure","code":503,"reason":"ServiceUnavailable"}`)
	})
	for name, tc := range map[string]struct {
		flags   string
		code    int
		headers []string
	}{
		"off": {"", 429, []string{"0"}}, "ordinary-option-only": {" --api-max-retries=1", 503, []string{"0"}},
		"expired": {once, 410, []string{"0"}}, "forbidden": {once, 403, []string{"0"}}, "missing": {once, 503, nil},
		"fraction": {once, 429, []string{"0.25"}}, "signed": {once, 503, []string{"+1"}}, "negative": {once, 503, []string{"-1"}},
		"duplicate": {once, 429, []string{"0", "0"}}, "too-large": {once, 503, []string{"61"}},
		"date": {once, 503, []string{"Mon, 02 Jan 2006 15:04:05 GMT"}},
	} {
		t.Run("no-retry-"+name, func(t *testing.T) {
			a, watch := generic(t, tc.flags)
			r := watch()
			for _, h := range tc.headers {
				r.ResponseWriter.Header().Add("Retry-After", h)
			}
			r.reject(tc.code)
			a.finish(true)
		})
	}
	t.Run("ordinary-get-unchanged", func(t *testing.T) {
		a := startRuntime(t, binary, "client", "get "+scope+" --name=kai"+once, false)
		a.discover(discovery, groupDiscovery, people)
		reject(a.get("kai"), 503, "0")
		a.finish(true)
	})
	for _, stage := range []string{"eof", "truncated", "error"} {
		t.Run("opened-"+stage, func(t *testing.T) {
			a, watch := generic(t, once)
			w := watch()
			w.ResponseWriter.Header().Set("Retry-After", "0")
			io.WriteString(w.ResponseWriter, added+"\n")
			w.ResponseWriter.(http.Flusher).Flush()
			switch stage {
			case "error":
				w.sendEvent("ERROR", exchange{}.reject(429).response)
			case "truncated":
				io.WriteString(w.ResponseWriter, `{"type":"MODIFIED","object":`)
			}
			close(w.done)
			a.finish(stage != "eof")
			line, rest, found := bytes.Cut(a.output, []byte{'\n'})
			if !found || bytes.Contains(rest, []byte("ADDED")) {
				t.Fatalf("expected one complete event, got %q", a.output)
			}
			checkClientJSON(t, line, added)
		})
	}
	t.Run("streaming-list-token-and-metrics", func(t *testing.T) {
		t.Parallel()
		const flags = " --api-qps=1 --log-watch-errors --rest-metrics=retries,duration,request-size,response-size,rate-limiter"
		a, _, addr := observedManager(t, binary, streaming+once+flags, false)
		a.discover(discovery, groupDiscovery, people)
		begin := time.Now()
		r := first(a)
		checkDelay(t, begin, 0, 850*time.Millisecond)
		reject(r, 429, "0")
		w := first(a)
		checkDelay(t, begin, 750*time.Millisecond, 3*time.Second)
		want := restObservations{
			{restLatency, "GET"}:  {0},
			{restSent, "GET"}:     {0},
			{restReceived, "GET"}: {len(groupDiscovery)},
			{restLimiter, "GET"}:  {0, 700},
		}
		// The retry has acquired its token but has not received headers.
		want.check(t, addr, w.Host, 2)
		end := bookmark("fresh")
		end["metadata"].(object)["annotations"] = object{"k8s.io/initial-events-end": "true"}
		w.sendEvent("BOOKMARK", end)
		retries := restCounts{{"200", w.Host, "GET"}: 1}
		want.checkWithRetries(t, addr, w.Host, 3, retries)
		close(w.done)
		next := a.watch("fresh")
		next.ResponseWriter.(http.Flusher).Flush()
		want.checkWithRetries(t, addr, w.Host, 4, retries)
		stopManager(a, syscall.SIGTERM, next)
		if len(a.output) != 0 {
			t.Fatalf("internal handshake reported as a watch failure: %s", a.output)
		}
	})
	t.Run("outer-recovery-owns-open-streams", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, manager+once+" --rest-metrics=retries --log-watch-errors", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("start"))
		// Only the exhausted 503 escapes to the reflector. Its next
		// attempt gets one new handshake retry, followed by a valid stream.
		reject(a.watch("start"), 429, "0")
		reject(a.watch("start"), 503, "0")
		reject(a.watch("start"), 500, "0")
		w := a.watch("start")
		w.sendEvent("BOOKMARK", bookmark("progress+/="))
		w.sendEvent("ERROR", exchange{}.reject(429).response)
		close(w.done)
		r := a.watch("progress+/=")
		r.sendEvent("BOOKMARK", bookmark("last"))
		io.WriteString(r.ResponseWriter, `{"type":"ADDED","object":{"metadata":{"resourceVersion":"partial"},`)
		close(r.done)
		last := a.watch("last")
		last.ResponseWriter.(http.Flusher).Flush()
		restObservations{}.checkWithRetries(t, addr, last.Host, 8, restCounts{
			{"503", last.Host, "GET"}: 1, {"200", last.Host, "GET"}: 1,
		})
		stopManager(a, syscall.SIGTERM, last)
		lines := bytes.Split(a.output, []byte{'\n'})
		if len(lines) != 4 || len(lines[3]) != 0 {
			t.Fatalf("expected three reflector failures, got %s", a.output)
		}
		for i, code := range []int{503, 429, 0} {
			data, err := json.Marshal(object{"event": "watch-error", "apiVersion": personVersion, "kind": "Person", "namespace": "dev", "code": code, "action": "retry"})
			if err != nil {
				t.Fatal(err)
			}
			checkClientJSON(t, lines[i], string(data))
		}
	})
	t.Run("transport-error-after-rejection", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, manager+flag+"2 --rest-metrics=retries", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("start"))
		w := a.watch("start")
		w.ResponseWriter.Header().Set("Connection", "close")
		reject(w, 503, "0")
		second := a.watch("start")
		c, _, err := second.ResponseWriter.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatal(err)
		}
		c.Close()
		close(second.done)
		// The transport error ends this handshake. The reflector opens
		// the next stream using a fresh budget and no retry metric.
		last := a.watch("start")
		last.ResponseWriter.(http.Flusher).Flush()
		restObservations{}.checkWithRetries(t, addr, last.Host, 5, restCounts{
			{"<error>", last.Host, "GET"}: 1,
		})
		stopManager(a, syscall.SIGTERM, last)
	})
	t.Run("stop-during-delay", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, manager+once+" --log-watch-errors --rest-metrics=retries", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("start"))
		w := a.watch("start")
		reject(w, 503, "60")
		restObservations{}.check(t, addr, w.Host, 3)
		begin := time.Now()
		stopManager(a, syscall.SIGTERM)
		checkDelay(t, begin, 0, 1500*time.Millisecond)
		if len(a.output) != 0 {
			t.Fatalf("reported a canceled handshake: %s", a.output)
		}
	})
	t.Run("cache-sync-budget", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", streaming+once+" --cache-sync-timeout-ms=450", false)
		a.discover(discovery, groupDiscovery, people)
		r := first(a)
		begin := time.Now()
		reject(r, 429, "60")
		a.failed("controller dev-sync: timed out waiting for cache sync")
		checkDelay(t, begin, 350*time.Millisecond, 1800*time.Millisecond)
	})
	t.Run("streaming-list-shared-deadline", func(t *testing.T) {
		t.Parallel()
		// Leave room for the production ten-second initial-sync fallback
		// and ensure its clock is not restarted by a retry or partial item.
		q := startScriptedTimeout(t, binary, 30*time.Second, func(s *httptest.Server) ([]string, []string) {
			s.Start()
			return append([]string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:")}, strings.Fields(streaming+once)...), nil
		})
		a := &reconcileAPI{queueAPI: q}
		a.discover(discovery, groupDiscovery, people)
		initial := first(a)
		begin := time.Now()
		reject(initial, 429, "3")
		w := first(a)
		checkDelay(t, begin, 2900*time.Millisecond, 4*time.Second)
		w.sendEvent("ADDED", repairTarget("dev"))
		select {
		case <-w.Context().Done():
			checkDelay(t, begin, 9*time.Second, 12*time.Second)
		case <-a.exited:
			t.Fatalf("exited instead of falling back: %s", a.output)
		case <-time.After(14 * time.Second):
			t.Fatal("retry bypassed the streaming-list deadline")
		}
		a.page("").ok(personList("complete"))
		stopManager(a, syscall.SIGTERM, a.watch("complete"))
	})
	t.Run("streaming-list-tls-handshake-deadline", func(t *testing.T) {
		t.Parallel()
		cert, ca := clientChain(t, "127.0.0.1")
		token := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(token, []byte(fixtureSecret), 0600); err != nil {
			t.Fatal(err)
		}
		var pause atomic.Bool
		entered, release := make(chan struct{}), make(chan struct{})
		q := startScriptedTimeout(t, binary, 30*time.Second, func(s *httptest.Server) ([]string, []string) {
			s.Config.ErrorLog = log.New(io.Discard, "", 0)
			s.TLS = &tls.Config{
				MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert},
				GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
					if pause.CompareAndSwap(true, false) {
						close(entered)
						<-release
					}
					return nil, nil
				},
			}
			s.StartTLS()
			args := append([]string{"manager", s.URL}, strings.Fields(streaming+once)...)
			return append(args, ca, "--token-file="+token), nil
		})
		t.Cleanup(func() { close(release) })
		a := &reconcileAPI{queueAPI: q, token: fixtureSecret}
		a.discover(discovery, groupDiscovery, people)
		initial := first(a)
		// Force fresh TLS on the retry. Only its handshake is stalled,
		// leaving the fallback LIST free to dial a new connection.
		initial.ResponseWriter.Header().Set("Connection", "close")
		pause.Store(true)
		begin := time.Now()
		reject(initial, 429, "3")
		select {
		case <-entered:
			checkDelay(t, begin, 2900*time.Millisecond, 5*time.Second)
		case <-a.exited:
			t.Fatalf("exited instead of retrying: %s", a.output)
		case <-time.After(5 * time.Second):
			t.Fatal("retry did not begin its TLS handshake")
		}
		select {
		case next := <-a.requests:
			checkDelay(t, begin, 9*time.Second, 12*time.Second)
			if next.Method != "GET" || next.URL.Path != people {
				t.Fatalf("expected fallback LIST, got %s %s", next.Method, next.URL)
			}
			a.checkRequest(next, url.Values{"labelSelector": {label + "=true"}})
			next.ok(personList("complete"))
		case <-a.exited:
			t.Fatalf("exited instead of falling back: %s", a.output)
		case <-time.After(14 * time.Second):
			t.Fatal("TLS handshake prevented fallback")
		}
		stopManager(a, syscall.SIGTERM, a.watch("complete"))
	})
	for name, value := range map[string]string{
		"empty": "", "zero": "0", "negative": "-1", "signed": "+1", "fraction": "1.0", "above-max": "11", "overflow": "18446744073709551616", "duplicate": "2" + once,
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", manager+flag+value, false).finish(true)
			startRuntime(t, binary, "client", client+flag+value, false).finish(true)
		})
	}
}
