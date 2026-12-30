package conformance

import (
	"io"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Aggregate status lines, warnings, and the final line follow the plain
// text response of controller-runtime v0.25.3 pkg/healthz.
func TestProbeCompat(t *testing.T) {
	binary := clientBinary(t)
	const (
		opt          = " --probe-compat"
		discovery    = "/apis/lab.example/v1"
		manager      = devController + " --watch" + opt
		passed       = "healthz check passed\n"
		failed       = "healthz check failed\n"
		warning      = "warn: some health checks cannot be excluded: no matches for "
		blocked      = "[-]cache-sync failed: reason withheld\n"
		namedFailure = "internal server error: check failed\n"
		ping         = "[+]ping ok\n"
	)
	response := func(t *testing.T, address, path string, code int, want string) {
		t.Helper()
		c := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		res, err := c.Get("http://" + address + path)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		// Upstream writes a bare ok for each successful named check.
		// Aggregate probes and named failures explicitly set nosniff.
		route, _, _ := strings.Cut(path, "?")
		namedOK := code == 200 && strings.Contains(strings.Trim(route, "/"), "/")
		headerOK := res.Header.Get("X-Content-Type-Options") == "nosniff"
		if namedOK {
			headerOK = len(res.Header.Values("X-Content-Type-Options")) == 0
		}
		if res.Header.Get("Content-Type") != "text/plain; charset=utf-8" || !headerOK {
			t.Fatalf("%s: wrong probe headers %v", path, res.Header)
		}
		raw, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != code || string(raw) != want {
			t.Fatalf("%s: got %d %q (%v), want %d %q", path, res.StatusCode, raw, err, code, want)
		}
	}
	t.Run("default-ping", func(t *testing.T) {
		a, addr := probedManager(t, binary, manager)
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		response(t, addr, "/healthz", 200, "ok")
		response(t, addr, "/healthz/?verbose=no", 200, ping+passed)
		response(t, addr, "/healthz?verbose&exclude=ping", 200, ping+warning+"\"ping\"\n"+passed)
		response(t, addr, "/readyz", 500, blocked+ping+failed)
		response(t, addr, "/readyz?exclude=cache-sync", 500, blocked+ping+warning+"\"cache-sync\"\n"+failed)
		response(t, addr, "/healthz/ping/", 200, "ok")
		response(t, addr, "/readyz/ping?verbose&exclude=ping", 200, "ok")
		checkProbe(t, addr, "GET", "/readyz/cache-sync", 404)
		page.ok(personList("sync"))
		w := a.watch("sync")
		response(t, addr, "/readyz/", 200, "ok")
		response(t, addr, "/readyz?verbose", 200, ping+passed)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("aggregate-and-individual", func(t *testing.T) {
		const flags = " --health-check=z,controller,dev-sync --health-check=a,ping --health-check=middle,cache --ready-check=ok,ping --ready-check=done,reconciled,dev-sync"
		a, addr, metrics := observedManager(t, binary, manager+flags, false)
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		const sorted = "[+]a ok\n[-]middle failed: reason withheld\n[-]z failed: reason withheld\n"
		response(t, addr, "/healthz", 500, sorted+failed)
		response(t, addr, "/healthz?exclude=z&exclude=z&exclude=zzz&exclude=aaa&exclude=zzz", 500,
			"[+]a ok\n[-]middle failed: reason withheld\n[+]z excluded: ok\n"+warning+"\"aaa\",\"zzz\"\n"+failed)
		response(t, addr, "/healthz?exclude=z&exclude=middle", 200, "ok")
		response(t, addr, "/healthz?%76erbose=1&exclude=%7A&exclude=middle&exclude=unknown", 200,
			"[+]a ok\n[+]middle excluded: ok\n[+]z excluded: ok\n"+warning+"\"unknown\"\n"+passed)
		response(t, addr, "/readyz?exclude=done", 500, blocked+"[+]done excluded: ok\n[+]ok ok\n"+failed)
		response(t, addr, "/healthz/z/?exclude=z", 500, namedFailure)
		response(t, addr, "/healthz/a", 200, "ok")
		response(t, addr, "/readyz/ok", 200, "ok")
		response(t, addr, "/readyz/done?verbose", 500, namedFailure)
		for _, p := range []string{"/healthz/ping", "/healthz/missing", "/healthz/a/extra", "/readyz/a"} {
			checkProbe(t, addr, "GET", p, 404)
		}
		// The pinned healthz handler runs checks independently of the method.
		// GET-only behavior remains covered by TestManagerChecks without compat.
		probeMethod(t, addr, "POST", "/healthz/a", 200, "ok", true)
		checkProbe(t, metrics, "GET", "/healthz/a", 404)
		page.ok(personList("root", ownerRoot("kai")))
		held := a.get("kai")
		response(t, addr, "/healthz?verbose", 200, "[+]a ok\n[+]middle ok\n[+]z ok\n"+passed)
		response(t, addr, "/readyz", 500, "[-]done failed: reason withheld\n[+]ok ok\n"+failed)
		response(t, addr, "/readyz?exclude=done", 200, "ok")
		held.reject(404)
		w := a.watch("root")
		response(t, addr, "/readyz?verbose=false", 200, "[+]done ok\n[+]ok ok\n"+passed)
		w.sendEvent("ERROR", exchange{}.reject(410).response)
		close(w.done)
		relist := a.page("")
		response(t, addr, "/readyz", 500, blocked+"[+]done ok\n[+]ok ok\n"+failed)
		stopManager(a, syscall.SIGTERM, relist)
	})
	t.Run("safe-unknown-exclusions", func(t *testing.T) {
		a, addr := probedManager(t, binary, manager+" --health-check=echo,ping")
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		const ok = "[+]echo ok\n"
		response(t, addr, "/healthz?verbose&exclude=&exclude=echo,other&exclude=bad+name", 200,
			ok+warning+"\"\",\"bad name\",\"echo,other\"\n"+passed)
		response(t, addr, "/healthz?verbose&exclude=a%22b&exclude=b%5Cc", 200,
			ok+warning+"\"a\\\"b\",\"b\\\\c\"\n"+passed)
		for _, bad := range []string{"private%0Adata", "zero%00byte", "%C3%A9", "%GG", strings.Repeat("x", 254)} {
			response(t, addr, "/healthz?verbose&exclude="+bad, 200, ok+passed)
		}
		stopManager(a, syscall.SIGTERM, page)
	})
	t.Run("operator-gate", func(t *testing.T) {
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := startRuntime(t, binary, "operator", "dev --watch"+opt+" "+probeFlag+addr+" --ready-check=cache-sync,ping", false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		held := a.expect("GET", configsPath, nil)
		response(t, addr, "/readyz?exclude=cache-sync", 500, blocked+"[+]cache-sync excluded: ok\n"+failed)
		held.ok(snapshot("deps").response)
		s := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "deps": {configsPath, false}})
		// Shared watches can connect before the dispatcher publishes its
		// ready state. Hold its first callback to observe the synced cache.
		s["roots"].sendEvent("ADDED", greeting("kai", "5", "hello", greetingFinalizer))
		active := a.expect("GET", configsPath+"/kai", nil)
		response(t, addr, "/readyz?verbose", 200, "[+]cache-sync ok\n"+passed)
		stopManager(a, syscall.SIGTERM, s["roots"], s["deps"], active)
	})
	t.Run("without-listener", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", manager, false)
		a.discover(discovery, groupDiscovery, people)
		stopManager(a, syscall.SIGTERM, a.page(""))
	})
	for mode, flags := range map[string]string{"assigned": manager + "=true", "duplicate": manager + opt} {
		t.Run("invalid-"+mode, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
