package conformance

import (
	"io"
	"net/http"
	"syscall"
	"testing"
	"time"
)

func probeBody(t *testing.T, address, path string, status int, want string) {
	t.Helper()
	c := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := c.Get("http://" + address + path)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != status || string(body) != want {
		t.Fatalf("%s returned %d %q (%v), want %d %q", path, response.StatusCode, body, err, status, want)
	}
}

func TestManagerChecks(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	t.Run("independent-checks", func(t *testing.T) {
		const checks = " --health-check=z,controller,dev-sync --health-check=up,ping --health-check=all,cache --health-check=main,leader" +
			" --ready-check=up,reconciled,dev-sync --ready-check=dev,controller,dev-sync"
		a, probes, metrics := observedManager(t, binary, devController+" "+prodController+" --watch --isolate-errors"+checks, false)
		get := func(path string, code int, body string) { t.Helper(); probeBody(t, probes, path, code, body) }
		initial := a.expect("GET", discovery, nil)
		get("/healthz?verbose", 503, "[-]z failed\n[+]up ok\n[-]all failed\n[+]main ok\nnot healthy\n")
		get("/healthz/up", 200, "ok\n")
		get("/readyz/up", 503, "not ready\n")
		get("/healthz/z", 503, "not healthy\n")
		get("/readyz?verbose", 503, "[-]up failed\n[-]dev failed\nnot ready\n")
		for _, path := range []string{"/healthz/missing", "/healthz/up/extra", "/readyz/all", "/readyz/", "/healthz/up%2Fmore"} {
			checkProbe(t, probes, "GET", path, 404)
		}
		checkProbe(t, probes, "POST", "/healthz/up", 405)
		checkProbe(t, metrics, "GET", "/healthz/up", 404)
		checkProbe(t, metrics, "GET", "/readyz/dev", 404)
		io.WriteString(initial.ResponseWriter, groupDiscovery)
		close(initial.done)
		a.root = people
		b := scopedPeople(a, "prod")
		b.discover(discovery, groupDiscovery, prodPeople)
		dev, prod := managerLists(a, b)
		dev.ok(personList("dev", ownerRoot("failed"), ownerRoot("ok")))
		a.get("failed").reject(403)
		held := a.get("ok")
		get("/healthz/z", 200, "ok\n")
		get("/readyz/dev", 200, "ok\n")
		get("/readyz/up", 503, "not ready\n")
		held.ok(ownerRoot("ok"))
		left := a.watch("dev")
		get("/readyz/up?verbose", 200, "ok\n")
		// All registered readiness checks now pass, but prod is still listing.
		get("/readyz?verbose", 503, "[+]up ok\n[+]dev ok\nnot ready\n")
		get("/healthz", 503, "not healthy\n")
		prod.ok(personList("prod"))
		right := b.watch("prod")
		get("/readyz", 200, "ok\n")
		get("/healthz?other=y&verbose=1", 200, "[+]z ok\n[+]up ok\n[+]all ok\n[+]main ok\nok\n")
		left.sendEvent("ERROR", exchange{}.reject(410).response)
		close(left.done)
		relist := a.page("")
		get("/readyz?verbose", 503, "[+]up ok\n[-]dev failed\nnot ready\n")
		get("/healthz/all", 503, "not healthy\n")
		relist.ok(personList("fresh"))
		resumed := a.watch("fresh")
		get("/readyz", 200, "ok\n")
		stopManager(a, syscall.SIGTERM, resumed, right)
	})
	t.Run("dynamic-source", func(t *testing.T) {
		a, address := probedManager(t, binary, devController+sharedFlags+watchValueFlag+" --health-check=cache,cache --ready-check=static,controller,dev-sync")
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("root"))
		roots := a.watch("root")
		probeBody(t, address, "/healthz/cache", 200, "ok\n")
		p := indexedPerson("kai", "1", "site")
		roots.sendEvent("ADDED", p)
		a.discover("/api/v1", coreDiscovery, people)
		pending := a.expect("GET", configsPath, nil)
		probeBody(t, address, "/healthz/cache", 503, "not healthy\n")
		probeBody(t, address, "/readyz/static", 200, "ok\n")
		probeBody(t, address, "/readyz?verbose", 503, "[+]static ok\nnot ready\n")
		pending.ok(snapshot("config", dynamicConfig("site", "2", "latest")).response)
		stream := dynamicSynced(a, configsPath, "config", p)
		a.patch("kai", "1", object{key: "latest"}).ok(p)
		probeBody(t, address, "/readyz", 200, "ok\n")
		probeBody(t, address, "/healthz/cache", 200, "ok\n")
		stopManager(a, syscall.SIGTERM, roots, stream)
	})
	t.Run("leadership", func(t *testing.T) {
		a, address := probedManager(t, binary, electionArgs+" --health-check=primary,leader --ready-check=primary,leader")
		a.discover(discovery, groupDiscovery, people)
		lease := a.leaseGet()
		probeBody(t, address, "/healthz/primary", 503, "not healthy\n")
		probeBody(t, address, "/readyz/primary", 503, "not ready\n")
		lease.reject(404)
		create, record := a.leaseWrite("", "v1", 15, 0, "")
		create.reply(exchange{status: 201, response: record})
		page := a.page("")
		probeBody(t, address, "/healthz", 200, "ok\n")
		probeBody(t, address, "/readyz/primary", 200, "ok\n")
		probeBody(t, address, "/readyz?verbose", 503, "[+]primary ok\nnot ready\n")
		stopManager(a, syscall.SIGTERM, page)
	})
	t.Run("no-checks", func(t *testing.T) {
		a, address := probedManager(t, binary, devController+" --watch")
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		probeBody(t, address, "/healthz?verbose", 200, "ok\n")
		probeBody(t, address, "/readyz?verbose", 503, "not ready\n")
		page.ok(personList("roots"))
		s := a.watch("roots")
		probeBody(t, address, "/readyz?verbose", 200, "ok\n")
		stopManager(a, syscall.SIGTERM, s)
	})
	for name, flags := range map[string]string{
		"empty": "--health-check=,ping", "malformed": "--ready-check=bad.name,ping", "uppercase": "--health-check=Health,ping",
		"unknown": "--ready-check=check,missing", "missing-check": "--health-check=check", "extra": "--health-check=check,ping,extra",
		"missing-controller": "--ready-check=check,controller", "missing-reconciled": "--health-check=check,reconciled",
		"unknown-controller": "--ready-check=check,controller,unknown", "unknown-reconciled": "--health-check=check,reconciled,unknown",
		"duplicate-health": "--health-check=same,ping --health-check=same,cache", "duplicate-ready": "--ready-check=same,ping --ready-check=same,leader",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", devController+" "+flags, false).finish(true) })
	}
}
