package conformance

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

const probeFlag = "--health-probe-bind-address="

func loopback(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// Pick a free probe port after the API fixture has bound its own listener.
func probedManager(t *testing.T, binary, args string) (*reconcileAPI, string) {
	t.Helper()
	var address string
	q := startScripted(t, binary, func(s *httptest.Server) []string {
		s.Start()
		l := loopback(t)
		address = l.Addr().String()
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		return append([]string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), probeFlag + address}, strings.Fields(args)...)
	})
	return &reconcileAPI{queueAPI: q}, address
}

func checkProbe(t *testing.T, address, method, path string, status int) {
	t.Helper()
	client := http.Client{
		Transport:     &http.Transport{DisableKeepAlives: true},
		Timeout:       2 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	req, err := http.NewRequestWithContext(t.Context(), method, "http://"+address+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != status {
		t.Fatalf("%s %s returned %d, want %d", method, path, resp.StatusCode, status)
	}
}

func stopManager(a *reconcileAPI, signal os.Signal, held ...request) {
	a.t.Helper()
	if err := a.cmd.Process.Signal(signal); err != nil {
		a.t.Fatal(err)
	}
	a.finish(false)
	for _, r := range held {
		disconnected(a.t, r)
	}
}

func TestManagerLifecycle(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	t.Run("readiness", func(t *testing.T) {
		a, address := probedManager(t, binary, devController+" "+prodController+" --watch")
		check := func(ready int) {
			t.Helper()
			checkProbe(t, address, "GET", "/healthz", 200)
			checkProbe(t, address, "GET", "/readyz", ready)
		}
		setup := a.expect("GET", discovery, nil)
		check(503)
		checkProbe(t, address, "GET", "/unknown", 404)
		checkProbe(t, address, "POST", "/readyz", 405)
		io.WriteString(setup.ResponseWriter, groupDiscovery)
		close(setup.done)
		a.root = people
		b := *a
		b.discover(discovery, groupDiscovery, prodPeople)
		left, right := managerLists(a, &b)
		left.ok(personList("1"))
		first := a.watch("1")
		check(503) // One controller is still listing.
		page := personList("4")
		page["metadata"].(object)["continue"] = "next"
		right.ok(page)
		last := b.page("next")
		check(503)
		item := personObject("kai", "3", object{"message": "prod"}, nil)
		item["metadata"].(object)["namespace"] = "prod"
		last.ok(personList("4", item))
		held := b.get("kai")
		check(200) // Full snapshot available before initial work drains.
		held.reject(404)
		second := b.watch("4")
		second.ResponseWriter.(http.Flusher).Flush()
		close(first.done)
		resumed := a.watch("1")
		check(200) // Clean EOF retained the snapshot.
		resumed.sendEvent("ERROR", exchange{}.reject(410).response)
		close(resumed.done)
		relist := a.page("")
		check(503)
		relist.ok(personList("5"))
		replaced := a.watch("5")
		replaced.ResponseWriter.(http.Flusher).Flush()
		check(200)
		stopManager(a, syscall.SIGTERM, second, replaced)
	})
	t.Run("interrupt-discovery", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", devController, false)
		held := a.expect("GET", discovery, nil)
		stopManager(a, os.Interrupt, held)
	})
	t.Run("terminate-list", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", devController+" "+probeFlag+"0", false)
		a.discover(discovery, groupDiscovery, people)
		held := a.page("")
		stopManager(a, syscall.SIGTERM, held)
	})
	t.Run("interrupt-worker", func(t *testing.T) {
		a, address := probedManager(t, binary, devController)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("2", personObject("kai", "1", object{}, nil)))
		held := a.get("kai")
		checkProbe(t, address, "GET", "/readyz", 200)
		stopManager(a, os.Interrupt, held)
	})
	t.Run("terminate-patch", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", devController+" --cache", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("2", personObject("kai", "1", object{"message": "pending"}, nil)))
		held := a.patch("kai", "1", object{key: "pending"})
		stopManager(a, syscall.SIGTERM, held)
	})
	t.Run("interrupt-idle-tls-watch", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", devController+" --watch", true)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("2"))
		stream := a.watch("2")
		stream.sendEvent("ADDED", personObject("kai", "3", object{}, nil))
		a.get("kai").reject(404)
		stopManager(a, os.Interrupt, stream)
	})
	t.Run("terminate-delayed-retry", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", devController+" --workers=1", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("3", personObject("kai", "1", object{}, nil), personObject("other", "2", object{}, nil)))
		r := a.get("kai")
		r.ResponseWriter.Header().Set("Retry-After", "30")
		r.reject(429)
		a.get("other").reject(404)
		// Let the last immediate job finish. Only a delayed retry should remain.
		select {
		case call := <-a.requests:
			t.Fatalf("unexpected request %s", call.URL)
		case <-a.exited:
			t.Fatalf("manager exited before signal: %s", a.output)
		case <-time.After(150 * time.Millisecond):
		}
		stopManager(a, syscall.SIGTERM)
	})
	for _, mode := range []string{"one-shot", "fatal"} {
		t.Run(mode, func(t *testing.T) {
			a, address := probedManager(t, binary, devController)
			a.discover(discovery, groupDiscovery, people)
			held := a.page("")
			checkProbe(t, address, "GET", "/readyz", 503)
			if mode == "fatal" {
				held.reject(403)
				a.failed("dev-sync", "403", "Forbidden")
			} else {
				held.ok(personList("1"))
				a.finish(false)
			}
		})
	}
	t.Run("bind-conflict", func(t *testing.T) {
		l := loopback(t)
		defer l.Close()
		startRuntime(t, binary, "manager", devController+" "+probeFlag+l.Addr().String(), false).finish(true)
	})
	for name, value := range map[string]string{
		"empty": "", "wildcard": "0.0.0.0:8080", "overflow": "127.0.0.1:65536",
		"missing-port": "127.0.0.1", "zero-port": "127.0.0.1:0", "duplicate": "0 " + probeFlag + "0",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+" "+probeFlag+value, false).finish(true)
		})
	}
}
