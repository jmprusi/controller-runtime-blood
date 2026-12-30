package conformance

import (
	"io"
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"
)

func TestManagerWebhooks(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	config, cert, key := webhookCert(t)
	l := loopback(t)
	w := webhook{l.Addr().String(), config, &http.Client{
		Transport:     &http.Transport{TLSClientConfig: config, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       3 * time.Second,
	}}
	l.Close()
	address := " --webhook-bind-address=" + w.address
	flags := address + " " + cert + " " + key + " --tls-reload-ms=100"
	start := func(t *testing.T, args string) *reconcileAPI {
		t.Helper()
		return startRuntime(t, binary, "manager", args, false)
	}
	t.Run("shared-discovery-and-signal", func(t *testing.T) {
		const mixed = "--controller=writer,lab.example/v1,Greeting,dev,greeting --controller=reader,lab.example/v1,Greeting,dev,requests"
		a := start(t, mixed+sharedFlags+flags)
		first := a.expect("GET", discovery, nil)
		w.checkReviews(t)
		io.WriteString(first.ResponseWriter, greetingDiscovery)
		close(first.done)
		a.discover(discovery, greetingDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		r := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}})["roots"]
		// Deletion schedules only the keyed reader, leaving a single held
		// worker while another TLS client sends an incomplete review.
		r.sendEvent("DELETED", greeting("gone", "1", nil))
		held := a.get("gone")
		slow := w.partial(t)
		defer slow.Close()
		w.checkReviews(t)
		stopManager(a, syscall.SIGTERM, r, held)
		w.checkClosed(t, slow)
	})
	t.Run("monitor-failure", func(t *testing.T) {
		const monitor = " --monitor-object=guard,all,v1,ConfigMap,dev,required,0"
		a := start(t, devController+" --watch"+monitor+flags)
		a.discover(discovery, groupDiscovery, people)
		lookup, list := a.receive("GET", "discovery or list"), a.receive("GET", "discovery or list")
		if lookup.URL.Path == people {
			lookup, list = list, lookup
		}
		if lookup.Method != "GET" || lookup.URL.Path != "/api/v1" || list.Method != "GET" || list.URL.Path != people {
			t.Fatalf("unexpected requests %s and %s", lookup.URL, list.URL)
		}
		a.checkRequest(lookup, nil)
		a.checkRequest(list, url.Values{"labelSelector": {label + "=true"}})
		list.ok(personList("roots"))
		stream := a.watch("roots")
		stream.ResponseWriter.(http.Flusher).Flush()
		io.WriteString(lookup.ResponseWriter, coreDiscovery)
		close(lookup.done)
		read := a.expect("GET", configsPath+"/required", nil)
		slow := w.partial(t)
		defer slow.Close()
		w.checkReviews(t)
		read.reject(403)
		a.failed("guard", "403")
		disconnected(t, stream)
		w.checkClosed(t, slow)
	})
	for mode, opts := range map[string]string{
		"one-shot": flags, "missing-key": " --watch" + address + " " + cert,
		"duplicate-bind": " --watch" + flags + address, "reload-alone": " --watch --tls-reload-ms=100",
		"metrics-collision": " --watch" + flags + " --metrics-bind-address=" + w.address,
	} {
		t.Run("invalid-"+mode, func(t *testing.T) { start(t, devController+opts).finish(true) })
	}
}
