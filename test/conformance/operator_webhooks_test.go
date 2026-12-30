package conformance

import (
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"
)

func (w webhook) checkReviews(t *testing.T) {
	t.Helper()
	if health := w.send(t, "GET", "/healthz", "", nil, "", 200); strings.TrimSpace(string(health)) != "ok" {
		t.Fatalf("healthz %q", health)
	}
	p := greeting("kai", "1", "hello")
	response := w.review(t, validatePath, admissionRequest("CREATE", p))
	if response["allowed"] != true {
		t.Fatalf("admission failed: %v", response)
	}
	reply := w.review(t, convertPath, object{"uid": "convert-active", "desiredAPIVersion": betaVersion, "objects": []object{p}})
	result, _ := reply["result"].(object)
	if result["status"] != "Success" {
		t.Fatalf("conversion failed: %v", reply)
	}
	p["apiVersion"], p["spec"] = betaVersion, object{"text": "hello"}
	checkClientJSON(t, webhookJSON(t, reply["convertedObjects"]), string(webhookJSON(t, []object{p})))
}

func (w webhook) checkClosed(t *testing.T, sockets ...net.Conn) {
	t.Helper()
	for _, c := range sockets {
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		var b [512]byte
		if n, err := c.Read(b[:]); n != 0 || err == nil {
			t.Fatalf("%T still served data after shutdown: %q %v", c, b[:n], err)
		} else if e, ok := err.(net.Error); ok && e.Timeout() {
			t.Fatal("webhook socket still open")
		}
	}
	if c, err := net.DialTimeout("tcp", w.address, time.Second); err == nil {
		c.Close()
		t.Fatal("webhook still accepting connections")
	}
}

func TestOperatorWebhooks(t *testing.T) {
	binary := clientBinary(t)
	const (
		bind      = "--webhook-bind-address="
		discovery = "/apis/lab.example/v1"
	)
	config, cert, key := webhookCert(t)
	_, _, wrongKey := webhookCert(t)
	client := &http.Client{
		Transport:     &http.Transport{TLSClientConfig: config, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       3 * time.Second,
	}
	free := func(t *testing.T) string {
		t.Helper()
		l := loopback(t)
		addr := l.Addr().String()
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		return addr
	}
	start := func(t *testing.T, extra string) (*reconcileAPI, webhook) {
		t.Helper()
		w := webhook{free(t), config, client}
		flags := "dev --watch " + bind + w.address + " " + cert + " " + key + extra
		a := startRuntime(t, binary, "operator", flags, false)
		return a, w
	}
	watches := func(a *reconcileAPI) map[string]request {
		a.t.Helper()
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		return a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "items": {configsPath, false}})
	}
	t.Run("discovery-reconciliation-and-shutdown", func(t *testing.T) {
		a, w := start(t, "")
		page := a.expect("GET", discovery, nil)
		w.checkReviews(t)
		io.WriteString(page.ResponseWriter, greetingDiscovery)
		close(page.done)
		streams := watches(a)
		streams["roots"].sendEvent("ADDED", greeting("kai", "1", nil))
		held := operatorMutation(a, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": "1"}, "status": greetingStatus(3, "InvalidSpec")})
		raw, err := net.DialTimeout("tcp", w.address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer raw.Close()
		slow := w.partial(t)
		defer slow.Close()
		w.checkReviews(t)
		start := time.Now()
		stopManager(a, syscall.SIGTERM, streams["roots"], streams["items"], held)
		checkDelay(t, start, 0, 2*time.Second)
		w.checkClosed(t, raw, slow)
	})
	t.Run("standby", func(t *testing.T) {
		a, w := start(t, strings.TrimPrefix(electionArgs, devController+" --watch")+" --retry-period=8")
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		peer := existingLease("v1", "replica-b", oldTime)
		peer["spec"].(object)["leaseDurationSeconds"] = 15
		a.leaseGet().ok(peer)
		w.checkReviews(t)
		stopManager(a, syscall.SIGTERM)
		w.checkClosed(t)
	})
	for _, stage := range []string{"discovery", "watch"} {
		t.Run("fatal-"+stage, func(t *testing.T) {
			a, w := start(t, "")
			var fail, sibling request
			if stage == "discovery" {
				fail = a.expect("GET", discovery, nil)
			} else {
				a.discover(discovery, greetingDiscovery, greetings)
				s := watches(a)
				fail, sibling = s["roots"], s["items"]
			}
			slow := w.partial(t)
			defer slow.Close()
			w.checkReviews(t)
			if stage == "discovery" {
				fail.reject(403)
			} else {
				fail.sendEvent("ERROR", exchange{}.reject(403).response)
				close(fail.done)
			}
			a.failed("403")
			if stage == "watch" {
				disconnected(t, sibling)
			}
			w.checkClosed(t, slow)
		})
	}
	occupied := loopback(t)
	defer occupied.Close()
	address := free(t)
	listen := bind + address
	full := listen + " " + cert + " " + key
	for name, flags := range map[string]string{
		"missing-key": listen + " " + cert, "missing-cert": listen + " " + key, "missing-bind": cert + " " + key,
		"duplicate-key": full + " " + key, "duplicate-cert": full + " " + cert, "duplicate-bind": full + " " + listen,
		"invalid-pair": listen + " " + cert + " " + wrongKey, "zero": bind + "127.0.0.1:0 " + cert + " " + key,
		"public": bind + "0.0.0.0:8443 " + cert + " " + key, "occupied": bind + occupied.Addr().String() + " " + cert + " " + key,
		"metrics-collision": full + " --metrics-bind-address=" + address, "probe-collision": full + " " + probeFlag + address,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "operator", "dev --watch "+flags, false).finish(true) })
	}
	t.Run("invalid-once", func(t *testing.T) { startRuntime(t, binary, "operator", "dev "+full, false).finish(true) })
}
