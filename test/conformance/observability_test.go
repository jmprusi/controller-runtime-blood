package conformance

import (
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

const metricsFlag = "--metrics-bind-address="

type sampleKey struct{ name, controller, result string }
type controllerSamples struct {
	ready, active, success, errors, retries, patches, sent, failed float64
}

func scrapeManager(t *testing.T, address string) map[sampleKey]float64 {
	t.Helper()
	client := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Get("http://" + address + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	media, params, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != 200 || err != nil || media != "text/plain" || params["version"] != "0.0.4" {
		t.Fatalf("unexpected metrics response %s, Content-Type %q", resp.Status, resp.Header.Get("Content-Type"))
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	values := map[sampleKey]float64{}
	for name, f := range families {
		if !strings.HasPrefix(name, "mirror_") {
			continue
		}
		counter := strings.HasSuffix(name, "_total")
		want := "GAUGE"
		if counter {
			want = "COUNTER"
		}
		if f.GetHelp() == "" || f.GetType().String() != want {
			t.Fatalf("missing HELP or incorrect TYPE for %s", name)
		}
		for _, m := range f.Metric {
			k := sampleKey{name: name}
			for _, l := range m.Label {
				switch l.GetName() {
				case "controller":
					k.controller = l.GetValue()
				case "result":
					k.result = l.GetValue()
				default:
					t.Fatalf("unbounded label %q on %s", l.GetName(), name)
				}
				if l.GetValue() == "" {
					t.Fatalf("empty label on %s", name)
				}
			}
			if _, dup := values[k]; dup {
				t.Fatalf("duplicate metric %+v", k)
			}
			if counter {
				values[k] = m.GetCounter().GetValue()
			} else {
				values[k] = m.GetGauge().GetValue()
			}
		}
	}
	return values
}

// Each assertion checks the complete set of series, including zero values.
// An asynchronous sender or worker may still be recording its completion.
func managerMetrics(t *testing.T, address string, leader float64, controllers map[string]controllerSamples) {
	t.Helper()
	want := map[sampleKey]float64{{"mirror_manager_leader", "", ""}: leader}
	for c, v := range controllers {
		want[sampleKey{"mirror_controller_ready", c, ""}] = v.ready
		want[sampleKey{"mirror_active_workers", c, ""}] = v.active
		want[sampleKey{"mirror_reconcile_total", c, "success"}] = v.success
		want[sampleKey{"mirror_reconcile_total", c, "error"}] = v.errors
		want[sampleKey{"mirror_retries_total", c, ""}] = v.retries
		want[sampleKey{"mirror_patches_total", c, ""}] = v.patches
		want[sampleKey{"mirror_events_total", c, "sent"}] = v.sent
		want[sampleKey{"mirror_events_total", c, "failed"}] = v.failed
		want[sampleKey{"mirror_events_total", c, "dropped"}] = 0
	}
	until := time.Now().Add(time.Second)
	for {
		got := scrapeManager(t, address)
		if reflect.DeepEqual(got, want) {
			return
		}
		if time.Now().After(until) {
			t.Fatalf("manager metrics %v, want %v", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Reserve distinct ports before launching either listener.
func observedManager(t *testing.T, binary, args string, shared bool) (*reconcileAPI, string, string) {
	t.Helper()
	var probes, metrics string
	q := startScripted(t, binary, func(s *httptest.Server) []string {
		s.Start()
		p := loopback(t)
		defer p.Close()
		probes = p.Addr().String()
		metrics = probes
		if !shared {
			m := loopback(t)
			defer m.Close()
			metrics = m.Addr().String()
		}
		return append([]string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), probeFlag + probes, metricsFlag + metrics}, strings.Fields(args)...)
	})
	return &reconcileAPI{queueAPI: q}, probes, metrics
}

const privateMessage = "private-config-value"

func repairTarget(ns string) object {
	cm := personObject("kai", "2", object{"message": privateMessage}, object{"unmanaged": "keep"})
	meta := cm["metadata"].(object)
	meta["uid"], meta["namespace"] = "f06bdb43-82d0-4612-96de-7da19e733825", ns
	return cm
}

func (a *reconcileAPI) expectEvent(registration, instance string, before object) request {
	a.t.Helper()
	return a.expectEventDetails(registration, instance, before, object{"type": "Normal", "action": "Patch", "reason": "Reconciled"})
}

func (a *reconcileAPI) expectEventDetails(registration, instance string, before, details object) request {
	a.t.Helper()
	meta := before["metadata"].(object)
	ns, _ := meta["namespace"].(string)
	want := object{"apiVersion": before["apiVersion"], "kind": before["kind"], "name": meta["name"], "resourceVersion": meta["resourceVersion"], "uid": meta["uid"]}
	if ns != "" {
		want["namespace"] = ns
	} else {
		ns = "default"
	}
	r := a.expect("POST", "/apis/events.k8s.io/v1/namespaces/"+ns+"/events", nil)
	if r.Request.Header.Get("Content-Type") != "application/json" {
		a.t.Fatal("expected JSON Event")
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		a.t.Fatal(err)
	}
	if strings.Contains(string(body), privateMessage) || (a.token != "" && strings.Contains(string(body), a.token)) {
		a.t.Fatal("Event leaked managed data or credentials")
	}
	var ev object
	if err := json.Unmarshal(body, &ev); err != nil {
		a.t.Fatal(err)
	}
	fields := object{"apiVersion": "events.k8s.io/v1", "kind": "Event", "reportingController": "mirror.blood.dev/" + registration, "reportingInstance": instance, "regarding": want}
	for k, v := range details {
		fields[k] = v
	}
	for key, value := range fields {
		if !reflect.DeepEqual(ev[key], value) {
			a.t.Fatalf("Event %s = %v, want %v", key, ev[key], value)
		}
	}
	eventMeta, _ := ev["metadata"].(object)
	if eventMeta["namespace"] != ns || eventMeta["generateName"] != registration+"-" {
		a.t.Fatalf("wrong Event metadata %v", eventMeta)
	}
	s, _ := ev["eventTime"].(string)
	stamp, err := time.Parse("2006-01-02T15:04:05.000000Z", s)
	if err != nil || time.Since(stamp).Abs() > time.Minute {
		a.t.Fatalf("expected recent UTC microsecond eventTime, got %q", s)
	}
	return r
}

func TestManagerObservability(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	const manager = devController + " --record-events"
	before := repairTarget("dev")
	updated := personObject("kai", "3", object{"message": privateMessage}, object{key: privateMessage})
	updated["metadata"].(object)["uid"] = before["metadata"].(object)["uid"]
	repair := func(a *reconcileAPI) {
		a.patch("kai", "2", object{key: privateMessage}).ok(updated)
	}
	t.Run("attempts-and-events", func(t *testing.T) {
		a, probes, metrics := observedManager(t, binary, manager+" --watch", true)
		state := controllerSamples{}
		check := func() { t.Helper(); managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": state}) }
		first := a.expect("GET", discovery, nil)
		check()
		checkProbe(t, probes, "GET", "/healthz", 200)
		checkProbe(t, probes, "POST", "/metrics", 405)
		io.WriteString(first.ResponseWriter, groupDiscovery)
		close(first.done)
		a.root = people
		a.page("").ok(personList("1"))
		stream := a.watch("1")
		state.ready = 1
		stream.sendEvent("ADDED", before)
		read := a.get("kai")
		state.active = 1
		check()
		read.ok(before)
		a.patch("kai", "2", object{key: privateMessage}).reject(409)
		retry := a.get("kai")
		state.errors, state.retries = 1, 1
		check()
		retry.ok(before)
		repair(a)
		held := a.expectEvent("dev-sync", "dev-sync", before)
		// An outstanding Event must not occupy the only worker.
		stream.sendEvent("MODIFIED", updated)
		a.get("kai").ok(updated)
		stream.sendEvent("ADDED", personObject("gone", "4", object{}, nil))
		a.get("gone").reject(404)
		stream.sendEvent("MODIFIED", before)
		a.get("kai").ok(before)
		a.patch("kai", "2", object{key: privateMessage}).reject(404)
		state.active, state.success, state.patches = 0, 4, 1
		check()
		held.reject(503)
		state.failed = 1
		check()
		stream.sendEvent("MODIFIED", before)
		a.get("kai").ok(before)
		repair(a)
		a.expectEvent("dev-sync", "dev-sync", before).reply(exchange{status: 201, response: object{"kind": "Event", "apiVersion": "events.k8s.io/v1"}})
		state.success, state.patches, state.sent = 5, 2, 1
		check()
		// Expiry invalidates readiness, but cumulative counters survive relists.
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		relist := a.page("")
		state.ready = 0
		check()
		relist.ok(personList("9"))
		resumed := a.watch("9")
		state.ready = 1
		check()
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("isolated-senders", func(t *testing.T) {
		a, probes, metrics := observedManager(t, binary, manager+" --watch --cache "+clusterController, false)
		a.discover(discovery, groupDiscovery, people)
		b := *a
		b.discover("/api/v1", coreDiscovery, namespaces)
		local, global := managerLists(a, &b)
		checkProbe(t, probes, "GET", "/metrics", 404)
		checkProbe(t, metrics, "GET", "/healthz", 404)
		checkProbe(t, metrics, "GET", "/readyz", 404)
		local.ok(personList("1"))
		left := a.watch("1")
		state := map[string]controllerSamples{"dev-sync": {ready: 1}, "cluster-sync": {}}
		managerMetrics(t, metrics, 1, state)
		global.ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "5"}, "items": []object{}})
		right := b.watch("5")
		left.sendEvent("ADDED", before)
		repair(a)
		held := a.expectEvent("dev-sync", "dev-sync", before)
		ns := object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "dev", "uid": "ns-uid", "resourceVersion": "6", "labels": object{label: "true"}}, "spec": object{"owner": "team"}}
		right.sendEvent("ADDED", ns)
		b.patch("dev", "6", object{ownerKey: "team"}).ok(ns)
		b.expectEvent("cluster-sync", "cluster-sync", ns).ok(object{"apiVersion": "events.k8s.io/v1", "kind": "Event"})
		state["dev-sync"] = controllerSamples{ready: 1, success: 1, patches: 1}
		state["cluster-sync"] = controllerSamples{ready: 1, success: 1, patches: 1, sent: 1}
		managerMetrics(t, metrics, 1, state)
		begin := time.Now()
		stopManager(a, syscall.SIGTERM, held, left, right)
		if time.Since(begin) > 800*time.Millisecond {
			t.Fatal("SIGTERM waited for event drain")
		}
	})
	t.Run("leader", func(t *testing.T) {
		a, _, metrics := observedManager(t, binary, fastElection+" --cache --record-events", true)
		a.discover(discovery, groupDiscovery, people)
		lease := a.leaseGet()
		state := map[string]controllerSamples{"dev-sync": {}}
		managerMetrics(t, metrics, 0, state)
		lease.ok(existingLease("v1", "replica-b", oldTime))
		check := a.leaseGet()
		managerMetrics(t, metrics, 0, state)
		check.ok(existingLease("v1", "replica-b", oldTime))
		acquire, owned := a.leaseWrite("v1", "v2", 3, 8, "")
		acquire.ok(owned)
		stream := a.leaderWatch()
		state["dev-sync"] = controllerSamples{ready: 1}
		managerMetrics(t, metrics, 1, state)
		stream.sendEvent("ADDED", before)
		repair(a)
		held := a.expectEvent("dev-sync", "replica-a", before)
		lost := a.leaseGet()
		begin := time.Now()
		lost.reject(404)
		a.finish(true)
		if time.Since(begin) > 800*time.Millisecond {
			t.Fatal("leadership loss waited for event drain")
		}
		disconnected(t, held)
		disconnected(t, stream)
	})
	t.Run("tls-event", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", manager+" --cache", true)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("3", before))
		repair(a)
		a.expectEvent("dev-sync", "dev-sync", before).reply(exchange{status: 201, response: object{"apiVersion": "events.k8s.io/v1", "kind": "Event"}})
		a.finish(false)
	})
	for _, mode := range []string{"drain", "denied-event"} {
		t.Run(mode, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", manager+" --cache", false)
			a.discover(discovery, groupDiscovery, people)
			a.page("").ok(personList("3", before))
			repair(a)
			held := a.expectEvent("dev-sync", "dev-sync", before)
			start := time.Now()
			if mode == "denied-event" {
				held.reject(403)
				a.finish(false)
			} else {
				a.finish(false)
				if elapsed := time.Since(start); elapsed < 700*time.Millisecond || elapsed > 1800*time.Millisecond {
					t.Fatalf("expected bounded 1s drain, got %s", elapsed)
				}
				disconnected(t, held)
			}
		})
	}
	t.Run("independent-drain", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", manager+" --cache "+prodController, false)
		a.discover(discovery, groupDiscovery, people)
		b := *a
		b.discover(discovery, groupDiscovery, prodPeople)
		left, right := managerLists(a, &b)
		left.ok(personList("3", before))
		repair(a)
		held := a.expectEvent("dev-sync", "dev-sync", before)
		// The first controller's drain starts when it finishes its own work,
		// even while its sibling is still waiting for the initial LIST.
		begin := time.Now()
		select {
		case <-held.Context().Done():
			if elapsed := time.Since(begin); elapsed < 700*time.Millisecond {
				t.Fatalf("Event was abandoned after only %s", elapsed)
			}
		case <-right.Context().Done():
			t.Fatal("event drain canceled the sibling LIST")
		case <-time.After(1800 * time.Millisecond):
			t.Fatal("event drain waited for the sibling LIST")
		}
		right.ok(personList("4"))
		a.finish(false)
	})
	t.Run("fatal-cancels-sender", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", manager+" --cache --watch", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("1"))
		stream := a.watch("1")
		stream.sendEvent("ADDED", before)
		repair(a)
		held := a.expectEvent("dev-sync", "dev-sync", before)
		stream.sendEvent("ERROR", exchange{}.reject(403).response)
		close(stream.done)
		begin := time.Now()
		a.failed("dev-sync", "403")
		if time.Since(begin) > 800*time.Millisecond {
			t.Fatal("fatal error waited for event drain")
		}
		disconnected(t, held)
	})
	for _, mode := range []string{"default", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			flags := devController + " --cache"
			if mode == "disabled" {
				flags += " " + metricsFlag + "0"
			}
			a, probes := probedManager(t, binary, flags)
			a.discover(discovery, groupDiscovery, people)
			list := a.page("")
			checkProbe(t, probes, "GET", "/metrics", 404)
			list.ok(personList("3", before))
			repair(a)
			a.finish(false)
		})
	}
	t.Run("bind-conflict", func(t *testing.T) {
		l := loopback(t)
		defer l.Close()
		startRuntime(t, binary, "manager", devController+" "+metricsFlag+l.Addr().String(), false).finish(true)
	})
	for name, flag := range map[string]string{
		"empty": metricsFlag, "wildcard": metricsFlag + "0.0.0.0:8080", "overflow": metricsFlag + "127.0.0.1:65536",
		"zero-port": metricsFlag + "127.0.0.1:0", "duplicate": metricsFlag + "0 " + metricsFlag + "0",
		"duplicate-event": "--record-events --record-events", "event-argument": "--record-events=false",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+" "+flag, false).finish(true)
		})
	}
}
