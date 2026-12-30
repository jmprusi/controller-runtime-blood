package conformance

import (
	"io"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
)

func TestOperatorManager(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery = "/apis/lab.example/v1"
		item      = greetings + "/kai"
		child     = configsPath + "/kai"
		record    = "dev --cache --record-events"
	)
	status := func(a *reconcileAPI, rv, reason string) request {
		a.t.Helper()
		return operatorMutation(a, "PATCH", item+"/status", object{"metadata": object{"resourceVersion": rv}, "status": greetingStatus(3, reason)})
	}
	event := func(a *reconcileAPI, before object, instance, reason string) request {
		a.t.Helper()
		typ, note := "Normal", "ConfigMap is ready"
		switch reason {
		case "InvalidSpec":
			typ, note = "Warning", "Greeting requires spec.message"
		case "NameConflict":
			typ, note = "Warning", "ConfigMap is owned by another resource"
		}
		return a.expectEventDetails("greetings", instance, before, object{"type": typ, "reason": reason, "action": "Reconcile", "note": note})
	}
	accepted := exchange{status: 201, response: object{"apiVersion": "events.k8s.io/v1", "kind": "Event"}}
	t.Run("leader-lifecycle", func(t *testing.T) {
		var address string
		q := startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			p := loopback(t)
			defer p.Close()
			address = p.Addr().String()
			args := []string{"operator", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), "dev", "--record-events", "--share-informers", probeFlag + address, metricsFlag + address}
			return append(args, strings.Fields(strings.TrimPrefix(electionArgs, devController))...)
		})
		a := &reconcileAPI{queueAPI: q, root: greetings}
		check := func(leader float64, state controllerSamples) {
			t.Helper()
			managerMetrics(t, address, leader, map[string]controllerSamples{"greetings": state})
		}
		first := a.expect("GET", discovery, nil)
		checkProbe(t, address, "GET", "/healthz", 200)
		checkProbe(t, address, "GET", "/readyz", 503)
		check(0, controllerSamples{})
		io.WriteString(first.ResponseWriter, greetingDiscovery)
		close(first.done)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.leaseGet().reject(404)
		acquire, lease := a.leaseWrite("", "lease", 15, 0, "")
		check(0, controllerSamples{})
		acquire.reply(exchange{status: 201, response: lease})
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		children := a.expect("GET", configsPath, nil)
		checkProbe(t, address, "GET", "/readyz", 503)
		children.ok(snapshot("children").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "children": {configsPath, false}})
		roots, changes := streams["roots"], streams["children"]
		checkProbe(t, address, "GET", "/readyz", 200)
		check(1, controllerSamples{ready: 1})

		// The finalizer and status are PATCHes. Creating the ConfigMap
		// doesn't increment that counter or produce another Event.
		roots.sendEvent("ADDED", greeting("kai", "1", privateMessage))
		registered := greeting("kai", "2", privateMessage, greetingFinalizer)
		operatorMutation(a, "PATCH", item, object{"metadata": object{"resourceVersion": "1", "finalizers": []string{greetingFinalizer}}}).ok(registered)
		a.get("kai").ok(registered)
		a.expect("GET", child, nil).reject(404)
		operatorMutation(a, "POST", configsPath, greetingConfig(registered, "", privateMessage)).reply(exchange{status: 201, response: greetingConfig(registered, "3", privateMessage)})
		done := greeting("kai", "4", privateMessage, greetingFinalizer)
		done["status"] = greetingStatus(3, "Reconciled")
		status(a, "2", "Reconciled").ok(done)
		event(a, registered, "replica-a", "Reconciled").reply(accepted)
		check(1, controllerSamples{ready: 1, success: 2, patches: 2, sent: 1})

		// Repairing just the child counts once, while a converged
		// Greeting status neither patches again nor generates an Event.
		drift := greetingConfig(done, "5", "drift")
		changes.sendEvent("MODIFIED", drift)
		a.get("kai").ok(done)
		a.expect("GET", child, nil).ok(drift)
		operatorMutation(a, "PATCH", child, object{"metadata": object{"resourceVersion": "5"}, "data": object{"message": privateMessage}}).ok(greetingConfig(done, "6", privateMessage))
		check(1, controllerSamples{ready: 1, success: 3, patches: 3, sent: 1})
		stopManager(a, syscall.SIGTERM, roots, changes)
	})
	start := func(t *testing.T, p object) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "operator", record, true)
		a.discover(discovery, greetingDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots", p))
		return a
	}
	for _, reason := range []string{"InvalidSpec", "NameConflict", "Reconciled"} {
		t.Run("one-shot-"+reason, func(t *testing.T) {
			p := greeting("kai", "1", privateMessage, greetingFinalizer)
			if reason == "InvalidSpec" {
				delete(p, "spec")
			}
			a := start(t, p)
			if reason != "InvalidSpec" {
				a.discover("/api/v1", coreDiscovery, greetings)
				cm := greetingConfig(p, "2", privateMessage)
				if reason == "NameConflict" {
					delete(cm["metadata"].(object), "ownerReferences")
				}
				a.expect("GET", child, nil).ok(cm)
			}
			status(a, "1", reason).ok(p)
			sent := event(a, p, "greetings", reason)
			if reason == "InvalidSpec" {
				sent.reject(403)
			} else {
				sent.reply(accepted)
			}
			a.finish(false)
		})
	}
	t.Run("already-reported", func(t *testing.T) {
		p := greeting("kai", "1", nil)
		p["status"] = greetingStatus(3, "InvalidSpec")
		start(t, p).finish(false)
	})
	t.Run("status-failed", func(t *testing.T) {
		a := start(t, greeting("kai", "1", nil))
		status(a, "1", "InvalidSpec").reject(403)
		a.finish(true)
	})
	for name, flags := range map[string]string{
		"incomplete-lease":  "--watch --leader-elect",
		"one-shot-lease":    strings.Replace(strings.TrimPrefix(electionArgs, devController), "--watch", "", 1),
		"orphan-identity":   "--watch --leader-election-identity=replica-a",
		"duplicate-metrics": metricsFlag + "0 " + metricsFlag + "0",
		"zero-probe-port":   probeFlag + "127.0.0.1:0",
		"assigned-events":   "--record-events=true", "duplicate-events": "--record-events --record-events",
		"share-without-watch": "--share-informers", "controller": devController,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "operator", "dev "+flags, false).finish(true) })
	}
}
