package conformance

import (
	"strings"
	"testing"
	"time"
)

func TestOperatorRecovery(t *testing.T) {
	binary := clientBinary(t)
	const (
		item      = greetings + "/kai"
		child     = configsPath + "/kai"
		peer      = "other.example/hold"
		later     = "other.example/new"
		discovery = "/apis/lab.example/v1"
	)
	start := func(t *testing.T, p object) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "operator", "dev --retry-base-ms=20 --record-events", false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots", p))
		return a
	}
	finalizers := func(a *reconcileAPI, rv string, values ...string) request {
		a.t.Helper()
		return operatorMutation(a, "PATCH", item, object{"metadata": object{"resourceVersion": rv, "finalizers": values}})
	}
	status := func(a *reconcileAPI, rv string) request {
		a.t.Helper()
		return operatorMutation(a, "PATCH", item+"/status", object{"metadata": object{"resourceVersion": rv}, "status": greetingStatus(3, "Reconciled")})
	}
	for _, stage := range []string{"create", "status"} {
		t.Run("committed-before-503-"+stage, func(t *testing.T) {
			root := greeting("kai", "1", privateMessage, greetingFinalizer)
			a := start(t, root)
			a.discover("/api/v1", coreDiscovery, greetings)
			read := a.expect("GET", child, nil)
			stored := greetingConfig(root, "2", privateMessage)
			latest := greeting("kai", "3", privateMessage, greetingFinalizer)
			if stage == "create" {
				read.reject(404)
				operatorMutation(a, "POST", configsPath, greetingConfig(root, "", privateMessage)).reject(503)
			} else {
				read.ok(stored)
				status(a, "1").reject(503)
				latest["status"] = greetingStatus(3, "Reconciled")
			}
			// A gateway error didn't roll back the mutation. Check fresh
			// state before deciding which writes still need to happen.
			a.get("kai").ok(latest)
			a.expect("GET", child, nil).ok(stored)
			if stage == "create" {
				status(a, "3").ok(latest)
				a.expectEventDetails("greetings", "greetings", latest, object{"type": "Normal", "action": "Reconcile", "reason": "Reconciled", "note": "ConfigMap is ready"}).reply(exchange{status: 201, response: object{"kind": "Event", "apiVersion": "events.k8s.io/v1"}})
			}
			a.finish(false)
		})
	}
	deleting := func(rv string, values ...string) object {
		p := greeting("kai", rv, privateMessage, values...)
		p["metadata"].(object)["deletionTimestamp"] = deletingAt
		return p
	}
	t.Run("deletion-wins-registration", func(t *testing.T) {
		a := start(t, greeting("kai", "1", privateMessage, peer))
		finalizers(a, "1", peer, greetingFinalizer).reject(409)
		a.get("kai").ok(deleting("2", peer))
		a.finish(false)
	})
	for _, stage := range []string{"peer-added", "replacement-uid"} {
		t.Run("cleanup-conflict-"+stage, func(t *testing.T) {
			a := start(t, deleting("1", peer, greetingFinalizer))
			a.discover("/api/v1", coreDiscovery, greetings)
			a.expect("GET", child, nil).reject(404)
			finalizers(a, "1", peer).reject(409)
			fresh := deleting("2", later, greetingFinalizer, peer)
			if stage == "replacement-uid" {
				fresh["metadata"].(object)["uid"] = "other-root"
			}
			a.get("kai").ok(fresh)
			if stage == "peer-added" {
				a.expect("GET", child, nil).reject(404)
				finalizers(a, "2", later, peer).ok(deleting("3", later, peer))
			}
			a.finish(false)
		})
	}
	t.Run("lose-lease-during-child-read", func(t *testing.T) {
		flags := "dev --record-events " + strings.TrimPrefix(fastElection, devController)
		a := startRuntime(t, binary, "operator", flags, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.createLease()
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		a.expect("GET", configsPath, nil).ok(snapshot("children").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "children": {configsPath, false}})
		streams["roots"].sendEvent("ADDED", greeting("kai", "1", privateMessage))
		registered := greeting("kai", "2", privateMessage, greetingFinalizer)
		finalizers(a, "1", greetingFinalizer).ok(registered)
		a.get("kai").ok(registered)
		held := a.expect("GET", child, nil)
		renew := a.leaseGet()
		begin := time.Now()
		renew.ok(existingLease("v2", "replica-b", oldTime))
		a.failed("leader election")
		if time.Since(begin) > 800*time.Millisecond {
			t.Fatal("operator waited on a blocked worker after losing the Lease")
		}
		for _, r := range []request{held, streams["roots"], streams["children"]} {
			disconnected(t, r)
		}
	})
}
