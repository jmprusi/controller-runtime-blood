package conformance

import (
	"net/url"
	"strings"
	"testing"
	"time"
)

// A metadata feed cannot confirm payload by itself. A full live result
// proves the desired message only at the UID and RV it actually returned.
func TestReadYourWritesProjection(t *testing.T) {
	binary := clientBinary(t)
	const (
		full    = "application/json"
		confirm = "--confirm-child="
		barrier = " --read-your-writes"
	)
	root := greeting("kai", "5", "hello", greetingFinalizer)
	child := func(rv string) object { return greetingConfig(root, rv, "hello") }
	requeue := func(c childConfirmation, live request, reply object) {
		c.t.Helper()
		before := time.Now()
		live.ok(reply)
		retry := c.get("kai")
		checkDelay(c.t, before, 80*time.Millisecond, 2*time.Second)
		c.stop(retry)
	}
	for _, mode := range []string{"metadata-get", "metadata-list", "transform-get", "transform-list"} {
		metadata := strings.HasPrefix(mode, "metadata-")
		listAccept, watchAccept := full, full
		if metadata {
			listAccept, watchAccept = acceptPartialList, acceptPartial
		}
		projected := func(p object) object {
			if metadata {
				return partialObject(p)
			}
			p["status"] = object{"message": "ignore"}
			return p
		}
		page := func(rv string, items ...object) object {
			if metadata {
				return partialList(rv, items...)
			}
			return snapshot(rv, items...).response
		}
		start := func(t *testing.T, opts string, items ...object) childConfirmation {
			t.Helper()
			a := startRuntime(t, binary, "operator", "dev --watch "+confirm+mode+opts, false)
			a.discover("/apis/lab.example/v1", greetingDiscovery, greetings)
			a.discover("/api/v1", coreDiscovery, greetings)
			expectAccept(t, a.expect("GET", greetings, nil), full).ok(greetingList("4"))
			expectAccept(t, a.expect("GET", configsPath, nil), listAccept).ok(page("8", items...))
			s := a.scopedWatches(map[string]watchScope{"4": {greetings, false}, "8": {configsPath, false}})
			return childConfirmation{a, expectAccept(t, s["4"], full), expectAccept(t, s["8"], watchAccept)}
		}
		t.Run(mode+"-delayed-create", func(t *testing.T) {
			t.Parallel()
			c := start(t, barrier)
			expectAccept(t, c.create(root), full).reply(exchange{status: 201, response: child("10")})
			c.quiet(210 * time.Millisecond)
			c.children.sendEvent("ADDED", projected(child("10")))
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-delayed-update", func(t *testing.T) {
			t.Parallel()
			c := start(t, barrier, projected(child("8")))
			expectAccept(t, c.repair(root), full).ok(child("10"))
			c.children.sendEvent("ADDED", projected(indexedConfig("other", "9")))
			c.quiet(200 * time.Millisecond)
			c.children.sendEvent("MODIFIED", projected(child("10")))
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-unchanged", func(t *testing.T) {
			c := start(t, barrier, projected(child("8")))
			expectAccept(t, c.begin(root, true), full).ok(child("8"))
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-stale-without-barrier", func(t *testing.T) {
			t.Parallel()
			c := start(t, "", projected(child("8")))
			patch := c.repair(root)
			if metadata {
				requeue(c, patch, child("10"))
				return
			}
			// A transformed object still contains its message. With the barrier
			// disabled the ordinary check can accept already matching data.
			patch.ok(child("10"))
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-relist", func(t *testing.T) {
			t.Parallel()
			c := start(t, barrier)
			c.create(root).reply(exchange{status: 201, response: child("10")})
			c.children.sendEvent("ERROR", exchange{}.reject(410).response)
			close(c.children.done)
			relist := expectAccept(t, c.expect("GET", configsPath, nil), listAccept)
			c.quiet(180 * time.Millisecond)
			relist.ok(page("12", projected(child("10"))))
			stream, status := c.receive("GET", "watch or status"), c.receive("PATCH", "watch or status")
			if stream.Method == "PATCH" {
				stream, status = status, stream
			}
			if stream.Method != "GET" || stream.URL.Path != configsPath || status.Method != "PATCH" || status.URL.Path != greetings+"/kai/status" {
				t.Fatalf("unexpected requests %s %s and %s %s", stream.Method, stream.URL, status.Method, status.URL)
			}
			c.children = expectAccept(t, stream, watchAccept)
			c.checkRequest(stream, url.Values{"resourceVersion": {"12"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}})
			c.checkRequest(status, nil)
			checkPatch(t, status.Request, object{"metadata": object{"resourceVersion": "5"}, "status": object{"observedGeneration": float64(3), "ready": true, "reason": "Reconciled"}})
			c.stop(status)
		})
		t.Run(mode+"-cancel", func(t *testing.T) {
			t.Parallel()
			c := start(t, barrier, projected(child("8")))
			c.repair(root).ok(child("10"))
			c.quiet(180 * time.Millisecond)
			c.stop()
		})
		for _, scenario := range []string{"owner", "terminating", "different-uid", "newer-revision", "wrong-payload"} {
			if metadata && scenario == "wrong-payload" || !metadata && (scenario == "different-uid" || scenario == "newer-revision") {
				continue
			}
			t.Run(mode+"-cached-"+scenario, func(t *testing.T) {
				t.Parallel()
				cached := child("8")
				live := child("8")
				m := cached["metadata"].(object)
				switch scenario {
				case "owner":
					m["ownerReferences"] = []object{controllerRef(greeting("other", "1", "hello"))}
				case "terminating":
					m["deletionTimestamp"] = deletingAt
				case "different-uid":
					m["uid"] = "old-incarnation"
				case "newer-revision":
					live = child("7")
				case "wrong-payload":
					cached["data"] = object{"message": "stale"}
					live = child("9")
				}
				c := start(t, barrier, projected(cached))
				requeue(c, expectAccept(t, c.begin(root, true), full), live)
			})
		}
		if metadata {
			for _, operation := range []string{"create", "patch"} {
				t.Run(mode+"-foreign-"+operation+"-ack", func(t *testing.T) {
					// Even a successful write can return a different owner. Do
					// not trust the old cached reference or wait to mark Ready.
					ack := child("10")
					ack["metadata"].(object)["ownerReferences"] = []object{controllerRef(greeting("other", "1", "hello"))}
					var c childConfirmation
					if operation == "create" {
						c = start(t, barrier)
						c.create(root).reply(exchange{status: 201, response: ack})
					} else {
						c = start(t, barrier, projected(child("8")))
						c.repair(root).ok(ack)
					}
					c.stop(operatorMutation(c.reconcileAPI, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": "5"}, "status": greetingStatus(3, "NameConflict")}))
				})
			}
			t.Run(mode+"-admission-rewrote-message", func(t *testing.T) {
				t.Parallel()
				c := start(t, "", projected(child("8")))
				c.begin(root, true).ok(greetingConfig(root, "7", "drift"))
				patch := operatorMutation(c.reconcileAPI, "PATCH", configsPath+"/kai", object{"metadata": object{"resourceVersion": "7"}, "data": object{"message": "hello"}})
				requeue(c, patch, greetingConfig(root, "8", "changed by admission"))
			})
		}
	}
	for name, args := range map[string]string{
		"metadata-no-watch":  "dev " + confirm + "metadata-get",
		"transform-no-watch": "dev " + confirm + "transform-list",
		"duplicate":          "dev --watch " + confirm + "metadata-list " + confirm + "transform-list",
		"unknown":            "dev --watch " + confirm + "transform",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "operator", args, false).finish(true) })
	}
}
