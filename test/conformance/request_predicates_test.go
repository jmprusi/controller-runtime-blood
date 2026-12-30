package conformance

import (
	"net/url"
	"syscall"
	"testing"
	"time"
)

func TestRequestPredicates(t *testing.T) {
	binary := clientBinary(t)
	const scope = personVersion + " Person dev "
	item := func(name, rv string) object {
		return object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"name": name, "namespace": "dev", "resourceVersion": rv, "uid": "uid-" + name, "generation": 1}}
	}
	start := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "requests", scope+flags, false)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		return a
	}
	empty := func(t *testing.T, filters string) (*reconcileAPI, request) {
		t.Helper()
		a := start(t, "--watch "+filters)
		a.expect("GET", people, nil).ok(personList("root"))
		return a, a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
	}
	for _, filter := range []string{"generation", "labels", "annotations", "resource-version"} {
		t.Run(filter, func(t *testing.T) {
			a, s := empty(t, "--event-filter="+filter)
			x := item("kai", "1")
			s.sendEvent("ADDED", x)
			a.get("kai").ok(x)
			// A repeated revision is never new work, even if a field differs.
			repeated := item("kai", "1")
			repeated["metadata"].(object)["generation"] = 2
			s.sendEvent("MODIFIED", repeated)
			y := item("kai", "2")
			y["status"] = object{"ready": true}
			y["metadata"].(object)["annotations"] = object{}
			y["metadata"].(object)["labels"] = object{}
			s.sendEvent("MODIFIED", y)
			if filter == "resource-version" {
				a.get("kai").ok(y)
			}
			close(s.done)
			s = a.scopedWatches(map[string]watchScope{"2": {people, false}})["2"]
			z := item("kai", "3")
			switch filter {
			case "generation":
				z["metadata"].(object)["generation"] = 2
			case "labels", "annotations":
				z["metadata"].(object)[filter] = object{"key": "changed"}
			}
			s.sendEvent("MODIFIED", z)
			a.get("kai").ok(z)
			s.sendEvent("DELETED", item("kai", "4"))
			a.get("kai").reject(404)
			stopManager(a, syscall.SIGTERM, s)
		})
	}
	t.Run("or-and-lifecycle", func(t *testing.T) {
		a, s := empty(t, "--event-filter=labels --event-filter=annotations")
		for i, rv := range []string{"1", "2", "3", "4", "5", "6", "7"} {
			p := item("kai", rv)
			meta := p["metadata"].(object)
			if i >= 1 {
				meta["generation"] = 2
			} // unrelated
			if i >= 2 {
				meta["labels"] = object{"app": "new"}
			}
			if i >= 3 {
				meta["annotations"] = object{"note": "new"}
			}
			if i >= 4 {
				meta["uid"] = "replacement"
			}
			if i >= 5 {
				meta["deletionTimestamp"] = deletingAt
			}
			if i >= 6 {
				meta["deletionTimestamp"] = "2025-01-03T03:04:05Z"
			}
			event := "MODIFIED"
			if i == 0 {
				event = "ADDED"
			}
			s.sendEvent(event, p)
			if i == 1 || i == 6 {
				close(s.done)
				s = a.scopedWatches(map[string]watchScope{rv: {people, false}})[rv]
			} else {
				a.get("kai").ok(p)
			}
		}
		s.sendEvent("DELETED", item("missing", "8"))
		a.get("missing").reject(404)
		stopManager(a, syscall.SIGTERM, s)
	})
	t.Run("initial-entries", func(t *testing.T) {
		a := start(t, "--event-filter=generation")
		a.expect("GET", people, nil).ok(personList("root", item("kai", "1")))
		a.get("kai").reject(404)
		a.finish(false)
	})
	t.Run("relist-generation-diff", func(t *testing.T) {
		a, s := empty(t, "--event-filter=generation")
		for _, name := range []string{"stable", "changed", "removed"} {
			s.sendEvent("ADDED", item(name, "1"))
			a.get(name).ok(item(name, "1"))
		}
		s.sendEvent("ERROR", exchange{}.reject(410).response)
		close(s.done)
		changed := item("changed", "2")
		changed["metadata"].(object)["generation"] = 2
		a.expect("GET", people, nil).ok(personList("new", item("stable", "2"), changed, item("added", "2")))
		pending := map[string]bool{people + "/removed": true, people + "/changed": true, people + "/added": true}
		var resumed request
		for len(pending) > 0 || resumed.Request == nil {
			r := a.receive("GET", "filtered relist work or resumed watch")
			if r.Method == "GET" && r.URL.Path == people && resumed.Request == nil {
				a.checkRequest(r, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"new"}})
				resumed = r
				continue
			}
			if r.Method != "GET" || !pending[r.URL.Path] {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, nil)
			delete(pending, r.URL.Path)
			r.reject(404)
		}
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("retry-and-requeue", func(t *testing.T) {
		a, s := empty(t, "--event-filter=generation --verify-after-ms=120 --retry-base-ms=120")
		s.sendEvent("ADDED", item("kai", "1"))
		r := a.get("kai")
		begin := time.Now()
		r.reject(503)
		s.sendEvent("MODIFIED", item("kai", "2"))
		retry := a.get("kai")
		checkDelay(t, begin, 100*time.Millisecond, time.Second)
		begin = time.Now()
		retry.ok(item("kai", "2"))
		s.sendEvent("MODIFIED", item("kai", "3"))
		check := a.get("kai")
		checkDelay(t, begin, 100*time.Millisecond, time.Second)
		check.reject(404)
		stopManager(a, syscall.SIGTERM, s)
	})
	for name, flags := range map[string]string{
		"empty": "--event-filter=", "unknown": "--event-filter=spec", "duplicate": "--event-filter=labels --event-filter=labels",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", scope+"--watch "+flags, false).finish(true) })
	}
}
