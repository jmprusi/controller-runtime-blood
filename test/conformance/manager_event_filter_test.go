package conformance

import (
	"syscall"
	"testing"
	"time"
)

func TestManagerEventFilters(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery   = "/apis/lab.example/v1"
		generation  = " --event-filter=dev-sync,generation"
		labels      = " --event-filter=dev-sync,labels"
		annotations = " --event-filter=dev-sync,annotations"
		manager     = devController + sharedFlags
	)
	start := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", flags, false)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	person := func(rv string, generation int) object {
		p := indexedPerson("kai", rv, "initial")
		p["metadata"].(object)["generation"] = generation
		p["spec"].(object)["message"] = "desired"
		return p
	}
	// A filtered update still advances the cursor. A later accepted event
	// should observe the suppressed change even when policy fields are equal.
	for name, mode := range map[string]string{"shared": sharedFlags, "direct": informerFlags} {
		t.Run(name, func(t *testing.T) {
			a := start(t, devController+mode+labels+annotations)
			p := ownerRoot("kai")
			a.page("").ok(personList("roots", p))
			r := a.watch("roots")
			r.sendEvent("MODIFIED", person("2", 2))
			close(r.done)
			r = a.watch("2")
			next := person("3", 2)
			next["metadata"].(object)["annotations"].(object)["other"] = "new"
			r.sendEvent("MODIFIED", next)
			a.patch("kai", "3", object{key: "desired"}).ok(next)
			changed := person("4", 2)
			changed["metadata"].(object)["annotations"].(object)["other"] = "new"
			changed["metadata"].(object)["labels"].(object)["region"] = "eu"
			r.sendEvent("MODIFIED", changed)
			a.patch("kai", "4", object{key: "desired"}).ok(changed)
			stopManager(a, syscall.SIGTERM, r)
		})
	}
	t.Run("independent-shared-predicates", func(t *testing.T) {
		a := start(t, manager+" "+ownerController+generation+" --event-filter=owners,labels")
		a.discover(discovery, groupDiscovery, people)
		p := ownerRoot("kai")
		p["metadata"].(object)["generation"] = 1
		a.page("").ok(personList("roots", p))
		s := a.watch("roots")
		both := func(rv string, g int) object {
			p := person(rv, g)
			p["spec"].(object)["owner"] = "team"
			p["metadata"].(object)["labels"].(object)["region"] = "eu"
			return p
		}
		team := both("2", 1)
		s.sendEvent("MODIFIED", team)
		a.patch("kai", "2", object{ownerKey: "team"}).ok(team)
		message := both("3", 2)
		s.sendEvent("MODIFIED", message)
		a.patch("kai", "3", object{key: "desired"}).ok(message)
		close(s.done)
		stopManager(a, syscall.SIGTERM, a.watch("3"))
	})
	t.Run("remap-suppressed-root", func(t *testing.T) {
		a := start(t, manager+generation+mapDeployment)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("roots"))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", indexedDeployment("web", "1", "next")))
		w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
		w[people].sendEvent("ADDED", indexedPerson("kai", "1", "old"))
		w[people].sendEvent("MODIFIED", indexedPerson("kai", "2", "next"))
		close(w[people].done)
		root := a.watch("2")
		deps := w[deploymentPath]
		deps.sendEvent("ADDED", indexedDeployment("other", "3", "old"))
		close(deps.done)
		deps = a.ownedRequests(map[string]string{deploymentPath: "3"})[deploymentPath]
		deps.sendEvent("MODIFIED", indexedDeployment("web", "4", "next"))
		live := person("5", 1)
		a.get("kai").ok(live)
		a.patch("kai", "5", object{key: "desired"}).ok(live)
		stopManager(a, syscall.SIGTERM, root, deps)
	})
	t.Run("relist-generation-diff", func(t *testing.T) {
		a := start(t, manager+generation)
		initial := ownerRoot("kai")
		initial["metadata"].(object)["generation"] = 1
		a.page("").ok(personList("roots", initial))
		s := a.watch("roots")
		s.sendEvent("ERROR", exchange{}.reject(410).response)
		close(s.done)
		a.page("").ok(personList("fresh", person("2", 1)))
		s = a.watch("fresh")
		close(s.done)
		s = a.watch("fresh")
		p := person("3", 2)
		s.sendEvent("MODIFIED", p)
		a.patch("kai", "3", object{key: "desired"}).ok(p)
		stopManager(a, syscall.SIGTERM, s)
	})
	t.Run("keyed-lifecycle", func(t *testing.T) {
		a := start(t, "--controller=dev-sync,lab.example/v1,Person,dev,requests"+sharedFlags+generation)
		a.expect("GET", people, nil).ok(personList("roots"))
		s := a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"]
		p := person("1", 1)
		s.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		s.sendEvent("MODIFIED", person("2", 1))
		close(s.done)
		s = a.scopedWatches(map[string]watchScope{"2": {people, false}})["2"]
		for _, rv := range []string{"3", "4", "5"} {
			x := person(rv, 1)
			meta := x["metadata"].(object)
			meta["uid"] = "replacement"
			if rv != "3" {
				meta["deletionTimestamp"] = deletingAt
			}
			if rv == "5" {
				s.sendEvent("DELETED", x)
				a.get("kai").reject(404)
			} else {
				s.sendEvent("MODIFIED", x)
				a.get("kai").ok(x)
			}
		}
		stopManager(a, syscall.SIGTERM, s)
	})
	t.Run("resync-and-retry", func(t *testing.T) {
		a := start(t, manager+" --event-filter=dev-sync,resource-version --sync-period-ms=50 --retry-base-ms=160")
		a.page("").ok(personList("roots"))
		s := a.watch("roots")
		p := person("1", 1)
		s.sendEvent("ADDED", p)
		write := a.patch("kai", "1", object{key: "desired"})
		now := time.Now()
		write.reject(409)
		live := a.get("kai")
		checkDelay(t, now, 130*time.Millisecond, 2*time.Second)
		live.ok(ownerRoot("kai"))
		select {
		case r := <-a.requests:
			t.Fatalf("unwanted resync %s %s", r.Method, r.URL)
		case <-a.exited:
			t.Fatalf("unexpected exit %s", a.output)
		case <-time.After(170 * time.Millisecond):
		}
		s.sendEvent("MODIFIED", person("2", 1))
		a.patch("kai", "2", object{key: "desired"}).ok(p)
		stopManager(a, syscall.SIGTERM, s)
	})
	for name, flags := range map[string]string{
		"missing-controller": manager + " --event-filter=generation",
		"unknown":            manager + " --event-filter=missing,labels",
		"empty":              manager + " --event-filter=dev-sync,",
		"unknown-type":       manager + " --event-filter=dev-sync,spec",
		"extra":              manager + generation + ",labels",
		"duplicate":          manager + generation + labels + generation,
		"one-shot":           devController + " --cache" + generation,
		"uncached":           devController + " --watch" + generation,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
