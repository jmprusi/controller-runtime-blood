package conformance

import (
	"syscall"
	"testing"
	"time"
)

func TestQueueScheduling(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery  = "/apis/lab.example/v1"
		annotation = "ops.example/priority"
		priority   = " --priority-annotation=" + annotation
	)
	p := func(name, rv, rank string) object {
		return personObject(name, rv, object{"message": name}, object{annotation: rank})
	}
	for mode, flags := range map[string]string{"live": "", "cached": " --cache"} {
		t.Run(mode+"-highest-then-fifo", func(t *testing.T) {
			a := startReconcile(t, binary, personArgs+priority+flags, false)
			a.discover(discovery, groupDiscovery, people)
			items := []object{
				p("min", "1", "-2147483648"), p("too-big", "2", "2147483648"), p("tie-z", "3", "10"),
				p("plus", "4", "+20"), p("negative", "5", "-1"), p("tie-a", "6", "10"), p("max", "7", "2147483647"),
				p("too-small", "8", "-2147483649"), p("space", "9", " 42"), personObject("missing", "10", object{"message": "missing"}, nil),
			}
			a.page("").ok(personList("root", items...))
			for _, i := range []int{6, 2, 5, 1, 3, 7, 8, 9, 4, 0} {
				meta := items[i]["metadata"].(object)
				name := meta["name"].(string)
				if flags == "" {
					a.get(name).ok(items[i])
				}
				a.patch(name, meta["resourceVersion"].(string), object{key: name}).ok(items[i])
			}
			a.finish(false)
		})
	}
	t.Run("legacy-unqualified", func(t *testing.T) {
		low, high := configMap("left", "1", "lo", nil), configMap("right", "2", "hi", nil)
		high["metadata"].(object)["annotations"] = object{"priority": "3"}
		runArgs(t, binary, []string{"--priority-annotation=priority", "--cache"}, false,
			list(low, high), patch("right", "2", "hi"), patch("left", "1", "lo"))
	})
	t.Run("operator", func(t *testing.T) {
		a := startRuntime(t, binary, "operator", "dev"+priority, false)
		a.discover(discovery, greetingDiscovery, greetings)
		first, second := greeting("first", "1", nil), greeting("second", "2", nil)
		first["metadata"].(object)["annotations"] = object{annotation: "-5"}
		a.expect("GET", greetings, nil).ok(greetingList("roots", first, second))
		for _, root := range []object{second, first} {
			meta := root["metadata"].(object)
			operatorMutation(a, "PATCH", greetings+"/"+meta["name"].(string)+"/status", object{"metadata": object{"resourceVersion": meta["resourceVersion"]}, "status": greetingStatus(3, "InvalidSpec")}).ok(root)
		}
		a.finish(false)
	})
	for _, name := range []string{"pending", "followup"} {
		t.Run("boost-"+name, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", devController+sharedFlags+priority, false)
			a.discover(discovery, groupDiscovery, people)
			a.page("").ok(personList("root"))
			stream := a.watch("root")
			stream.sendEvent("ADDED", p("held", "1", "0"))
			held := a.patch("held", "1", object{key: "held"})
			stream.sendEvent("ADDED", p("medium", "2", "5"))
			target := "low"
			if name == "followup" {
				target = "held"
			}
			next := func(rv, rank string) object {
				o := p(target, rv, rank)
				o["spec"].(object)["message"] = "next"
				return o
			}
			stream.sendEvent("MODIFIED", next("3", "1"))
			stream.sendEvent("MODIFIED", next("4", "10"))
			stream.sendEvent("MODIFIED", next("5", "-1"))
			// A metadata-only boost is sticky for an existing pending key.
			// Updating an idle, converged object must not create new work.
			idle := p("idle", "6", "90")
			idle["metadata"].(object)["annotations"].(object)[key] = "idle"
			stream.sendEvent("ADDED", idle)
			close(stream.done)
			resumed := a.watch("6")
			held.ok(p("held", "1", "0"))
			a.patch(target, "5", object{key: "next"}).ok(next("5", "-1"))
			a.patch("medium", "2", object{key: "medium"}).ok(p("medium", "2", "5"))
			stopManager(a, syscall.SIGTERM, resumed)
		})
	}
	t.Run("shared-worker-burst", func(t *testing.T) {
		t.Parallel()
		a := startReconcile(t, binary, personArgs+" --workers=4 --reconcile-qps=2 --reconcile-burst=2", false)
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		begin := time.Now()
		page.ok(personList("root", p("a", "1", "1"), p("b", "2", "1"), p("c", "3", "1"), p("d", "4", "1")))
		// Hold every worker. The limit applies to dispatches, independently
		// of completions, and the initial burst is shared by the whole queue.
		pending := map[string]bool{people + "/a": true, people + "/b": true, people + "/c": true, people + "/d": true}
		var held []request
		for _, minimum := range []int{0, 0, 440, 920} {
			read := a.receive("GET", "rate limited work")
			if read.Method != "GET" || !pending[read.URL.Path] {
				t.Fatalf("unexpected %s %s", read.Method, read.URL)
			}
			delete(pending, read.URL.Path)
			held = append(held, read)
			checkDelay(t, begin, time.Duration(minimum)*time.Millisecond, time.Duration(minimum+400)*time.Millisecond)
		}
		for _, r := range held {
			r.reject(404)
		}
		a.finish(false)
	})
	t.Run("per-registration", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", devController+" "+prodController+" --reconcile-qps=1", false)
		a.discover(discovery, groupDiscovery, people)
		b := scopedPeople(a, "prod")
		b.discover(discovery, groupDiscovery, prodPeople)
		left, right := managerLists(a, b)
		begin := time.Now()
		left.ok(personList("d", p("a", "1", "0")))
		right.ok(personList("p", inNamespace("prod", p("a", "1", "0"))))
		seen := map[string]bool{people + "/a": true, prodPeople + "/a": true}
		for len(seen) > 0 {
			read := a.receive("GET", "independent registration")
			if read.Method != "GET" || !seen[read.URL.Path] {
				t.Fatalf("unexpected %s %s", read.Method, read.URL)
			}
			delete(seen, read.URL.Path)
			read.reject(404)
		}
		checkDelay(t, begin, 0, 800*time.Millisecond)
		a.finish(false)
	})
	t.Run("retry-consumes-token", func(t *testing.T) {
		t.Parallel()
		a := startReconcile(t, binary, personArgs+" --reconcile-qps=2 --retry-base-ms=10", false)
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		begin := time.Now()
		page.ok(personList("root", p("a", "1", "0")))
		a.get("a").reject(503)
		retry := a.get("a")
		checkDelay(t, begin, 440*time.Millisecond, 1500*time.Millisecond)
		retry.reject(404)
		a.finish(false)
	})
	t.Run("cancel-token-wait", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", devController+" --reconcile-qps=1", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("root", p("a", "1", "0"), p("b", "2", "0")))
		a.get("a").reject(404)
		select {
		case r := <-a.requests:
			t.Fatalf("ignored default burst: %s", r.URL)
		case <-a.exited:
			t.Fatal("exited without draining the queue")
		case <-time.After(100 * time.Millisecond):
		}
		begin := time.Now()
		stopManager(a, syscall.SIGTERM)
		checkDelay(t, begin, 0, 700*time.Millisecond)
	})
	for name, flags := range map[string]string{
		"empty-key": "--priority-annotation=", "invalid-prefix": "--priority-annotation=BAD/key", "double-slash": "--priority-annotation=a/b/c",
		"malformed-name": "--priority-annotation=bad!", "duplicate-priority": "--priority-annotation=a --priority-annotation=b",
		"zero": "--reconcile-qps=0", "negative": "--reconcile-qps=-1", "fraction": "--reconcile-qps=1.5", "overflow": "--reconcile-qps=100001",
		"burst-only": "--reconcile-burst=2", "zero-burst": "--reconcile-qps=1 --reconcile-burst=0",
		"burst-overflow": "--reconcile-burst=100001 --reconcile-qps=1", "duplicate": "--reconcile-qps=1 --reconcile-qps=2",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startReconcile(t, binary, personArgs+" "+flags, false).finish(true) })
	}
}
