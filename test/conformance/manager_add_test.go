package conformance

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestManagerAddRunnable(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager  = devController + " --watch"
		monitor  = " --monitor-object="
		after    = " --monitor-after="
		parent   = monitor + "setup,all,v1,ConfigMap,dev,required,"
		child    = after + "setup,child,all,apps/v1,Deployment,dev,app,0"
		grand    = after + "child,grand,elected,lab.example/v1,Person,dev,monitor,0"
		core     = "/api/v1"
		apps     = "/apis/apps/v1"
		group    = "/apis/lab.example/v1"
		required = configsPath + "/required"
		app      = deploymentPath + "/app"
		person   = people + "/monitor"
	)
	start := func(t *testing.T, args string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", args, true)
		a.discover(group, groupDiscovery, people)
		return a
	}
	// A dynamically added task, a sibling and the manager can run
	// independently. Do not impose an order on concurrent requests.
	together := func(a *reconcileAPI, paths ...string) map[string]request {
		a.t.Helper()
		left := map[string]bool{}
		for _, p := range paths {
			left[p] = true
		}
		out := map[string]request{}
		for len(left) > 0 {
			r := a.receive("GET", "runnable or manager")
			path := r.URL.Path
			if r.Method != "GET" || !left[path] {
				a.t.Fatalf("unexpected %s %s, waiting for %v", r.Method, r.URL, left)
			}
			var q url.Values
			if path == people {
				q = url.Values{"labelSelector": {label + "=true"}}
			}
			a.checkRequest(r, q)
			out[path] = r
			delete(left, path)
		}
		return out
	}
	reply := func(r request, body string) { io.WriteString(r.ResponseWriter, body); close(r.done) }
	watch := func(a *reconcileAPI, list request) request {
		a.t.Helper()
		list.ok(personList("roots"))
		w := a.watch("roots")
		w.ResponseWriter.(http.Flusher).Flush()
		return w
	}
	setup := func(t *testing.T, flags string) (*reconcileAPI, request, request) {
		t.Helper()
		a := start(t, manager+flags)
		calls := together(a, core, people)
		w := watch(a, calls[people])
		reply(calls[core], coreDiscovery)
		return a, w, a.expect("GET", required, nil)
	}
	quiet := func(a *reconcileAPI) {
		a.t.Helper()
		select {
		case r := <-a.requests:
			a.t.Fatalf("premature runnable request %s %s", r.Method, r.URL)
		case <-a.exited:
			a.t.Fatalf("manager stopped while waiting: %s", a.output)
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Run("forward-references-and-chain", func(t *testing.T) {
		t.Parallel()
		// The declarations run in dependency order, independent of CLI
		// order. Holding a parent cannot block unrelated controller work.
		a, w, first := setup(t, grand+child+parent+"0")
		w.sendEvent("ADDED", ownerRoot("kai"))
		a.get("kai").reject(404)
		quiet(a)
		first.ok(indexedConfig("required", "1"))
		a.discover(apps, appsDiscovery, people)
		second := a.expect("GET", app, nil)
		quiet(a)
		second.ok(indexedDeployment("app", "2", "config"))
		a.discover(group, groupDiscovery, people)
		a.expect("GET", person, nil).ok(ownerRoot("monitor"))
		quiet(a)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("repeat-adds-once", func(t *testing.T) {
		t.Parallel()
		a, w, first := setup(t, parent+"200"+child)
		first.ok(indexedConfig("required", "1"))
		a.discover(apps, appsDiscovery, people)
		a.expect("GET", app, nil).ok(indexedDeployment("app", "1", "config"))
		a.expect("GET", required, nil).ok(indexedConfig("required", "2"))
		third := a.expect("GET", required, nil)
		quiet(a)
		stopManager(a, syscall.SIGTERM, w, third)
	})
	t.Run("parent-failure", func(t *testing.T) {
		a, w, first := setup(t, parent+"0"+child)
		first.reject(404)
		a.failed("setup", "404")
		disconnected(t, w)
	})
	t.Run("parent-cancel", func(t *testing.T) {
		a, w, first := setup(t, parent+"0"+child)
		stopManager(a, syscall.SIGTERM, w, first)
	})
	t.Run("child-failure-cancels-siblings", func(t *testing.T) {
		const sibling = after + "setup,peer,leader,lab.example/v1,Person,dev,monitor,0"
		const private = "private-child-error"
		a, w, first := setup(t, parent+"0"+child+sibling)
		first.ok(indexedConfig("required", "1"))
		calls := together(a, apps, group)
		reply(calls[group], groupDiscovery)
		peer := a.expect("GET", person, nil)
		reply(calls[apps], appsDiscovery)
		fail := exchange{}.reject(403)
		fail.response["message"] = private
		a.expect("GET", app, nil).reply(fail)
		a.failed("child", "403")
		if bytes.Contains(a.output, []byte(private)) || bytes.Contains(a.output, []byte(a.token)) {
			t.Fatal("child failure exposed response data or token")
		}
		disconnected(t, w)
		disconnected(t, peer)
	})
	for _, dynamic := range []string{"leader", "elected"} {
		t.Run("standby-"+dynamic, func(t *testing.T) {
			t.Parallel()
			static := "leader"
			if dynamic == "leader" {
				static = "elected"
			}
			args := electionArgs + " --retry-period=1" + parent + "0" + after + "setup,child," + dynamic + ",apps/v1,Deployment,dev,app,0" + monitor + "waiting," + static + ",lab.example/v1,Person,dev,monitor,0"
			a := start(t, args)
			first := together(a, leasePath, core)
			reply(first[core], coreDiscovery)
			a.expect("GET", required, nil).ok(indexedConfig("required", "1"))
			peer := existingLease("occupied", "replica-b", oldTime)
			peer["spec"].(object)["leaseDurationSeconds"] = 15
			first[leasePath].ok(peer)
			// A successful parent registration cannot let either the
			// leader task or the election waiter run on standby.
			a.leaseGet().ok(existingLease("released", "", oldTime))
			acquire, mine := a.leaseWrite("released", "mine", 15, 8, "")
			quiet(a)
			acquire.ok(mine)
			calls := together(a, people, apps, group)
			w := watch(a, calls[people])
			reply(calls[apps], appsDiscovery)
			reply(calls[group], groupDiscovery)
			held := together(a, app, person)
			stopManager(a, syscall.SIGTERM, w, held[app], held[person])
		})
	}
	t.Run("standby-shutdown", func(t *testing.T) {
		const waiting = after + "setup,child,elected,apps/v1,Deployment,dev,app,0"
		const active = after + "setup,peer,all,lab.example/v1,Person,dev,monitor,0"
		a := start(t, electionArgs+parent+"0"+waiting+active)
		calls := together(a, leasePath, core)
		reply(calls[core], coreDiscovery)
		a.expect("GET", required, nil).ok(indexedConfig("required", "1"))
		a.discover(group, groupDiscovery, people)
		peer := a.expect("GET", person, nil)
		quiet(a)
		stopManager(a, syscall.SIGTERM, calls[leasePath], peer)
	})
	t.Run("added-after-election", func(t *testing.T) {
		const leader = after + "setup,first,leader,apps/v1,Deployment,dev,app,0"
		const waiting = after + "setup,second,elected,lab.example/v1,Person,dev,monitor,0"
		a := start(t, electionArgs+parent+"0"+leader+waiting)
		calls := together(a, leasePath, core)
		reply(calls[core], coreDiscovery)
		held := a.expect("GET", required, nil)
		calls[leasePath].reject(404)
		create, mine := a.leaseWrite("", "mine", 15, 0, "")
		create.reply(exchange{status: 201, response: mine})
		w := watch(a, a.page(""))
		// Both registrations happen after the original election notification.
		held.ok(indexedConfig("required", "1"))
		late := together(a, apps, group)
		reply(late[apps], appsDiscovery)
		reply(late[group], groupDiscovery)
		reads := together(a, app, person)
		stopManager(a, syscall.SIGTERM, w, reads[app], reads[person])
	})
	many := strings.Builder{}
	for i := range 32 {
		fmt.Fprintf(&many, "%ssetup,child-%d,all,apps/v1,Deployment,dev,app,0", after, i)
	}
	for mode, flags := range map[string]string{
		"unknown":              child,
		"controller-as-parent": after + "dev-sync,child,all,v1,ConfigMap,dev,key,0",
		"cycle":                child + after + "child,setup,all,v1,ConfigMap,dev,key,0",
		"self":                 after + "child,child,all,v1,ConfigMap,dev,key,0",
		"duplicate-static":     parent + "0" + after + "setup,setup,all,v1,ConfigMap,dev,key,0",
		"duplicate-child":      parent + "0" + child + child,
		"bad-mode":             parent + "0" + after + "setup,child,active,v1,ConfigMap,dev,key,0",
		"name":                 parent + "0" + after + "setup,bad.name,all,v1,ConfigMap,dev,key,0",
		"empty-parent":         parent + "0" + after + ",child,all,v1,ConfigMap,dev,key,0",
		"missing-interval":     parent + "0" + after + "setup,child,elected,v1,ConfigMap,dev,key",
		"namespace":            parent + "0" + after + "setup,child,all,v1,ConfigMap,*,key,0",
		"too-many":             parent + "0" + many.String(),
	} {
		t.Run("invalid-"+mode, func(t *testing.T) { startRuntime(t, binary, "manager", manager+flags, false).finish(true) })
	}
	t.Run("invalid-one-shot", func(t *testing.T) {
		startRuntime(t, binary, "manager", devController+parent+"0"+child, false).finish(true)
	})
}
