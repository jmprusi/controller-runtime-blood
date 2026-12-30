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

// Collect one outstanding request from each independent task. No task
// can depend on the response to a peer's discovery or controller LIST.
func pendingManagerGets(a *reconcileAPI, paths ...string) map[string]request {
	a.t.Helper()
	want := map[string]bool{}
	for _, path := range paths {
		want[path] = true
	}
	out := map[string]request{}
	for len(want) > 0 {
		r := a.receive("GET", "monitor, lease or LIST")
		path := r.URL.Path
		if r.Method != "GET" || !want[path] {
			a.t.Fatalf("unexpected %s %s, waiting for %v", r.Method, r.URL, want)
		}
		var q url.Values
		if path == people {
			q = url.Values{"labelSelector": {label + "=true"}}
		}
		a.checkRequest(r, q)
		out[path] = r
		delete(want, path)
	}
	return out
}

func TestManagerRunnables(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager   = devController + " --watch"
		flag      = " --monitor-object="
		setup     = flag + "setup,all,v1,ConfigMap,dev,required,"
		leader    = flag + "check,leader,apps/v1,Deployment,dev,app,0"
		apps      = "/apis/apps/v1"
		core      = "/api/v1"
		discovery = "/apis/lab.example/v1"
		config    = configsPath + "/required"
		app       = deploymentPath + "/app"
		secret    = "private-monitor-test-value"
	)
	start := func(t *testing.T, args string, tls bool) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", args, tls)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	reply := func(r request, resource string) { io.WriteString(r.ResponseWriter, resource); close(r.done) }
	watch := func(a *reconcileAPI, r request) request {
		a.t.Helper()
		r.ok(personList("roots"))
		w := a.watch("roots")
		w.ResponseWriter.(http.Flusher).Flush()
		return w
	}
	noLeak := func(a *reconcileAPI) {
		a.t.Helper()
		if bytes.Contains(a.output, []byte(secret)) || a.token != "" && bytes.Contains(a.output, []byte(a.token)) {
			a.t.Fatal("monitor exposed confidential content")
		}
	}
	t.Run("periodic-and-singleton", func(t *testing.T) {
		t.Parallel()
		a := start(t, manager+setup+"150"+leader, true)
		calls := pendingManagerGets(a, core, apps, people)
		stream := watch(a, calls[people])
		reply(calls[core], coreDiscovery)
		first := a.expect("GET", config, nil)
		reply(calls[apps], appsDiscovery)
		a.expect("GET", app, nil).ok(indexedDeployment("app", "1", secret))
		// Waiting longer than one interval must never overlap a blocked GET.
		select {
		case r := <-a.requests:
			t.Fatalf("monitor overlap: %s", r.URL)
		case <-a.exited:
			t.Fatal("finite success stopped manager")
		case <-time.After(220 * time.Millisecond):
		}
		begin := time.Now()
		first.ok(dynamicConfig("required", "2", secret))
		next := a.expect("GET", config, nil)
		checkDelay(t, begin, 125*time.Millisecond, time.Second)
		stream.sendEvent("ADDED", ownerRoot("kai"))
		a.get("kai").reject(404)
		stopManager(a, syscall.SIGTERM, stream, next)
		noLeak(a)
	})
	t.Run("standby", func(t *testing.T) {
		a := start(t, electionArgs+" --retry-period=8"+setup+"150"+leader, false)
		calls := pendingManagerGets(a, core, leasePath)
		reply(calls[core], coreDiscovery)
		check := a.expect("GET", config, nil)
		peer := existingLease("v1", "replica-b", oldTime)
		peer["spec"].(object)["leaseDurationSeconds"] = 15
		calls[leasePath].ok(peer)
		check.ok(indexedConfig("required", "1"))
		held := a.expect("GET", config, nil)
		stopManager(a, syscall.SIGTERM, held)
	})
	t.Run("leadership-loss", func(t *testing.T) {
		t.Parallel()
		a := start(t, fastElection+setup+"0"+leader, false)
		calls := pendingManagerGets(a, core, leasePath)
		reply(calls[core], coreDiscovery)
		all := a.expect("GET", config, nil)
		calls[leasePath].reject(404)
		create, lease := a.leaseWrite("", "v1", 3, 0, "")
		create.reply(exchange{status: 201, response: lease})
		active := pendingManagerGets(a, apps, people)
		stream := watch(a, active[people])
		reply(active[apps], appsDiscovery)
		held := a.expect("GET", app, nil)
		a.leaseGet().ok(existingLease("v2", "replica-b", oldTime))
		a.failed("leader election")
		for _, r := range []request{all, stream, held} {
			disconnected(t, r)
		}
	})
	t.Run("controller-failure", func(t *testing.T) {
		a := start(t, manager+setup+"0"+leader, false)
		calls := pendingManagerGets(a, core, apps, people)
		stream := watch(a, calls[people])
		reply(calls[core], coreDiscovery)
		held := a.expect("GET", config, nil)
		stream.sendEvent("ERROR", exchange{}.reject(403).response)
		close(stream.done)
		a.failed("dev-sync", "403")
		disconnected(t, held)
		disconnected(t, calls[apps])
	})
	t.Run("controller-preflight", func(t *testing.T) {
		a := start(t, manager+" "+clusterController+leader, false)
		a.expect("GET", core, nil).reject(403)
		a.failed("cluster-sync", "403")
	})
	t.Run("cluster-sleep", func(t *testing.T) {
		a := start(t, manager+flag+"tenant,leader,v1,Namespace,-,dev,86400000", false)
		calls := pendingManagerGets(a, core, people)
		stream := watch(a, calls[people])
		reply(calls[core], coreDiscovery)
		a.expect("GET", namespaces+"/dev", nil).ok(object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "dev", "uid": "dev-1", "resourceVersion": "1"}})
		stream.sendEvent("ADDED", ownerRoot("kai"))
		a.get("kai").reject(404)
		begin := time.Now()
		stopManager(a, syscall.SIGTERM, stream)
		checkDelay(t, begin, 0, time.Second)
	})
	t.Run("same-resource-separate-discovery", func(t *testing.T) {
		a := start(t, manager+flag+"person,leader,lab.example/v1,Person,dev,kai,0", false)
		calls := pendingManagerGets(a, discovery, people)
		stream := watch(a, calls[people])
		stopManager(a, syscall.SIGTERM, stream, calls[discovery])
	})
	for name, resource := range map[string]string{"cluster-as-namespaced": "Namespace,dev", "namespaced-as-cluster": "ConfigMap,-"} {
		t.Run(name, func(t *testing.T) {
			a := start(t, manager+flag+"check,all,v1,"+resource+",x,0", false)
			calls := pendingManagerGets(a, core, people)
			stream := watch(a, calls[people])
			reply(calls[core], coreDiscovery)
			a.failed("check")
			disconnected(t, stream)
		})
	}
	for mode, code := range map[string]int{"discovery": 403, "not-found": 404, "denied": 403, "server-error": 503} {
		t.Run(mode, func(t *testing.T) {
			a := start(t, manager+setup+"100"+leader, true)
			calls := pendingManagerGets(a, core, apps, people)
			stream := watch(a, calls[people])
			reply(calls[apps], appsDiscovery)
			peer := a.expect("GET", app, nil)
			r := calls[core]
			if mode != "discovery" {
				reply(r, coreDiscovery)
				r = a.expect("GET", config, nil)
			}
			failure := exchange{}.reject(code)
			failure.response["message"] = secret
			r.reply(failure)
			a.failed("setup", fmt.Sprint(code), failure.response["reason"].(string))
			noLeak(a)
			disconnected(t, peer)
			disconnected(t, stream)
		})
	}
	tooMany := strings.Builder{}
	for i := range 33 {
		fmt.Fprintf(&tooMany, "%stask-%d,all,v1,ConfigMap,dev,required,1", flag, i)
	}
	for name, spec := range map[string]string{
		"empty": "", "no-interval": "setup,all,v1,ConfigMap,dev,x", "extra": "setup,all,v1,ConfigMap,dev,x,1,other",
		"name": "bad.name,all,v1,ConfigMap,dev,x,1", "uppercase": "Bad,all,v1,ConfigMap,dev,x,1",
		"replica": "setup,active,v1,ConfigMap,dev,x,1", "version": "setup,all,notaversion,ConfigMap,dev,x,1",
		"kind": "setup,all,v1,Config/Map,dev,x,0", "namespace": "setup,all,v1,ConfigMap,bad.ns,x,0",
		"all-namespaces": "setup,all,v1,ConfigMap,*,x,0", "empty-namespace": "setup,all,v1,ConfigMap,,x,0",
		"name-empty": "setup,all,v1,ConfigMap,dev,,0", "unsafe": "setup,all,v1,ConfigMap,dev,../x,0",
		"negative": "setup,all,v1,ConfigMap,dev,x,-1", "signed": "setup,all,v1,ConfigMap,dev,x,+1",
		"fraction": "setup,all,v1,ConfigMap,dev,x,0.5", "overflow": "setup,all,v1,ConfigMap,dev,x,86400001",
		"duplicate": "setup,leader,v1,Namespace,-,dev,0" + setup + "1",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", manager+flag+spec, false).finish(true) })
	}
	t.Run("invalid-many", func(t *testing.T) { startRuntime(t, binary, "manager", manager+tooMany.String(), false).finish(true) })
	t.Run("invalid-once", func(t *testing.T) { startRuntime(t, binary, "manager", devController+setup+"0", false).finish(true) })
}
