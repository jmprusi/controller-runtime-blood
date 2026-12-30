package conformance

import (
	"bytes"
	"fmt"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
)

const (
	devController     = "--controller=dev-sync,lab.example/v1,Person,dev,message"
	prodController    = "--controller=prod-sync,lab.example/v1,Person,prod,message"
	ownerController   = "--controller=owners,lab.example/v1,Person,dev,owner"
	clusterController = "--controller=cluster-sync,v1,Namespace,-,owner"
	prodPeople        = "/apis/lab.example/v1/namespaces/prod/people"
	namespaces        = "/api/v1/namespaces"
)

// Collect both LISTs before answering either. Either registration can start
// first, but neither may have to wait for its sibling to finish.
func managerLists(a, b *reconcileAPI) (request, request) {
	a.t.Helper()
	first := a.receive("GET", a.root+" or "+b.root)
	if first.Method != "GET" || (first.URL.Path != a.root && first.URL.Path != b.root) {
		a.t.Fatalf("unexpected first LIST: %s %s", first.Method, first.URL)
	}
	a.checkRequest(first, url.Values{"labelSelector": {label + "=true"}})
	if first.URL.Path == a.root {
		return first, b.page("")
	}
	return a.page(""), first
}

func (a *reconcileAPI) failed(details ...string) {
	a.t.Helper()
	a.finish(true)
	for _, s := range details {
		if !bytes.Contains(a.output, []byte(s)) {
			a.t.Fatalf("expected %q in manager error: %s", s, a.output)
		}
	}
}

func disconnected(t *testing.T, r request) {
	t.Helper()
	select {
	case <-r.Context().Done():
	case <-time.After(time.Second):
		t.Fatalf("sibling request still active: %s %s", r.Method, r.URL)
	}
}

func TestManager(t *testing.T) {
	binary := clientBinary(t)
	start := func(t *testing.T, args string, secure bool) *reconcileAPI {
		return startRuntime(t, binary, "manager", args, secure)
	}
	// Reuse one process and request stream with separate expectations per scope.
	pair := func(t *testing.T, sibling, flags string, secure bool) (*reconcileAPI, *reconcileAPI) {
		a := start(t, devController+" "+flags+" "+sibling, secure)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		b := *a
		switch sibling {
		case clusterController:
			b.discover("/api/v1", coreDiscovery, namespaces)
		case prodController:
			b.discover("/apis/lab.example/v1", groupDiscovery, prodPeople)
		case ownerController:
			b.discover("/apis/lab.example/v1", groupDiscovery, people)
		default:
			t.Fatal("unknown sibling")
		}
		return a, &b
	}
	dev := personObject("kai", "1", object{"message": "dev", "owner": "team"}, nil)
	prod := personObject("kai", "8", object{"message": "prod"}, nil)
	prod["metadata"].(object)["namespace"] = "prod"
	t.Run("worker-per-registration", func(t *testing.T) {
		a, b := pair(t, prodController, "--workers=1", false)
		left, right := managerLists(a, b)
		left.ok(personList("2", dev))
		held := a.get("kai")
		right.ok(personList("9", prod))
		b.get("kai").ok(prod)
		b.patch("kai", "8", object{key: "prod"}).ok(prod)
		held.ok(dev)
		a.patch("kai", "1", object{key: "dev"}).ok(dev)
		a.finish(false)
	})
	t.Run("distinct-policies-same-scope", func(t *testing.T) {
		a, b := pair(t, ownerController, "--cache", false)
		left, right := managerLists(a, b)
		left.ok(personList("2", dev))
		right.ok(personList("2", dev))
		// Both controllers race at the same version. Neither can merge
		// the other registration's patch or wait for its queue to drain.
		first := a.expect("PATCH", people+"/kai", nil)
		second := a.expect("PATCH", people+"/kai", nil)
		want := func(changes object) object {
			return object{"metadata": object{"resourceVersion": "1", "annotations": changes}}
		}
		one, two, latest := object{key: "dev"}, object{ownerKey: "team"}, object{ownerKey: "new owner"}
		body := readPatch(t, first.Request)
		if reflect.DeepEqual(body, want(two)) {
			one, two, latest = two, one, object{key: "new message"}
		} else if !reflect.DeepEqual(body, want(one)) {
			t.Fatalf("unexpected first patch %v", body)
		}
		checkPatch(t, second.Request, want(two))
		first.ok(dev)
		second.reject(409)
		current := personObject("kai", "3", object{"message": "new message", "owner": "new owner"}, one)
		a.get("kai").ok(current)
		a.patch("kai", "3", latest).ok(current)
		a.finish(false)
	})
	for _, secure := range []bool{false, true} {
		name := "watch"
		if secure {
			name = "tls-watch"
		}
		t.Run(name, func(t *testing.T) {
			a, b := pair(t, clusterController, "--watch --cache", secure)
			left, right := managerLists(a, b)
			left.ok(personList("2"))
			personStream := a.watch("2")
			right.ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "7"}, "items": []object{}})
			nsStream := b.watch("7")
			// Only the expired stream relists. Its sibling must still be live.
			personStream.sendEvent("ERROR", exchange{}.reject(410).response)
			close(personStream.done)
			a.page("").ok(personList("4"))
			resumed := a.watch("4")
			ns := object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "dev", "resourceVersion": "8", "labels": object{label: "true"}}, "spec": object{"owner": "team"}}
			nsStream.sendEvent("ADDED", ns)
			b.patch("dev", "8", object{ownerKey: "team"}).ok(ns)
			changed := personObject("kai", "5", object{"message": "after relist"}, nil)
			resumed.sendEvent("ADDED", changed)
			a.patch("kai", "5", object{key: "after relist"}).ok(changed)
			resumed.sendEvent("ERROR", exchange{}.reject(403).response)
			close(resumed.done)
			a.failed("dev-sync", "403", "Forbidden")
			disconnected(t, nsStream)
		})
	}
	for _, mode := range []string{"blocked-request", "delayed-retry"} {
		t.Run("cancel-"+mode, func(t *testing.T) {
			a, b := pair(t, prodController, "--workers=1", false)
			left, right := managerLists(a, b)
			left.ok(personList("2", dev, personObject("other", "1", object{}, nil)))
			held := a.get("kai")
			if mode == "delayed-retry" {
				held.ResponseWriter.Header().Set("Retry-After", "30")
				held.reject(429)
				// Seeing the next key proves the retry is already scheduled.
				a.get("other").reject(404)
			}
			right.ok(personList("9", prod))
			b.get("kai").reject(403)
			a.failed("prod-sync", "403", "Forbidden")
			if mode == "blocked-request" {
				disconnected(t, held)
			}
		})
	}
	t.Run("preflight-scope", func(t *testing.T) {
		a := start(t, devController+" --controller=bad-scope,v1,Namespace,dev,owner", false)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.failed("bad-scope")
	})
	t.Run("preflight-discovery", func(t *testing.T) {
		a := start(t, devController+" "+clusterController, false)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		a.expect("GET", "/api/v1", nil).reject(403)
		a.failed("cluster-sync", "403", "Forbidden")
	})
	var tooMany []string
	for i := 0; i < 65; i++ {
		tooMany = append(tooMany, fmt.Sprintf("--controller=c%d,lab.example/v1,Person,n%d,message", i, i))
	}
	for name, args := range map[string]string{
		"empty": "", "too-many": strings.Join(tooMany, " "),
		"bad-name":        "--controller=Bad_Name,v1,Namespace,-,owner",
		"bad-policy":      "--controller=bad,v1,Namespace,-,unknown",
		"malformed":       "--controller=broken,v1,Namespace,owner",
		"duplicate-name":  devController + " --controller=dev-sync,v1,Namespace,-,owner",
		"overlap":         devController + " --controller=second,lab.example/v1,Person,dev,message",
		"zero-workers":    devController + " --workers=0",
		"duplicate-watch": devController + " --watch --watch",
		"unknown-flag":    devController + " --name=kai",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { start(t, args, false).finish(true) })
	}
}
