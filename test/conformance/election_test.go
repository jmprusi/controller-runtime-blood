package conformance

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	electionArgs = devController + " --watch --leader-elect --leader-election-namespace=dev --leader-election-id=mirror --leader-election-identity=replica-a"
	fastElection = electionArgs + " --lease-duration=3 --renew-deadline=2 --retry-period=1"
	leaseVersion = "coordination.k8s.io/v1"
	leases       = "/apis/" + leaseVersion + "/namespaces/dev/leases"
	leasePath    = leases + "/mirror"
	oldTime      = "2001-01-01T00:00:00.000000Z"
	futureTime   = "2099-01-01T00:00:00.000000Z"
)

func leaseObject(rv string, spec object) object {
	return object{"apiVersion": leaseVersion, "kind": "Lease", "metadata": object{"name": "mirror", "namespace": "dev", "resourceVersion": rv}, "spec": spec}
}

func existingLease(rv, holder, renewed string) object {
	return leaseObject(rv, object{"holderIdentity": holder, "leaseDurationSeconds": 1, "leaseTransitions": 7, "acquireTime": oldTime, "renewTime": renewed})
}

func (a *reconcileAPI) leaseGet() request { return a.expect("GET", leasePath, nil) }

// Inspect each write before acknowledging ownership. The fixture assigns the
// next opaque resource version, echoing the submitted Lease spec verbatim.
func (a *reconcileAPI) leaseWrite(rv, next string, seconds, transitions int, acquired string) (request, object) {
	a.t.Helper()
	return a.leaseWriteLabels(rv, next, seconds, transitions, acquired, nil)
}

func (a *reconcileAPI) leaseWriteLabels(rv, next string, seconds, transitions int, acquired string, labels object) (request, object) {
	a.t.Helper()
	var r request
	var body object
	if rv == "" {
		r = a.expect("POST", leases, nil)
		if r.Request.Header.Get("Content-Type") != "application/json" {
			a.t.Fatal("expected JSON Lease create")
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			a.t.Fatal(err)
		}
		m, _ := body["metadata"].(object)
		if body["kind"] != "Lease" || body["apiVersion"] != leaseVersion || m["namespace"] != "dev" || m["name"] != "mirror" || m["resourceVersion"] != nil {
			a.t.Fatalf("wrong Lease create identity: %v", body)
		}
	} else {
		r = a.expect("PATCH", leasePath, nil)
		body = readPatch(a.t, r.Request)
		m, _ := body["metadata"].(object)
		want := object{"resourceVersion": rv}
		if labels != nil {
			want["labels"] = labels
		}
		if !reflect.DeepEqual(m, want) || len(body) != 2 {
			a.t.Fatalf("expected conditional Lease patch at %q: %v", rv, body)
		}
	}
	m, _ := body["metadata"].(object)
	if got, present := m["labels"]; present != (labels != nil) || present && !reflect.DeepEqual(got, labels) {
		a.t.Fatalf("unexpected Lease labels %v, want %v", got, labels)
	}
	spec, _ := body["spec"].(object)
	if spec["holderIdentity"] != "replica-a" || spec["leaseDurationSeconds"] != float64(seconds) || spec["leaseTransitions"] != float64(transitions) {
		a.t.Fatalf("unexpected Lease spec %v", spec)
	}
	for _, key := range []string{"acquireTime", "renewTime"} {
		s, _ := spec[key].(string)
		ts, err := time.Parse("2006-01-02T15:04:05.000000Z", s)
		if err != nil || time.Since(ts).Abs() > time.Minute {
			a.t.Fatalf("expected current UTC microsecond %s, got %q", key, s)
		}
	}
	if acquired != "" && spec["acquireTime"] != acquired {
		a.t.Fatalf("renewal changed acquireTime: %v", spec)
	}
	return r, leaseObject(next, spec)
}

func (a *reconcileAPI) createLease() object {
	a.t.Helper()
	a.leaseGet().reject(404)
	r, lease := a.leaseWrite("", "v1", 3, 0, "")
	r.reply(exchange{status: 201, response: lease})
	return lease
}

func (a *reconcileAPI) leaderWatch() request {
	a.t.Helper()
	a.page("").ok(personList("1"))
	stream := a.watch("1")
	stream.ResponseWriter.(http.Flusher).Flush()
	return stream
}

func TestManagerElection(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	start := func(t *testing.T, secure bool) *reconcileAPI {
		a := startRuntime(t, binary, "manager", fastElection, secure)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	t.Run("create-and-readiness", func(t *testing.T) {
		a, address := probedManager(t, binary, electionArgs)
		setup := a.expect("GET", discovery, nil)
		checkProbe(t, address, "GET", "/healthz", 200)
		checkProbe(t, address, "GET", "/readyz", 503)
		io.WriteString(setup.ResponseWriter, groupDiscovery)
		close(setup.done)
		a.root = people
		a.leaseGet().reject(404)
		r, lease := a.leaseWrite("", "v1", 15, 0, "")
		checkProbe(t, address, "GET", "/readyz", 503)
		select {
		case call := <-a.requests:
			t.Fatalf("request before acquisition completed: %s", call.URL)
		case <-time.After(100 * time.Millisecond):
		}
		r.reply(exchange{status: 201, response: lease})
		list := a.page("")
		checkProbe(t, address, "GET", "/readyz", 503)
		list.ok(personList("1"))
		stream := a.watch("1")
		checkProbe(t, address, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, stream) // No eager release.
	})
	t.Run("standby-termination", func(t *testing.T) {
		a, address := probedManager(t, binary, electionArgs+" --retry-period=8")
		a.discover(discovery, groupDiscovery, people)
		other := existingLease("v1", "replica-b", oldTime)
		other["spec"].(object)["leaseDurationSeconds"] = 15
		a.leaseGet().ok(other)
		select {
		case call := <-a.requests:
			t.Fatalf("unexpected request during standby: %s %s", call.Method, call.URL)
		case <-time.After(100 * time.Millisecond):
		}
		checkProbe(t, address, "GET", "/healthz", 200)
		checkProbe(t, address, "GET", "/readyz", 503)
		stopManager(a, syscall.SIGTERM)
	})
	t.Run("tls-takeover-and-renew", func(t *testing.T) {
		t.Parallel()
		a := start(t, true)
		a.leaseGet().ok(existingLease("v7", "", futureTime))
		r, lease := a.leaseWrite("v7", "v8", 3, 8, "")
		r.ok(lease)
		stream := a.leaderWatch()
		a.leaseGet().ok(lease)
		before := lease["spec"].(object)
		renew, next := a.leaseWrite("v8", "v9", 3, 8, before["acquireTime"].(string))
		if next["spec"].(object)["renewTime"].(string) <= before["renewTime"].(string) {
			t.Fatal("renewal did not advance renewTime")
		}
		renew.ok(next)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("renew-conflict", func(t *testing.T) {
		t.Parallel()
		flags := electionArgs + " --lease-duration=4 --renew-deadline=3 --retry-period=1"
		a := startRuntime(t, binary, "manager", flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "v1", 4, 0, "")
		create.reply(exchange{status: 201, response: lease})
		stream := a.leaderWatch()
		spec := lease["spec"].(object)
		acquired := spec["acquireTime"].(string)
		a.leaseGet().ok(lease)
		renew, _ := a.leaseWrite("v1", "unused", 4, 0, acquired)
		renew.reject(409)
		// A fresh read still shows our identity at a different version.
		a.leaseGet().ok(leaseObject("v2", spec))
		retry, updated := a.leaseWrite("v2", "v3", 4, 0, acquired)
		retry.ok(updated)
		// A later renewal succeeds past the original deadline, on the same watch.
		a.leaseGet().ok(updated)
		next, current := a.leaseWrite("v3", "v4", 4, 0, acquired)
		next.ok(current)
		stream.sendEvent("ADDED", personObject("kai", "2", object{}, nil))
		a.get("kai").reject(404)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("observe-unchanged-record", func(t *testing.T) {
		t.Parallel()
		a := start(t, false)
		// Each independent change resets observation. Neither a stale clock
		// nor a future clock controls expiry. The holder advertises one second.
		for _, record := range []object{
			existingLease("v1", "replica-b", oldTime),
			existingLease("v1", "replica-b", futureTime),
			existingLease("v2", "replica-b", futureTime),
			existingLease("v2", "replica-c", futureTime),
		} {
			a.leaseGet().ok(record)
		}
		observed := time.Now()
		a.leaseGet().ok(existingLease("v2", "replica-c", futureTime))
		r, lease := a.leaseWrite("v2", "v3", 3, 8, "")
		if time.Since(observed) < 900*time.Millisecond {
			t.Fatal("took over before the advertised Lease expired")
		}
		r.ok(lease)
		stream := a.leaderWatch()
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("retry-after-eof", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", fastElection, false)
		// Start Lease acquisition on a fresh socket to avoid transparent
		// HTTP retries on a stale keep-alive connection.
		setup := a.expect("GET", discovery, nil)
		setup.ResponseWriter.Header().Set("Connection", "close")
		io.WriteString(setup.ResponseWriter, groupDiscovery)
		close(setup.done)
		a.root = people
		read := a.leaseGet()
		conn, _, err := read.ResponseWriter.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		close(read.done)
		a.createLease()
		stream := a.leaderWatch()
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("renew-failures-deadline", func(t *testing.T) {
		t.Parallel()
		flags := electionArgs + " --lease-duration=4 --renew-deadline=3 --retry-period=1"
		a := startRuntime(t, binary, "manager", flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "v1", 4, 0, "")
		acquired := time.Now()
		create.reply(exchange{status: 201, response: lease})
		stream := a.leaderWatch()
		// A successful GET cannot extend ownership when the PATCH fails.
		for range 2 {
			a.leaseGet().ok(lease)
			renew, _ := a.leaseWrite("v1", "unused", 4, 0, lease["spec"].(object)["acquireTime"].(string))
			renew.reject(503)
		}
		a.finish(true)
		if elapsed := time.Since(acquired); elapsed < 2750*time.Millisecond || elapsed > 3850*time.Millisecond {
			t.Fatalf("failed renewals must respect the original 3s deadline, got %s", elapsed)
		}
		disconnected(t, stream)
	})
	t.Run("retry-acquisition", func(t *testing.T) {
		t.Parallel()
		a := start(t, false)
		a.leaseGet().reject(404)
		create, _ := a.leaseWrite("", "unused", 3, 0, "")
		create.reject(409)
		a.leaseGet().reject(503)
		a.leaseGet().ok(existingLease("v7", "", oldTime))
		patch, _ := a.leaseWrite("v7", "unused", 3, 8, "")
		patch.reject(409)
		a.leaseGet().ok(existingLease("v8", "", oldTime))
		retry, lease := a.leaseWrite("v8", "v9", 3, 8, "")
		retry.ok(lease)
		stream := a.leaderWatch()
		stopManager(a, syscall.SIGTERM, stream)
	})
	for _, mode := range []string{"deleted", "new-holder", "stalled-renewal"} {
		t.Run("lose-"+mode, func(t *testing.T) {
			t.Parallel()
			a := start(t, false)
			lease := a.createLease()
			acquired := time.Now()
			stream := a.leaderWatch()
			stream.sendEvent("ADDED", personObject("kai", "2", object{"message": "blocked"}, nil))
			worker := a.get("kai")
			check := a.leaseGet()
			var pending request
			switch mode {
			case "deleted":
				check.reject(404)
			case "new-holder":
				check.ok(existingLease("v2", "replica-b", oldTime))
			case "stalled-renewal":
				check.ok(lease)
				pending, _ = a.leaseWrite("v1", "unused", 3, 0, lease["spec"].(object)["acquireTime"].(string))
			}
			loss := time.Now()
			a.finish(true)
			if mode == "stalled-renewal" {
				if elapsed := time.Since(acquired); elapsed < 1750*time.Millisecond || elapsed > 2850*time.Millisecond {
					t.Fatalf("expected independent 2s renew deadline, got %s", elapsed)
				}
				disconnected(t, pending)
			} else if time.Since(loss) > 800*time.Millisecond {
				t.Fatal("ownership loss did not immediately cancel work")
			}
			disconnected(t, stream)
			disconnected(t, worker)
		})
	}
	for _, stage := range []string{"get", "create", "takeover"} {
		t.Run("denied-"+stage, func(t *testing.T) {
			a := start(t, false)
			r := a.leaseGet()
			switch stage {
			case "create":
				r.reject(404)
				r, _ = a.leaseWrite("", "unused", 3, 0, "")
			case "takeover":
				r.ok(existingLease("v5", "", oldTime))
				r, _ = a.leaseWrite("v5", "unused", 3, 8, "")
			}
			r.reject(403)
			a.failed("403")
		})
	}
	for name, mutate := range map[string]func(object){
		"wrong-name":      func(l object) { l["metadata"].(object)["name"] = "other" },
		"wrong-namespace": func(l object) { l["metadata"].(object)["namespace"] = "other" },
		"wrong-kind":      func(l object) { l["kind"] = "ConfigMap" },
		"missing-rv":      func(l object) { delete(l["metadata"].(object), "resourceVersion") },
		"bad-duration":    func(l object) { l["spec"].(object)["leaseDurationSeconds"] = 0 },
	} {
		t.Run("invalid-read-"+name, func(t *testing.T) {
			a := start(t, false)
			l := existingLease("v1", "replica-b", oldTime)
			mutate(l)
			a.leaseGet().ok(l)
			a.finish(true)
		})
	}
	for _, mode := range []string{"holder", "unchanged-rv", "missing-renew-time"} {
		t.Run("invalid-write-"+mode, func(t *testing.T) {
			a := start(t, false)
			a.leaseGet().ok(existingLease("v7", "", oldTime))
			r, l := a.leaseWrite("v7", "v8", 3, 8, "")
			switch mode {
			case "holder":
				l["spec"].(object)["holderIdentity"] = "another"
			case "unchanged-rv":
				l["metadata"].(object)["resourceVersion"] = "v7"
			case "missing-renew-time":
				delete(l["spec"].(object), "renewTime")
			}
			r.ok(l)
			a.finish(true)
		})
	}
	change := func(before, after string) string { return strings.Replace(electionArgs, before, after, 1) }
	for name, args := range map[string]string{
		"one-shot":                 change("--watch", ""),
		"missing-namespace":        change("--leader-election-namespace=dev", ""),
		"missing-id":               change("--leader-election-id=mirror", ""),
		"missing-identity":         change("--leader-election-identity=replica-a", ""),
		"bad-namespace":            change("namespace=dev", "namespace=dev.team"),
		"bad-id":                   change("id=mirror", "id=bad/id"),
		"bad-identity":             change("identity=replica-a", "identity=replica.a"),
		"disabled":                 change("--leader-elect ", ""),
		"disabled-timing":          devController + " --watch --retry-period=1",
		"duplicate":                electionArgs + " --leader-elect",
		"duplicate-retry":          fastElection + " --retry-period=1",
		"duration-equals-deadline": electionArgs + " --lease-duration=10",
		"deadline-equals-period":   electionArgs + " --renew-deadline=2",
		"zero":                     electionArgs + " --retry-period=0",
		"fraction":                 electionArgs + " --retry-period=1.5",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", args, false).finish(true)
		})
	}
}
