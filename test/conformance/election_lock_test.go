package conformance

import (
	"encoding/json"
	"net/url"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	lockAnnotation = "control-plane.alpha.kubernetes.io/leader"
	configLockPath = configsPath + "/mirror"
)

func lockRecord(holder string) object {
	return object{"holderIdentity": holder, "leaseDurationSeconds": 15, "leaderTransitions": 7,
		"acquireTime": "2001-01-01T00:00:00Z", "renewTime": oldTime}
}

// Simulate a ConfigMap with other writers. None of their data should be
// echoed or explicitly deleted by the lock's conditional merge patch.
func lockConfigMap(rv string, record object) object {
	encoded, err := json.Marshal(record)
	if err != nil {
		panic(err)
	}
	return object{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": object{"name": "mirror", "namespace": "dev", "resourceVersion": rv,
			"annotations": object{lockAnnotation: string(encoded), "unrelated": "preserve"},
			"labels":      object{"team": "admitted", "unrelated": "preserve"}},
		"data": object{"other": privateMessage}}
}

// The lock annotation is itself a serialized LeaderElectionRecord, whose
// transition field differs from the native coordination.k8s.io Lease field.
func (a *reconcileAPI) configLockWrite(rv, holder string, seconds, transitions int, acquired string, labels object) (request, object) {
	a.t.Helper()
	var r request
	var body object
	meta := object{}
	want := object{"metadata": meta}
	if rv == "" {
		r = a.expect("POST", configsPath, nil)
		if r.Request.Header.Get("Content-Type") != "application/json" {
			a.t.Fatal("expected JSON ConfigMap create")
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			a.t.Fatal(err)
		}
		want["apiVersion"], want["kind"] = "v1", "ConfigMap"
		meta["name"], meta["namespace"] = "mirror", "dev"
	} else {
		r = a.expect("PATCH", configLockPath, nil)
		body = readPatch(a.t, r.Request)
		meta["resourceVersion"] = rv
	}
	if labels != nil {
		meta["labels"] = labels
	}
	m, _ := body["metadata"].(object)
	annotations, _ := m["annotations"].(object)
	raw, _ := annotations[lockAnnotation].(string)
	meta["annotations"] = object{lockAnnotation: raw}
	if !reflect.DeepEqual(body, want) {
		a.t.Fatalf("wrong lock write %v, want %v", body, want)
	}
	var record object
	if err := json.Unmarshal([]byte(raw), &record); err != nil {
		a.t.Fatal(err)
	}
	if len(record) != 5 || record["holderIdentity"] != holder || record["leaseDurationSeconds"] != float64(seconds) || record["leaderTransitions"] != float64(transitions) {
		a.t.Fatalf("unexpected leader record %v", record)
	}
	renewed, _ := record["renewTime"].(string)
	stamp, err := time.Parse("2006-01-02T15:04:05.000000Z", renewed)
	if err != nil || time.Since(stamp).Abs() > time.Minute {
		a.t.Fatalf("invalid lock renewTime %q", renewed)
	}
	if acquired == "" {
		acquired = renewed
	}
	if record["acquireTime"] != acquired {
		a.t.Fatalf("unexpected acquireTime in %v, want %q", record, acquired)
	}
	return r, record
}

func TestLeaderElectionLock(t *testing.T) {
	binary := clientBinary(t)
	const (
		option    = " --leader-election-lock="
		custom    = option + "configmap"
		release   = " --leader-election-release-on-cancel"
		labels    = " --leader-election-label=team=ops --leader-election-label=example.org/empty="
		discovery = "/apis/lab.example/v1"
		core      = "/api/v1"
		self      = "replica-a"
	)
	desired := object{"team": "ops", "example.org/empty": ""}
	start := func(t *testing.T, args string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", args+custom, false)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	read := func(a *reconcileAPI) request {
		a.t.Helper()
		return a.expect("GET", configLockPath, nil)
	}
	t.Run("explicit-lease", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", fastElection+option+"lease", false)
		a.discover(discovery, groupDiscovery, people)
		a.createLease()
		stopManager(a, syscall.SIGTERM, a.leaderWatch())
	})
	for _, command := range []string{"manager", "operator", "rollout", "assignments"} {
		t.Run("create-"+command, func(t *testing.T) {
			args := strings.Replace(electionArgs, " --leader-elect ", custom+labels+" --leader-elect ", 1)
			if command != "manager" {
				args = strings.Replace(args, devController, "dev", 1)
			}
			a := startRuntime(t, binary, command, args, false)
			switch command {
			case "manager":
				a.discover(discovery, groupDiscovery, people)
			case "operator":
				a.discover(discovery, greetingDiscovery, greetings)
				a.discover(core, coreDiscovery, greetings)
			case "rollout":
				a.discover("/apis/apps/v1", rolloutDiscovery, deploymentPath)
			case "assignments":
				a.discover(discovery, assignmentDiscovery, assignmentPath)
			}
			read(a).reject(404)
			create, record := a.configLockWrite("", self, 15, 0, "", desired)
			create.reply(exchange{status: 201, response: lockConfigMap("created", record)})
			page := a.receive("GET", a.root)
			if page.Method != "GET" || page.URL.Path != a.root || page.URL.Query().Has("watch") {
				t.Fatalf("unexpected %s %s after acquisition", page.Method, page.URL)
			}
			stopManager(a, syscall.SIGTERM, page)
		})
	}
	t.Run("takeover-renew-release", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", fastElection+custom+labels+release, true)
		a.discover(discovery, groupDiscovery, people)
		read(a).ok(lockConfigMap("prior", lockRecord("")))
		patch, acquired := a.configLockWrite("prior", self, 3, 8, "", desired)
		patch.ok(lockConfigMap("owned", acquired))
		stream := a.leaderWatch()
		// Always refresh the opaque revision before conditional renewal.
		read(a).ok(lockConfigMap("concurrent+/=", acquired))
		renew, updated := a.configLockWrite("concurrent+/=", self, 3, 8, acquired["acquireTime"].(string), desired)
		if updated["renewTime"].(string) <= acquired["renewTime"].(string) {
			t.Fatal("renewal did not advance renewTime")
		}
		renew.ok(lockConfigMap("renewed", updated))
		stream.sendEvent("ADDED", ownerRoot("kai"))
		worker := a.get("kai")
		if err := a.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		fresh := read(a)
		disconnected(t, stream)
		disconnected(t, worker)
		fresh.ok(lockConfigMap("newer", updated))
		first, _ := a.configLockWrite("newer", "", 1, 8, "", desired)
		first.reject(409)
		read(a).ok(lockConfigMap("latest", updated))
		retry, released := a.configLockWrite("latest", "", 1, 8, "", desired)
		retry.ok(lockConfigMap("released", released))
		a.finish(false)
	})
	t.Run("standby-warmup", func(t *testing.T) {
		t.Parallel()
		a, addr, metrics := observedManager(t, binary, fastElection+custom+" --cache --leader-election-warmup", true)
		a.discover(discovery, groupDiscovery, people)
		first, page := a.receive("GET", configLockPath), a.receive("GET", people)
		if first.URL.Path == people {
			first, page = page, first
		}
		if first.Method != "GET" || first.URL.Path != configLockPath || page.Method != "GET" || page.URL.Path != people {
			t.Fatalf("unexpected startup: %s %s and %s %s", first.Method, first.URL, page.Method, page.URL)
		}
		a.checkRequest(first, nil)
		a.checkRequest(page, url.Values{"labelSelector": {label + "=true"}})
		first.ok(lockConfigMap("busy", lockRecord("peer")))
		page.ok(personList("1", repairTarget("dev")))
		stream := a.watch("1")
		next := read(a)
		checkLeaderMetrics(t, metrics, "mirror", 0)
		checkProbe(t, addr, "GET", "/readyz", 503)
		next.ok(lockConfigMap("free", lockRecord("")))
		acquire, owned := a.configLockWrite("free", self, 3, 8, "", nil)
		checkProbe(t, addr, "GET", "/readyz", 503)
		acquire.ok(lockConfigMap("mine", owned))
		held := a.patch("kai", "2", object{key: privateMessage})
		checkLeaderMetrics(t, metrics, "mirror", 1)
		checkProbe(t, addr, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, held, stream)
	})

	t.Run("lost-holder", func(t *testing.T) {
		t.Parallel()
		a := start(t, fastElection+release)
		read(a).reject(404)
		create, owned := a.configLockWrite("", self, 3, 0, "", nil)
		create.reply(exchange{status: 201, response: lockConfigMap("mine", owned)})
		stream := a.leaderWatch()
		stream.sendEvent("ADDED", ownerRoot("kai"))
		worker := a.get("kai")
		read(a).ok(lockConfigMap("taken", lockRecord("peer")))
		a.finish(true)
		disconnected(t, stream)
		disconnected(t, worker)
	})
	t.Run("conflicting-create-then-standby", func(t *testing.T) {
		t.Parallel()
		a := start(t, fastElection+release)
		read(a).reject(404)
		create, _ := a.configLockWrite("", self, 3, 0, "", nil)
		create.reject(409)
		read(a).ok(lockConfigMap("won-by-peer", lockRecord("peer")))
		select {
		case r := <-a.requests:
			t.Fatalf("unexpected %s %s during standby", r.Method, r.URL)
		case <-time.After(100 * time.Millisecond):
		}
		stopManager(a, syscall.SIGTERM)
	})
	dedicated := dedicatedElectionClient(binary, core)
	t.Run("dedicated-client", func(t *testing.T) {
		a := dedicated(t, electionArgs+custom+release, "override")
		a.discover(discovery, groupDiscovery, people)
		a.discover(core, coreDiscovery, people)
		read(a).reject(404)
		create, record := a.configLockWrite("", self, 15, 0, "", nil)
		create.reply(exchange{status: 201, response: lockConfigMap("owned", record)})
		stream := a.leaderWatch()
		stream.sendEvent("ADDED", ownerRoot("kai"))
		a.get("kai").reject(404)
		if err := a.cmd.Process.Signal(syscall.SIGINT); err != nil {
			t.Fatal(err)
		}
		read(a).ok(lockConfigMap("current", record))
		drop, released := a.configLockWrite("current", "", 1, 0, "", nil)
		drop.ok(lockConfigMap("done", released))
		a.finish(false)
		disconnected(t, stream)
	})
	for _, mode := range []string{"wrong-plural", "wrong-scope", "missing", "denied"} {
		t.Run("dedicated-"+mode, func(t *testing.T) {
			a := dedicated(t, electionArgs+custom, "")
			a.discover(discovery, groupDiscovery, people)
			row := object{"name": "configmaps", "kind": "ConfigMap", "namespaced": true}
			if mode == "wrong-plural" {
				row["name"] = "other"
			}
			if mode == "wrong-scope" {
				row["namespaced"] = false
			}
			if mode == "missing" {
				row["kind"] = "Secret"
				row["name"] = "secrets"
			}
			r := a.expect("GET", core, nil)
			if mode == "denied" {
				r.reject(403)
			} else {
				r.ok(object{"apiVersion": "v1", "kind": "APIResourceList", "groupVersion": "v1", "resources": []object{row}})
			}
			a.finish(true)
		})
	}
	for _, mode := range []string{"embedded", "wrong-code", "wrong-reason", "forbidden"} {
		t.Run("unconfirmed-absence-"+mode, func(t *testing.T) {
			a := start(t, electionArgs)
			e := exchange{}.reject(404)
			switch mode {
			case "embedded":
				e.status = 200
			case "wrong-code":
				e.response["code"] = 403
			case "wrong-reason":
				e.response["reason"] = "Forbidden"
			case "forbidden":
				e.status = 403
			}
			read(a).reply(e)
			a.finish(true)
		})
	}
	// A ConfigMap without a complete lock record is never an invitation
	// to adopt an existing object, even if its own contents look harmless.
	for _, mode := range []string{"wrong-kind", "wrong-version", "wrong-name", "wrong-namespace", "no-rv", "terminating", "missing", "malformed", "not-string", "duplicate", "no-holder", "bad-holder", "no-transitions", "negative-transitions", "bad-duration", "bad-renew", "no-acquire"} {
		t.Run("invalid-read-"+mode, func(t *testing.T) {
			a := start(t, electionArgs)
			record := lockRecord("")
			switch mode {
			case "no-holder":
				delete(record, "holderIdentity")
			case "bad-holder":
				record["holderIdentity"] = false
			case "no-transitions":
				delete(record, "leaderTransitions")
			case "negative-transitions":
				record["leaderTransitions"] = -1
			case "bad-duration":
				record["leaseDurationSeconds"] = 0
			case "bad-renew":
				record["renewTime"] = "invalid"
			case "no-acquire":
				delete(record, "acquireTime")
			}
			cm := lockConfigMap("rv", record)
			m := cm["metadata"].(object)
			annotations := m["annotations"].(object)
			switch mode {
			case "wrong-kind":
				cm["kind"] = "Secret"
			case "wrong-version":
				cm["apiVersion"] = "v2"
			case "wrong-name":
				m["name"] = "other"
			case "wrong-namespace":
				m["namespace"] = "prod"
			case "no-rv":
				delete(m, "resourceVersion")
			case "terminating":
				m["deletionTimestamp"] = deletingAt
			case "missing":
				delete(annotations, lockAnnotation)
			case "malformed":
				annotations[lockAnnotation] = "{"
			case "not-string":
				annotations[lockAnnotation] = record
			case "duplicate":
				annotations[lockAnnotation] = `{"holderIdentity":"peer",` + annotations[lockAnnotation].(string)[1:]
			}
			read(a).ok(cm)
			a.finish(true)
			if strings.Contains(string(a.output), privateMessage) {
				t.Fatal("failed lock read leaked ConfigMap data")
			}
		})
	}
	for _, mode := range []string{"new-holder", "unchanged-rv", "missing-annotation", "missing-renew", "wrong-name"} {
		t.Run("invalid-ack-"+mode, func(t *testing.T) {
			a := start(t, electionArgs)
			read(a).ok(lockConfigMap("free", lockRecord("")))
			claim, record := a.configLockWrite("free", self, 15, 8, "", nil)
			if mode == "new-holder" {
				record["holderIdentity"] = "another"
			}
			if mode == "missing-renew" {
				delete(record, "renewTime")
			}
			ack := lockConfigMap("mine", record)
			m := ack["metadata"].(object)
			switch mode {
			case "unchanged-rv":
				m["resourceVersion"] = "free"
			case "missing-annotation":
				delete(m, "annotations")
			case "wrong-name":
				m["name"] = "wrong"
			}
			claim.ok(ack)
			a.finish(true)
		})
	}
	for name, args := range map[string]string{
		"without-election":       devController + " --watch" + custom,
		"lease-without-election": devController + " --watch" + option + "lease",
		"missing":                electionArgs + " --leader-election-lock",
		"empty":                  electionArgs + option, "unsupported": electionArgs + option + "endpoints",
		"wrong-case": electionArgs + option + "ConfigMap", "duplicate": electionArgs + custom + custom,
		"mixed": electionArgs + custom + option + "lease",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", args, false).finish(true) })
	}
}
