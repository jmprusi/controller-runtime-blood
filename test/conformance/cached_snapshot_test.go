package conformance

import (
	"strconv"
	"testing"
)

// Duplicate LIST entries exercise the distinction between admitting work and
// retaining the last object. A duplicate RV updates the observation used by
// the next comparison, but cannot independently put an idle key on the queue.
func TestCachedSnapshot(t *testing.T) {
	binary := clientBinary(t)
	synced := configMap("kai", "v1", "first", "first")
	duplicate := configMap("kai", "v1", "changed", "first")
	drift := configMap("kai", "v2", "changed", "first")
	disabled := configMap("kai", "v1", "changed", "first")
	disabled["metadata"].(object)["labels"] = object{label: "false"}
	replacement := configMap("kai", "v2", "changed", "first")
	replacement["metadata"].(object)["uid"] = "new-uid"
	cases := []struct {
		name   string
		items  []object
		writes []exchange
		fail   bool
	}{
		{"converged-then-drift", []object{synced, drift}, []exchange{patch("kai", "v2", "changed")}, false},
		{"drift-then-converged", []object{drift, configMap("kai", "v3", "changed", "changed")}, nil, false},
		{"enabled", []object{disabled, drift}, []exchange{patch("kai", "v2", "changed")}, false},
		{"disabled", []object{drift, disabled}, nil, false},
		{"duplicate-quiet", []object{synced, duplicate}, nil, false},
		{"duplicate-then-identical-drift", []object{synced, duplicate, drift}, nil, false},
		{"duplicate-then-new-uid", []object{synced, duplicate, replacement}, []exchange{patch("kai", "v2", "changed")}, false},
		{"duplicate-then-changed-input", []object{synced, duplicate, drift, configMap("kai", "v3", "", "first")}, []exchange{patch("kai", "v3", "")}, false},
		{"duplicate-after-queued", []object{drift, configMap("kai", "v2", "last", "first")}, []exchange{patch("kai", "v2", "last")}, false},
		{"retain-latest-revision", []object{drift, configMap("kai", "v4", "changed", "first")}, []exchange{patch("kai", "v4", "changed")}, false},
		{"missing-version-before-drain", []object{drift, configMap("quiet", "", "done", "done")}, nil, true},
	}
	for _, tc := range cases {
		t.Run("legacy-"+tc.name, func(t *testing.T) {
			steps := append([]exchange{list(tc.items...)}, tc.writes...)
			runArgs(t, binary, []string{"--cache"}, tc.fail, steps...)
		})
		t.Run("paged-"+tc.name, func(t *testing.T) {
			a := startReconcile(t, binary, "v1 ConfigMap --namespace=sample --cache", false)
			a.discover("/api/v1", coreDiscovery, base)
			cursor := ""
			for i, item := range tc.items {
				page := snapshot("collection", item).response
				call := a.page(cursor)
				if i+1 < len(tc.items) {
					cursor = "next/" + strconv.Itoa(i)
					page["metadata"].(object)["continue"] = cursor
				}
				call.ok(page)
			}
			for _, write := range tc.writes {
				a.respond(write)
			}
			a.finish(tc.fail)
		})
	}

	t.Run("namespace-and-policy", func(t *testing.T) {
		a := startReconcile(t, binary, personVersion+" Person --namespace=* --cache --controller=message --controller=owner", false)
		a.discover("/apis/lab.example/v1", groupDiscovery, allPeople)
		spec := object{"message": "ok", "owner": "team"}
		dev := personObject("kai", "v1", spec, object{key: "ok", ownerKey: "team"})
		prod := inNamespace("prod", personObject("kai", "v1", spec, object{key: "ok"}))
		first := personList("collection", dev)
		first["metadata"].(object)["continue"] = "next"
		a.page("").ok(first)
		a.page("next").ok(personList("collection", prod))
		scopedPeople(a, "prod").patch("kai", "v1", object{ownerKey: "team"}).ok(prod)
		a.finish(false)
	})

	t.Run("expired-continuation-discards-quiet-and-queued", func(t *testing.T) {
		a := startReconcile(t, binary, "v1 ConfigMap --namespace=sample --cache", false)
		a.discover("/api/v1", coreDiscovery, base)
		first := snapshot("old", synced, configMap("other", "old", "discard", nil)).response
		first["metadata"].(object)["continue"] = "expired"
		a.page("").ok(first)
		a.page("expired").reject(410)
		// The new snapshot's first kai must be admitted even though the
		// discarded page used the same key and item resourceVersion.
		a.page("").ok(snapshot("new", duplicate).response)
		a.respond(patch("kai", "v1", "changed"))
		a.finish(false)
	})
}
