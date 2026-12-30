package conformance

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestClientOwner(t *testing.T) {
	binary := clientBinary(t)
	const (
		owner      = " --owner=lab.example/v1,Person,dev,kai"
		child      = " v1 ConfigMap --namespace=dev --name=site"
		set        = "set-owner" + child + owner
		remove     = "remove-owner" + child + owner
		controlled = " --controller"
		block      = " --block-owner-deletion="
		discovery  = "/apis/lab.example/v1"
		endpoint   = configsPath + "/site"
	)
	parent := ownerRoot("kai")
	ref := func(name string) object {
		r := controllerRef(ownerRoot(name))
		delete(r, "controller")
		return r
	}
	// The controller may update these two options, but every other property
	// of the existing reference survives, including exact large JSON numbers.
	with := func(r object, fields object) object {
		out := object{}
		for k, v := range r {
			out[k] = v
		}
		for k, v := range fields {
			out[k] = v
		}
		return out
	}
	extended := object{"example": object{"id": int64(9007199254740993), "keep": []any{nil, true}}}
	ordinary := ref("kai")
	elevated := with(ordinary, object{"controller": true, "blockOwnerDeletion": true})
	first, last := with(ref("first"), extended), ref("last")
	other := with(ref("foreign"), object{"controller": true})
	full := with(ordinary, extended)
	fullController := with(elevated, extended)
	obj := func(rv string, refs []object) object {
		p := indexedConfig("site", rv)
		p["data"] = object{"message": "preserve"}
		if refs != nil {
			p["metadata"].(object)["ownerReferences"] = refs
		}
		return p
	}
	start := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "client", flags, false)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	lookup := func(t *testing.T, flags string, p object) *reconcileAPI {
		t.Helper()
		a := start(t, flags)
		a.get("kai").ok(p)
		a.discover("/api/v1", coreDiscovery, configsPath)
		return a
	}
	write := func(a *reconcileAPI, path string, refs []object) request {
		a.t.Helper()
		return operatorMutation(a, "PATCH", path, object{"metadata": object{"resourceVersion": "73", "ownerReferences": refs}})
	}
	finish := func(a *reconcileAPI, changed bool, p object) {
		a.t.Helper()
		a.finish(false)
		b, err := json.Marshal(object{"changed": changed, "object": p})
		if err != nil {
			a.t.Fatal(err)
		}
		checkClientJSON(a.t, a.output, string(b))
	}
	// A nil "after" means no write. Removing the last reference must send
	// an explicit empty array in the merge patch.
	for name, tc := range map[string]struct {
		args          string
		before, after []object
	}{
		"ordinary":             {set, nil, []object{ordinary}},
		"controller":           {set + controlled, []object{first}, []object{first, elevated}},
		"block-ordinary":       {set + block + "true", nil, []object{with(ordinary, object{"blockOwnerDeletion": true})}},
		"block-false":          {set + block + "false", []object{ordinary}, []object{with(ordinary, object{"blockOwnerDeletion": false})}},
		"override-controller":  {set + block + "false" + controlled, nil, []object{with(elevated, object{"blockOwnerDeletion": false})}},
		"other-controller":     {set, []object{other}, []object{other, ordinary}},
		"promote":              {set + controlled, []object{first, full, last}, []object{first, fullController, last}},
		"demote":               {set, []object{first, fullController, last}, []object{first, full, last}},
		"replace-block":        {set + controlled + block + "false", []object{fullController}, []object{with(fullController, object{"blockOwnerDeletion": false})}},
		"unchanged":            {set, []object{full}, nil},
		"explicit-false":       {set, []object{with(ordinary, object{"controller": false})}, nil},
		"unchanged-controller": {set + controlled, []object{fullController}, nil},
		"remove":               {remove, []object{first, full, last}, []object{first, last}},
		"remove-any":           {remove, []object{elevated}, []object{}},
		"remove-controller":    {remove + controlled, []object{first, elevated}, []object{first}},
		"absent":               {remove, []object{first}, nil},
		"absent-controller":    {remove + controlled, []object{other}, nil},
		"keep-noncontroller":   {remove + controlled, []object{ordinary}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			a := lookup(t, tc.args, parent)
			p := obj("73", tc.before)
			a.get("site").ok(p)
			if tc.after != nil {
				p = obj("74", tc.after)
				p["metadata"].(object)["annotations"] = object{"admission": "added"}
				write(a, endpoint, tc.after).ok(p)
			}
			finish(a, tc.after != nil, p)
		})
	}
	t.Run("cluster-to-namespaced", func(t *testing.T) {
		a := startRuntime(t, binary, "client", "set-owner"+child+" --owner=v1,Namespace,-,dev", false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.get("dev").ok(object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "dev", "uid": "ns1", "resourceVersion": "3"}})
		// Core discovery is shared by the two operations.
		a.expect("GET", endpoint, nil).ok(obj("73", nil))
		refs := []object{{"apiVersion": "v1", "kind": "Namespace", "name": "dev", "uid": "ns1"}}
		result := obj("74", refs)
		write(a, endpoint, refs).ok(result)
		finish(a, true, result)
	})
	terminating := func(p object) object { p["metadata"].(object)["deletionTimestamp"] = deletingAt; return p }
	t.Run("cleanup", func(t *testing.T) {
		a := lookup(t, remove, terminating(ownerRoot("kai")))
		a.get("site").ok(terminating(obj("73", []object{ordinary})))
		result := terminating(obj("74", nil))
		write(a, endpoint, []object{}).ok(result)
		finish(a, true, result)
	})
	t.Run("reject-demoted-instead-of-removed", func(t *testing.T) {
		// An ordinary reference present before a controller-only removal
		// is a no-op. A controller removed by PATCH must disappear entirely.
		a := lookup(t, remove+controlled, parent)
		a.get("site").ok(obj("73", []object{first, elevated}))
		write(a, endpoint, []object{first}).ok(obj("74", []object{first, ordinary}))
		a.finish(true)
	})
	t.Run("reject-owner-list-case", func(t *testing.T) {
		a := lookup(t, set+controlled, parent)
		p := obj("73", []object{ordinary})
		p["metadata"].(object)["OwnerReferences"] = []object{other}
		a.get("site").ok(p)
		a.finish(true)
	})
	for name, refs := range map[string][]object{
		"controller-case":       {with(elevated, object{"Controller": false})},
		"other-controller-case": {ordinary, with(first, object{"Controller": true})},
		"duplicate-name":        {first, with(first, object{"uid": "other-uid"})},
		"foreign-controller":    {other},
		"stale":                 {with(ordinary, object{"uid": "replaced"})},
		"old-version":           {with(ordinary, object{"apiVersion": "lab.example/v1beta1"})},
		"duplicate":             {ordinary, ordinary},
		"duplicate-uid":         {first, with(last, object{"uid": first["uid"]})},
		"ambiguous":             {elevated, other},
		"impersonated":          {with(ordinary, object{"name": "other"})},
		"incomplete":            {with(first, object{"uid": ""})},
	} {
		t.Run("reject-"+name, func(t *testing.T) {
			a := lookup(t, set+controlled, parent)
			a.get("site").ok(obj("73", refs))
			a.finish(true)
		})
	}
	for _, reason := range []string{"absent", "terminating", "stale-uid", "wrong-name"} {
		t.Run("reject-owner-"+reason, func(t *testing.T) {
			a := start(t, set)
			r := a.get("kai")
			switch reason {
			case "absent":
				r.reject(404)
			case "terminating":
				r.ok(terminating(ownerRoot("kai")))
			case "stale-uid":
				p := ownerRoot("kai")
				delete(p["metadata"].(object), "uid")
				r.ok(p)
			case "wrong-name":
				r.ok(ownerRoot("other"))
			}
			a.finish(true)
		})
	}
	for _, reason := range []string{"absent", "terminating", "same-uid", "conflict", "replaced", "no-relation", "not-removed"} {
		t.Run("reject-child-"+reason, func(t *testing.T) {
			flags := set
			before, after := []object(nil), []object{ordinary}
			if reason == "not-removed" {
				flags = remove
				before, after = after, []object{}
			}
			a := lookup(t, flags, parent)
			r := a.get("site")
			switch reason {
			case "absent":
				r.reject(404)
			case "terminating":
				r.ok(terminating(obj("73", nil)))
			case "same-uid":
				p := obj("73", nil)
				p["metadata"].(object)["uid"] = ordinary["uid"]
				r.ok(p)
			default:
				r.ok(obj("73", before))
				patch := write(a, endpoint, after)
				switch reason {
				case "conflict":
					patch.reject(409)
				case "replaced":
					p := obj("74", after)
					p["metadata"].(object)["uid"] = "replacement"
					patch.ok(p)
				default:
					patch.ok(obj("74", before))
				}
			}
			a.finish(true)
		})
	}
	for name, args := range map[string]string{
		"missing":          "set-owner" + child,
		"duplicate":        set + owner,
		"controller-twice": set + controlled + controlled,
		"controller-value": set + controlled + "=false",
		"block-twice":      set + block + "true" + block + "false",
		"block-value":      set + block + "yes",
		"remove-block":     remove + block + "false",
		"dry-run":          set + " --dry-run",
		"subresource":      set + " --subresource=status",
		"extra":            set + ",other",
		"missing-name":     strings.TrimSuffix(set, ",kai"),
		"unsafe-name":      set + "/x",
		"cluster-child":    "set-owner v1 Namespace --name=site" + owner,
		"cross-namespace":  strings.Replace(set, ",dev,", ",prod,", 1),
		"wildcard":         strings.Replace(set, ",dev,", ",*,", 1),
		"self":             "set-owner " + personArgs + " --name=kai" + owner,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "client", args, false).finish(true) })
	}
}
