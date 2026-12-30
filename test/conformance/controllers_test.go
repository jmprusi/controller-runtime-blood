package conformance

import "testing"

func testControllers(t *testing.T, binary string) {
	const (
		owner = "mirror.blood.dev/owner"
		msg   = "--controller=message"
		who   = "--controller=owner"
	)
	both := []string{msg, who}
	cached := []string{who, "--cache", "--workers=2", msg}
	live := []string{who, "--watch", msg, "--cache"}
	pair := func(rv string, data, annotations object) object {
		cm := configMap("a", rv, nil, nil)
		cm["data"] = data
		cm["metadata"].(object)["annotations"] = annotations
		return cm
	}
	write := func(rv string, annotations any) exchange {
		p := patch("a", rv, nil)
		p.patch["metadata"].(object)["annotations"] = annotations
		return p
	}
	input := pair("1", object{"owner": "team", "message": "hi"}, object{owner: "old", key: "old", "keep": "me"})
	one := list(input)
	current := read("a", input)
	merged := write("1", object{owner: "team", key: "hi"})
	// Only owner changes, and its new value is already converged. The event
	// should still reevaluate the message drift in the same informer snapshot.
	old := pair("1", object{"owner": "x", "message": "hi"}, object{owner: "x"})
	updated := pair("3", object{"owner": "y", "message": "hi"}, object{owner: "y"})
	for _, tc := range []struct {
		name  string
		flags []string
		fail  bool
		steps []exchange
	}{
		{"unknown", []string{"--controller=unknown"}, true, nil},
		{"duplicate", []string{who, msg, who}, true, nil},
		{"default-message", nil, false, []exchange{one, current, write("1", object{key: "hi"})}},
		{"owner-only", []string{who}, false, []exchange{one, current, write("1", object{owner: "team"})}},
		{"shared-read-and-write", both, false, []exchange{one, current, merged}},
		{"cached-reverse-order", cached, false, []exchange{one, merged}},
		{"clear-last-two", cached, false, []exchange{
			list(pair("1", object{}, object{owner: "old", key: "old"})), write("1", nil),
		}},
		{"empty-and-remove", cached, false, []exchange{
			list(pair("1", object{"owner": ""}, object{key: "old", "keep": "me"})), write("1", object{owner: "", key: nil}),
		}},
		{"retry-recomputes-both", cached, false, []exchange{
			one, merged.reject(409), read("a", pair("2", object{"owner": "live"}, object{owner: "old", key: "obsolete", "keep": "me"})),
			write("2", object{owner: "live", key: nil}),
		}},
		{"shared-watch", live, true, []exchange{
			snapshot("2"), batch("2", event("ADDED", pair("3", object{"owner": "x", "message": "hi"}, object{}))),
			write("3", object{owner: "x", key: "hi"}), watch("3").reject(403),
		}},
		{"predicate-union", live, true, []exchange{
			snapshot("2", old), write("1", object{key: "hi"}), batch("2", event("MODIFIED", updated)),
			write("3", object{key: "hi"}), watch("3").reject(403),
		}},
		{"unregistered-field", []string{msg, "--cache", "--watch"}, true, []exchange{
			snapshot("2", old), write("1", object{key: "hi"}), batch("2", event("MODIFIED", updated)), watch("3").reject(403),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) { runArgs(t, binary, tc.flags, tc.fail, tc.steps...) })
	}
}
