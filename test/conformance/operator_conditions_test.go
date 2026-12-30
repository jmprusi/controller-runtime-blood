package conformance

import (
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"
)

func TestOperatorConditions(t *testing.T) {
	binary := clientBinary(t)
	const (
		statusPath = greetings + "/kai/status"
		unchanged  = "2024-02-29T19:58:00.123400+02:00"
	)
	start := func(t *testing.T, root object) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "operator", "dev --conditions", false)
		a.discover("/apis/lab.example/v1", greetingDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots", root))
		return a
	}
	condition := func(kind, state, reason, message string) object {
		return object{"type": kind, "status": state, "reason": reason, "message": message, "lastTransitionTime": unchanged}
	}
	other := func(kind string) object {
		c := condition(kind, "Unknown", "Waiting", "")
		c["custom"] = object{"id": json.Number("9007199254740993"), "data": []any{nil, "é"}}
		return c
	}
	ready := func(reason string) object {
		state, note := "False", "Greeting requires spec.message"
		switch reason {
		case "Reconciled":
			state, note = "True", "ConfigMap is ready"
		case "NameConflict":
			note = "ConfigMap is owned by another resource"
		}
		c := condition("Ready", state, reason, note)
		c["observedGeneration"] = 3
		return c
	}
	// The merge patch replaces a whole list. Compare the entire request,
	// including unknown fields and exact large numbers in other conditions.
	patch := func(a *reconcileAPI, rv, reason string, want []object, transition int) request {
		a.t.Helper()
		r := a.expect("PATCH", statusPath, nil)
		raw, err := io.ReadAll(r.Body)
		if err != nil || r.Request.Header.Get("Content-Type") != "application/merge-patch+json" {
			a.t.Fatalf("invalid condition patch: %v", err)
		}
		if transition >= 0 {
			var wire struct {
				Status struct {
					Conditions []struct{ LastTransitionTime string }
				}
			}
			if err := json.Unmarshal(raw, &wire); err != nil || len(wire.Status.Conditions) <= transition {
				a.t.Fatalf("missing Ready condition in %s", raw)
			}
			value := wire.Status.Conditions[transition].LastTransitionTime
			ts, err := time.Parse(time.RFC3339Nano, value)
			if err != nil || time.Since(ts).Abs() > time.Minute || !strings.HasSuffix(value, "Z") || len(value) > len("2000-01-01T00:00:00.123456Z") {
				a.t.Fatalf("invalid transition time %q", value)
			}
			want[transition]["lastTransitionTime"] = value
		}
		status := greetingStatus(3, reason)
		status["conditions"] = want
		b, err := json.Marshal(object{"metadata": object{"resourceVersion": rv}, "status": status})
		if err != nil {
			a.t.Fatal(err)
		}
		checkClientJSON(a.t, raw, string(b))
		return r
	}
	for name, initial := range map[string]any{
		"missing": nil, "null-status": nil, "null-conditions": object{"conditions": nil}, "empty": object{"conditions": []object{}},
	} {
		t.Run(name, func(t *testing.T) {
			root := greeting("kai", "1", nil)
			if name != "missing" {
				root["status"] = initial
			}
			a := start(t, root)
			patch(a, "1", "InvalidSpec", []object{ready("InvalidSpec")}, 0).ok(root)
			a.finish(false)
		})
	}
	t.Run("append-when-summary-matches", func(t *testing.T) {
		root := greeting("kai", "1", nil)
		s := greetingStatus(3, "InvalidSpec")
		s["conditions"] = []object{other("Available")}
		root["status"] = s
		a := start(t, root)
		patch(a, "1", "InvalidSpec", []object{other("Available"), ready("InvalidSpec")}, 1).ok(root)
		a.finish(false)
	})
	t.Run("same-state-new-reason", func(t *testing.T) {
		root := greeting("kai", "1", privateMessage, greetingFinalizer)
		old := ready("InvalidSpec")
		old["observedGeneration"], old["extra"] = 1, json.Number("9007199254740993")
		root["status"] = object{"conditions": []object{other("First"), old, other("Last")}}
		a := start(t, root)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", configsPath+"/kai", nil).ok(indexedConfig("kai", "2"))
		want := ready("NameConflict")
		want["extra"] = old["extra"]
		patch(a, "1", "NameConflict", []object{other("First"), want, other("Last")}, -1).ok(root)
		a.finish(false)
	})
	t.Run("false-to-true", func(t *testing.T) {
		root := greeting("kai", "1", privateMessage, greetingFinalizer)
		root["status"] = object{"conditions": []object{ready("InvalidSpec")}}
		a := start(t, root)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", configsPath+"/kai", nil).ok(greetingConfig(root, "2", privateMessage))
		patch(a, "1", "Reconciled", []object{ready("Reconciled")}, 0).ok(root)
		a.finish(false)
	})
	t.Run("conflict-rereads-condition", func(t *testing.T) {
		root := greeting("kai", "1", nil)
		a := start(t, root)
		patch(a, "1", "InvalidSpec", []object{ready("InvalidSpec")}, 0).reject(409)
		latest := greeting("kai", "2", nil)
		latest["status"] = object{"conditions": []object{other("Other"), ready("NameConflict")}}
		a.get("kai").ok(latest)
		patch(a, "2", "InvalidSpec", []object{other("Other"), ready("InvalidSpec")}, -1).ok(latest)
		a.finish(false)
	})
	t.Run("converged", func(t *testing.T) {
		root := greeting("kai", "1", nil)
		s := greetingStatus(3, "InvalidSpec")
		s["conditions"] = []object{other("Other"), ready("InvalidSpec")}
		root["status"] = s
		start(t, root).finish(false)
	})
	for name, conditions := range map[string]any{
		"object": object{}, "null-entry": []any{nil}, "duplicate-ready": []object{ready("InvalidSpec"), ready("Reconciled")}, "duplicate-other": []object{other("Other"), other("Other")},
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			root := greeting("kai", "1", nil)
			root["status"] = object{"conditions": conditions}
			start(t, root).finish(true)
		})
	}
	for field, value := range map[string]any{"type": "", "status": "true", "reason": "", "message": 1, "lastTransitionTime": "2024-02-31T12:00:00Z", "observedGeneration": -1} {
		t.Run("invalid-"+field, func(t *testing.T) {
			root := greeting("kai", "1", nil)
			c := other("Other")
			c[field] = value
			root["status"] = object{"conditions": []object{c}}
			start(t, root).finish(true)
		})
	}
	for _, flags := range []string{"--conditions=true", "--conditions --conditions"} {
		t.Run("invalid-"+flags, func(t *testing.T) { startRuntime(t, binary, "operator", "dev "+flags, false).finish(true) })
	}
}
