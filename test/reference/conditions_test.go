package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const oldCondition = `{"type":"Ready","status":"Unknown","lastTransitionTime":"2026-02-01T04:05:06.123456789+01:00","reason":"Pending","message":"","custom":{"number":900719925474099312345}}`
const foreignCondition = `{"type":"demo.io/Started","status":"True","lastTransitionTime":"2026-01-01T00:00:00Z","reason":"Running","message":"ok","extension":1.230000000000000000000045}`

func conditionRoot(conditions string) *Object {
	return &Object{Raw: json.RawMessage(`{"status":{"other":true,"conditions":[` + conditions + `]}}`)}
}

func conditionWire(t *testing.T, c *Conditions) string {
	t.Helper()
	raw, err := json.Marshal(c.Status())
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestConditionsTransitions(t *testing.T) {
	obj := conditionRoot(foreignCondition + "," + oldCondition)
	c, err := ConditionsFor(obj)
	if err != nil {
		t.Fatal(err)
	}
	old, ok := c.Find("Ready")
	if !ok || old.Status != metav1.ConditionUnknown || old.LastTransitionTime.Nanosecond() != 123456789 {
		t.Fatal(old)
	}
	want := old
	want.LastTransitionTime = metav1.NewTime(time.Date(2026, 8, 7, 1, 2, 3, 123456789, time.UTC))
	if changed, err := c.Set(want); changed || err != nil {
		t.Fatalf("new time alone is not a transition: %v, %v", changed, err)
	}
	want.Reason, want.Message, want.ObservedGeneration = "Waiting:Storage", "still waiting", 19
	if changed, err := c.Set(want); !changed || err != nil {
		t.Fatal(changed, err)
	}
	got, _ := c.Find("Ready")
	if got.Reason != want.Reason || got.Message != want.Message || got.ObservedGeneration != 19 || !got.LastTransitionTime.Equal(&old.LastTransitionTime) {
		t.Fatalf("unexpected change: %#v", got)
	}
	raw := conditionWire(t, c)
	for _, token := range []string{"2026-02-01T04:05:06.123456789+01:00", "900719925474099312345", "1.230000000000000000000045"} {
		if !strings.Contains(raw, token) {
			t.Fatalf("lost %q in %s", token, raw)
		}
	}
	if strings.Contains(raw, "other") || strings.Index(raw, "demo.io/Started") > strings.Index(raw, "Ready") {
		t.Fatal(raw)
	}
	want.Status = metav1.ConditionFalse
	if changed, err := c.Set(want); !changed || err != nil || !strings.Contains(conditionWire(t, c), "2026-08-07T01:02:03.123456789Z") {
		t.Fatal(changed, err, conditionWire(t, c))
	}
	if !c.Remove("Ready") || c.Remove("Ready") || !c.Remove("demo.io/Started") || conditionWire(t, c) != `{"conditions":[]}` {
		t.Fatal(conditionWire(t, c))
	}
	if !strings.Contains(string(obj.Raw), oldCondition) {
		t.Fatal("source mutated")
	}
}

func TestConditionsInsert(t *testing.T) {
	for _, raw := range []string{`{}`, `{"status":null}`, `{"status":{}}`, `{"status":{"conditions":null}}`} {
		c, err := ConditionsFor(&Object{Raw: json.RawMessage(raw)})
		if err != nil {
			t.Fatal(err)
		}
		next := metav1.Condition{Type: "Ready", Status: metav1.ConditionTrue, Reason: "OK"}
		if changed, err := c.Set(next); !changed || err != nil {
			t.Fatal(changed, err)
		}
		have, ok := c.Find("Ready")
		if !ok || have.LastTransitionTime.IsZero() {
			t.Fatal(have)
		}
		again, err := ConditionsFor(&Object{Raw: json.RawMessage(`{"status":` + conditionWire(t, c) + `}`)})
		if err != nil {
			t.Fatal(err)
		}
		if changed, err := again.Set(next); changed || err != nil {
			t.Fatal(changed, err)
		}
	}
}

func TestConditionsRejectMalformedInput(t *testing.T) {
	for _, raw := range []string{
		`null`, `[]`, `{"status":[]}`, `{"status":{"conditions":{}}}`, `{"status":{"conditions":false}}`,
		`{"status":null,"status":{"conditions":[]}}`, `{"status":{"conditions":null,"conditions":[]}}`,
	} {
		if _, err := ConditionsFor(&Object{Raw: json.RawMessage(raw)}); err == nil {
			t.Fatal(raw)
		}
	}
	for _, entry := range []string{
		`{}`, `null`, oldCondition + "," + oldCondition,
		strings.Replace(oldCondition, `"type":"Ready"`, `"type":"Bad Type"`, 1),
		strings.Replace(oldCondition, `"type":"Ready"`, `"type":"Ready","type":"Another"`, 1),
		strings.Replace(oldCondition, "Unknown", "true", 1),
		strings.Replace(oldCondition, "2026-02-01", "2026-02-30", 1),
		strings.Replace(oldCondition, "Pending", "Bad:", 1),
		strings.Replace(oldCondition, `"message":"",`, "", 1),
		strings.Replace(oldCondition, `"message":""`, `"message":null`, 1),
		strings.Replace(oldCondition, `"custom"`, `"observedGeneration":-1,"custom"`, 1),
		strings.Replace(oldCondition, `"custom"`, `"observedGeneration":null,"custom"`, 1),
	} {
		if _, err := ConditionsFor(conditionRoot(entry)); err == nil {
			t.Fatalf("accepted %s", entry)
		}
	}
	c, err := ConditionsFor(conditionRoot(oldCondition))
	if err != nil {
		t.Fatal(err)
	}
	before := conditionWire(t, c)
	next, _ := c.Find("Ready")
	next.Message = strings.Repeat("x", 32769)
	if changed, err := c.Set(next); changed || err == nil || conditionWire(t, c) != before {
		t.Fatal("invalid update should be atomic")
	}
}
