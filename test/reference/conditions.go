package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metavalidation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	validationfield "k8s.io/apimachinery/pkg/util/validation/field"
	kjson "sigs.k8s.io/json"
)

// Conditions keeps Kubernetes' typed condition operations and the original
// wire fields together. A merge patch replaces the entire conditions array,
// so dropping another controller's fields here would lose data.
type Conditions struct {
	items []metav1.Condition
	wire  map[string]map[string]any
}

func validCondition(c metav1.Condition) error {
	if !utf8.ValidString(c.Message) || c.LastTransitionTime.UTC().Year() < 1 || c.LastTransitionTime.UTC().Year() > 9999 {
		return fmt.Errorf("invalid condition message or timestamp")
	}
	return metavalidation.ValidateCondition(c, validationfield.NewPath("status", "conditions")).ToAggregate()
}

// ConditionsFor reads an object's status without changing it. An absent or
// null status/conditions means no conditions. Ambiguous entries fail closed.
func ConditionsFor(obj *Object) (*Conditions, error) {
	var doc *struct {
		Status *struct {
			Conditions []json.RawMessage `json:"conditions"`
		} `json:"status"`
	}
	if obj == nil || !utf8.Valid(obj.Raw) {
		return nil, fmt.Errorf("expected a JSON object")
	}
	if errs, err := kjson.UnmarshalStrict(obj.Raw, &doc, kjson.DisallowDuplicateFields); err != nil || len(errs) != 0 || doc == nil {
		return nil, fmt.Errorf("malformed status or conditions")
	}
	c := &Conditions{wire: make(map[string]map[string]any)}
	if doc.Status == nil {
		return c, nil
	}
	for i, raw := range doc.Status.Conditions {
		var item metav1.Condition
		var fields map[string]json.RawMessage
		errs, err := kjson.UnmarshalStrict(raw, &item, kjson.DisallowDuplicateFields)
		if err != nil || len(errs) != 0 || json.Unmarshal(raw, &fields) != nil ||
			len(fields["message"]) == 0 || string(fields["message"]) == "null" || string(fields["observedGeneration"]) == "null" {
			return nil, fmt.Errorf("malformed condition at index %d", i)
		}
		if err := validCondition(item); err != nil {
			return nil, err
		}
		if _, exists := c.wire[item.Type]; exists {
			return nil, fmt.Errorf("duplicate condition type %q", item.Type)
		}
		c.items = append(c.items, item)
		c.wire[item.Type] = make(map[string]any, len(fields))
		for name, value := range fields {
			c.wire[item.Type][name] = value
		}
	}
	return c, nil
}

func (c *Conditions) Find(kind string) (metav1.Condition, bool) {
	if value := meta.FindStatusCondition(c.items, kind); value != nil {
		return *value, true
	}
	return metav1.Condition{}, false
}

// Set appends a new type or updates it in place. Only a change of status
// advances lastTransitionTime. A zero input time uses the current UTC time.
func (c *Conditions) Set(next metav1.Condition) (bool, error) {
	if next.LastTransitionTime.IsZero() {
		next.LastTransitionTime = metav1.NewTime(time.Now().UTC().Truncate(time.Microsecond))
	}
	if err := validCondition(next); err != nil {
		return false, err
	}
	previous, found := c.Find(next.Type)
	if !meta.SetStatusCondition(&c.items, next) {
		return false, nil
	}
	if c.wire == nil {
		c.wire = make(map[string]map[string]any)
	}
	if !found {
		c.wire[next.Type] = make(map[string]any)
	}
	row := c.wire[next.Type]
	row["type"], row["status"] = next.Type, next.Status
	row["reason"], row["message"] = next.Reason, next.Message
	row["observedGeneration"] = next.ObservedGeneration
	if !found || previous.Status != next.Status {
		// metav1.Time's default marshaler would truncate fractional seconds.
		row["lastTransitionTime"] = next.LastTransitionTime.UTC().Format(time.RFC3339Nano)
	}
	return true, nil
}

func (c *Conditions) Remove(kind string) bool {
	delete(c.wire, kind)
	return meta.RemoveStatusCondition(&c.items, kind)
}

// Status returns a detached status fragment for OperatorClient.PatchStatus.
// Add any other managed status fields to the returned map before patching.
func (c *Conditions) Status() map[string]any {
	rows := make([]map[string]any, len(c.items))
	for i, item := range c.items {
		fields := c.wire[item.Type]
		row := make(map[string]any, len(fields))
		for k, value := range fields {
			if raw, ok := value.(json.RawMessage); ok {
				value = json.RawMessage(bytes.Clone(raw))
			}
			row[k] = value
		}
		rows[i] = row
	}
	return map[string]any{"conditions": rows}
}
