package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const transformFixture = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"x","namespace":"dev","uid":"original","generation":1,"resourceVersion":"23","labels":{"source":"old"},"managedFields":[{"manager":"writer"}],"finalizers":["keep"],"ownerReferences":[{"apiVersion":"v1","kind":"Pod","name":"parent","uid":"pod","blockOwnerDeletion":true}]},"data":{"status":"nested","fraction":1.23000000000000000001,"large":1234567890123456789012345},"status":{"value":"discard"}}`

func TestCacheTransformCallback(t *testing.T) {
	b := Binding{resource: Resource{"v1", "ConfigMap", "dev"}, stripManagedFields: true}
	raw := json.RawMessage(transformFixture)
	var returned json.RawMessage
	b.transform = &cacheTransform{apply: func(obj *Object) (json.RawMessage, error) {
		if obj.ManagedFields != nil || bytes.Contains(obj.Raw, []byte("managedFields")) {
			t.Fatal("callback received unstripped metadata")
		}
		returned = bytes.Replace(obj.Raw, []byte(`"old"`), []byte(`"new"`), 1)
		obj.Name = "changed"
		obj.Raw[0] = '?'
		return returned, nil
	}}
	obj, err := b.observedObject(raw, false, false)
	if err != nil {
		t.Fatal(err)
	}
	returned[0] = '?'
	if obj.Name != "x" || obj.Labels["source"] != "new" || !bytes.Contains(obj.Raw, []byte(`"source":"new"`)) || obj.Raw[0] != '{' || string(raw) != transformFixture {
		t.Fatal("raw and decoded callback views diverged or aliased")
	}
	b.transform = stripStatusTransform
	obj, err = b.observedObject(raw, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(obj.Raw), "discard") || !strings.Contains(string(obj.Raw), `"status":"nested"`) || !strings.Contains(string(obj.Raw), "1.23000000000000000001") || !strings.Contains(string(obj.Raw), "1234567890123456789012345") {
		t.Fatalf("unexpected status projection %s", obj.Raw)
	}
}

func TestCacheTransformProtection(t *testing.T) {
	b := Binding{resource: Resource{"v1", "ConfigMap", "dev"}, stripManagedFields: true}
	for _, tc := range [][2]string{
		{`"x"`, `"moved"`}, {`"dev"`, `"prod"`}, {`"original"`, `"replacement"`}, {`"23"`, `"24"`},
		{`"ConfigMap"`, `"Pod"`}, {`"generation":1`, `"generation":2`}, {`"keep"`, `"changed"`},
		{`"blockOwnerDeletion":true`, `"blockOwnerDeletion":false`}, {`"parent"`, `"other"`},
		{`"name":"x"`, `"name":"x","deletionTimestamp":"2026-03-01T10:00:00Z"`},
		{`"name":"x"`, `"name":"x","managedFields":null`},
		{`"name":"x"`, `"name":"x","n\u0061me":"x"`},
		{`"source":"old"`, `"source":"new","source":"old"`},
		{`"data"`, `"data":null,"data"`},
	} {
		b.transform = &cacheTransform{apply: func(obj *Object) (json.RawMessage, error) {
			return bytes.Replace(obj.Raw, []byte(tc[0]), []byte(tc[1]), 1), nil
		}}
		if _, err := b.observedObject(json.RawMessage(transformFixture), true, false); err == nil {
			t.Errorf("accepted change %v", tc)
		}
	}
	called := false
	b.transform = &cacheTransform{apply: func(obj *Object) (json.RawMessage, error) { called = true; return nil, errors.New("sensitive") }}
	for _, bad := range []string{
		`{"metadata":{"name":"x","namespace":"dev","resourceVersion":"1","managedFields":[{"a":1,"a":2}]}}`,
		`{"metadata":{"name":"x","namespace":"prod","resourceVersion":"1"}}`,
		`{"metadata":{"name":"x","namespace":"dev"}}`,
	} {
		if _, err := b.observedObject(json.RawMessage(bad), true, false); err == nil || called {
			t.Fatal("invalid input reached callback")
		}
	}
	if _, err := b.observedObject(json.RawMessage(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"resourceVersion":"42"}}`), false, true); err != nil || called {
		t.Fatal("bookmark reached callback")
	}
	if _, err := b.observedObject(json.RawMessage(transformFixture), true, false); err == nil || !called || strings.Contains(err.Error(), "sensitive") {
		t.Fatal("callback failed open or leaked an error")
	}
}

func TestCacheTransformFeedIsolation(t *testing.T) {
	root := Resource{"v1", "ConfigMap", "dev"}
	m := Manager{controllers: []registration{{name: "a", resource: root}, {name: "b", resource: root}}}
	callback := func(obj *Object) (json.RawMessage, error) { return obj.Raw, nil }
	if m.TransformWatch("a", "v1", "ConfigMap", nil) == nil {
		t.Fatal("nil callback")
	}
	for _, name := range []string{"a", "b"} {
		if err := m.TransformWatch(name, "v1", "ConfigMap", callback); err != nil {
			t.Fatal(err)
		}
		if m.TransformWatch(name, "v1", "ConfigMap", callback) == nil {
			t.Fatal("duplicate callback")
		}
	}
	target := Resource{"v1", "Secret", "dev"}
	d := newDynamicRegistry(t.Context(), []sourceKey{{}, {}}, nil)
	for i := range m.controllers {
		d.options[i] = map[Resource]watchSource{target.kindKey(): m.controllers[i].sources[root.kindKey()]}
	}
	if d.key(0, target) == d.key(1, target) {
		t.Fatal("shared custom callbacks")
	}
	for i := range m.controllers {
		d.options[i][target.kindKey()] = watchSource{transform: stripStatusTransform}
	}
	if d.key(0, target) != d.key(1, target) {
		t.Fatal("identical builtins should share")
	}
}
