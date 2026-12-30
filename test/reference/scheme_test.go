package main

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestSchemeRegistration(t *testing.T) {
	s := new(Scheme)
	hub := SchemeType{APIVersion: "lab.example/v1", Kind: "Item", Namespaced: true, ListKind: "Inventory"}
	old := hub
	old.APIVersion = "lab.example/v1beta1"
	same := func(_ map[string]json.RawMessage, _, _ string) error { return nil }
	if s.RegisterSpoke(old, nil, same, same) == nil {
		t.Fatal("accepted a missing hub")
	}
	if err := s.RegisterHub(hub, nil); err != nil {
		t.Fatal(err)
	}
	if s.RegisterHub(hub, nil) == nil || s.RegisterHub(old, nil) == nil || s.RegisterSpoke(old, nil, same, nil) == nil {
		t.Fatal("duplicate hub or incomplete conversion")
	}
	collision := SchemeType{APIVersion: hub.APIVersion, Kind: hub.ListKind}
	if s.RegisterHub(collision, nil) == nil {
		t.Fatal("collection and object kind collision")
	}
	other := old
	other.Namespaced = false
	if s.RegisterSpoke(other, nil, same, same) == nil {
		t.Fatal("mixed scopes")
	}
	if err := s.RegisterSpoke(old, nil, same, same); err != nil {
		t.Fatal(err)
	}
	if got, ok := s.Lookup(old.APIVersion, old.Kind); !ok || got != old {
		t.Fatalf("unexpected registration: %+v", got)
	}
	other.APIVersion = "other.example/v1"
	if err := s.RegisterHub(other, nil); err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"apiVersion":"lab.example/v1","kind":"Item","metadata":{"name":"kai"}}`)
	if _, err := s.Convert(raw, other.APIVersion); err == nil {
		t.Fatal("converted across groups")
	}
	for _, field := range []string{"metadata", "kind", "apiVersion"} {
		if err := s.SetDefault(hub.APIVersion, hub.Kind, func(obj map[string]json.RawMessage, _, _ string) error {
			obj[field] = json.RawMessage(`"tampered"`)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DefaultObject(raw); err == nil {
			t.Fatalf("default changed %s", field)
		}
	}
	bad := SchemeType{APIVersion: "lab.example/v1alpha1", Kind: "Item", Namespaced: true}
	if err := s.RegisterSpoke(bad, nil, same, func(obj map[string]json.RawMessage, _, _ string) error {
		delete(obj, "metadata")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Convert(raw, bad.APIVersion); err == nil {
		t.Fatal("conversion changed metadata")
	}
}

func TestGreetingSchemeDefaultsAndHubConversion(t *testing.T) {
	s, err := greetingScheme()
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"demo"},"spec":{"extra":9007199254740993}}`)
	if _, err := s.Convert(raw, greetingHub); err == nil {
		t.Fatal("conversion implicitly applied defaults")
	}
	out, err := s.DefaultObject(raw)
	if err != nil || !bytes.Contains(out, []byte(`"message":"Hello"`)) || !bytes.Contains(out, []byte("9007199254740993")) {
		t.Fatalf("default object %s: %v", out, err)
	}
	for _, v := range []string{"lab.example/v1alpha1", "lab.example/v1beta1", greetingHub} {
		out, err = s.Convert(out, v)
		if err != nil || !bytes.Contains(out, []byte(`"`+greetingField(v)+`":"Hello"`)) || !bytes.Contains(out, []byte("9007199254740993")) {
			t.Fatalf("convert %s: %s %v", v, out, err)
		}
	}
	for _, bad := range []string{
		`{"apiVersion":"lab.example/v1","kind":"Greeting","spec":{"message":"a","message":"b"}}`,
		`{"apiVersion":"lab.example/v1alpha1","kind":"Greeting","spec":{"greeting":"a","message":"collision"}}`,
		`{"apiVersion":"lab.example/v1alpha1","kind":"Greeting","spec":{"greeting":"a","text":"collision"}}`,
	} {
		if _, err := s.Convert([]byte(bad), "lab.example/v1beta1"); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}
