package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// SchemeType describes one API version of a resource. Register one hub
// for each group/kind and both directions for every additional version.
type SchemeType struct {
	APIVersion, Kind, ListKind string
	Namespaced                 bool
}

type ValidateObject func(raw []byte) bool

type schemeEntry struct {
	SchemeType
	hub                      string
	validate                 ValidateObject
	toHub, fromHub, defaults ConvertObject
}

// Configure a Scheme once, then use it concurrently for read-only lookups.
// Conversion and defaulting are separate operations. Neither makes API calls.
type Scheme struct {
	entries map[Resource]*schemeEntry
}

func (s *Scheme) RegisterHub(t SchemeType, validate ValidateObject) error {
	return s.register(t, validate, nil, nil)
}

func (s *Scheme) RegisterSpoke(t SchemeType, validate ValidateObject, toHub, fromHub ConvertObject) error {
	if toHub == nil || fromHub == nil {
		return fmt.Errorf("a version requires conversions to and from the hub")
	}
	return s.register(t, validate, toHub, fromHub)
}

func schemeGroup(version string) string {
	group, _, ok := strings.Cut(version, "/")
	if !ok {
		return ""
	}
	return group
}

func (s *Scheme) register(t SchemeType, validate ValidateObject, toHub, fromHub ConvertObject) error {
	if t.ListKind == "" {
		t.ListKind = t.Kind + "List"
	}
	key := Resource{Version: t.APIVersion, Kind: t.Kind}
	if key.validate() != nil || t.ListKind == t.Kind || t.ListKind == "Status" || validateKind(operation{version: t.APIVersion, kind: t.ListKind}) != nil {
		return fmt.Errorf("invalid kind or list kind")
	}
	hub := ""
	for _, e := range s.entries {
		if e.APIVersion == t.APIVersion && (e.Kind == t.Kind || e.Kind == t.ListKind || e.ListKind == t.Kind || e.ListKind == t.ListKind) {
			return fmt.Errorf("duplicate object or collection type")
		}
		if e.Kind == t.Kind && schemeGroup(e.APIVersion) == schemeGroup(t.APIVersion) {
			if t.Namespaced != e.Namespaced || toHub == nil {
				return fmt.Errorf("a group/kind requires one hub and one resource scope")
			}
			hub = e.hub
		}
	}
	if toHub == nil {
		hub = t.APIVersion
	}
	if hub == "" {
		return fmt.Errorf("no hub registered for %s", t.Kind)
	}
	if s.entries == nil {
		s.entries = map[Resource]*schemeEntry{}
	}
	s.entries[key] = &schemeEntry{SchemeType: t, hub: hub, validate: validate, toHub: toHub, fromHub: fromHub}
	return nil
}

// SetDefault registers the defaulting function for one concrete version.
func (s *Scheme) SetDefault(version, kind string, defaults ConvertObject) error {
	e := s.entries[Resource{Version: version, Kind: kind}]
	if e == nil || defaults == nil {
		return fmt.Errorf("expected a registered kind and a defaulting callback")
	}
	e.defaults = defaults
	return nil
}

func (s *Scheme) Lookup(version, kind string) (SchemeType, bool) {
	e := s.entries[Resource{Version: version, Kind: kind}]
	if e == nil {
		return SchemeType{}, false
	}
	return e.SchemeType, true
}

func (s *Scheme) entry(fields map[string]json.RawMessage) (*schemeEntry, error) {
	var v, k string
	if !decodeReview(fields["apiVersion"], &v) || !decodeReview(fields["kind"], &k) {
		return nil, fmt.Errorf("missing apiVersion or kind")
	}
	e := s.entries[Resource{Version: v, Kind: k}]
	if e == nil {
		return nil, fmt.Errorf("unregistered object type %s %s", v, k)
	}
	return e, nil
}

func (e *schemeEntry) check(fields map[string]json.RawMessage) error {
	raw, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	if _, err := childJSON(raw); err != nil {
		return fmt.Errorf("invalid object JSON: %w", err)
	}
	if e.validate != nil && !e.validate(raw) {
		return fmt.Errorf("invalid %s %s", e.APIVersion, e.Kind)
	}
	return nil
}

// Protect each intermediate object, including both legs of a spoke-to-spoke
// conversion. Only the scheme is permitted to change apiVersion.
func schemeStep(fields map[string]json.RawMessage, source, target *schemeEntry, fn ConvertObject) error {
	metadata, kind, version := bytes.Clone(fields["metadata"]), bytes.Clone(fields["kind"]), bytes.Clone(fields["apiVersion"])
	if fn != nil {
		if err := fn(fields, source.APIVersion, target.APIVersion); err != nil {
			return err
		}
	}
	if !bytes.Equal(fields["metadata"], metadata) || !bytes.Equal(fields["kind"], kind) || !bytes.Equal(fields["apiVersion"], version) {
		return fmt.Errorf("a scheme callback changed object identity")
	}
	if source != target {
		fields["apiVersion"], _ = json.Marshal(target.APIVersion)
	}
	return target.check(fields)
}

func (s *Scheme) convert(fields map[string]json.RawMessage, source, target string) error {
	start, err := s.entry(fields)
	if err != nil {
		return err
	}
	end := s.entries[Resource{Version: target, Kind: start.Kind}]
	if source != start.APIVersion || end == nil || end.hub != start.hub {
		return fmt.Errorf("unsupported target version")
	}
	if err := start.check(fields); err != nil {
		return err
	}
	if start == end {
		return nil
	}
	hub := s.entries[Resource{Version: start.hub, Kind: start.Kind}]
	if start != hub {
		if err := schemeStep(fields, start, hub, start.toHub); err != nil {
			return err
		}
	}
	if end == hub {
		return nil
	}
	return schemeStep(fields, hub, end, end.fromHub)
}

func (s *Scheme) Convert(raw []byte, target string) ([]byte, error) {
	var fields map[string]json.RawMessage
	if !decodeReview(raw, &fields) {
		return nil, fmt.Errorf("invalid object JSON")
	}
	start, err := s.entry(fields)
	if err != nil {
		return nil, err
	}
	if err := s.convert(fields, start.APIVersion, target); err != nil {
		return nil, err
	}
	if start.APIVersion == target {
		return bytes.Clone(raw), nil
	}
	return json.Marshal(fields)
}

func (s *Scheme) DefaultObject(raw []byte) ([]byte, error) {
	var fields map[string]json.RawMessage
	if !decodeReview(raw, &fields) {
		return nil, fmt.Errorf("invalid object JSON")
	}
	if _, err := childJSON(raw); err != nil {
		return nil, err
	}
	e, err := s.entry(fields)
	if err != nil {
		return nil, err
	}
	if err := schemeStep(fields, e, e, e.defaults); err != nil {
		return nil, err
	}
	return json.Marshal(fields)
}

func (s *Scheme) ConversionWebhook(body []byte, hub, kind string) (int, []byte) {
	var versions []string
	for _, e := range s.entries {
		if e.Kind == kind && e.hub == hub {
			versions = append(versions, e.APIVersion)
		}
	}
	return ConversionWebhook(body, kind, versions, s.convert)
}
