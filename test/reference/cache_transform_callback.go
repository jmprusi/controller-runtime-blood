package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"unicode/utf8"
)

// CacheTransform returns a complete JSON representation for an informer.
// Callbacks must be deterministic and concurrency-safe. They may change the
// representation, but not the object's identity, revision or ownership.
type CacheTransform func(*Object) (json.RawMessage, error)

// Pointer identity makes arbitrary callbacks private to their registration.
// A named, immutable built-in can safely reuse one identity across controllers.
type cacheTransform struct{ apply CacheTransform }

var stripStatusTransform = &cacheTransform{apply: func(obj *Object) (json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(obj.Raw, &fields); err != nil {
		return nil, err
	}
	if _, found := fields["status"]; !found {
		return obj.Raw, nil
	}
	delete(fields, "status")
	return json.Marshal(fields)
}}

// StripStatus drops the top-level status from a static observed object.
func (m *Manager) StripStatus(name, version, kind string) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{transform: stripStatusTransform})
}

// StripDynamicStatus applies the same built-in transform to future subscriptions.
func (m *Manager) StripDynamicStatus(name, version, kind string) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{dynamic: true, transform: stripStatusTransform})
}

// TransformWatch installs a callback for one root, owned or mapped feed.
func (m *Manager) TransformWatch(name, version, kind string, transform CacheTransform) error {
	return m.transformSource(name, version, kind, transform, false)
}

// TransformDynamicWatch configures future subscriptions to a secondary kind.
func (m *Manager) TransformDynamicWatch(name, version, kind string, transform CacheTransform) error {
	return m.transformSource(name, version, kind, transform, true)
}

func (m *Manager) transformSource(name, version, kind string, transform CacheTransform, dynamic bool) error {
	if transform == nil {
		return fmt.Errorf("missing cache transform")
	}
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{
		transform: &cacheTransform{apply: transform}, dynamic: dynamic,
	})
}

// Validate decoded keys before any projection can hide a duplicate. Compare
// protected wire values as well as typed fields so unknown owner attributes,
// exact numeric tokens and null versus absent fields cannot be lost.
func cacheDocument(raw json.RawMessage) (map[string]any, error) {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, fmt.Errorf("invalid cache transform JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	value, err := patchValue(dec)
	obj, ok := value.(map[string]any)
	if err != nil || !ok {
		return nil, fmt.Errorf("invalid or duplicate cache transform field")
	}
	meta, ok := obj["metadata"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("invalid cache metadata")
	}
	state := map[string]any{}
	for _, key := range []string{"name", "namespace", "uid", "resourceVersion", "generation", "deletionTimestamp", "deletionGracePeriodSeconds", "finalizers", "ownerReferences"} {
		if value, ok := meta[key]; ok {
			state[key] = value
		}
	}
	for _, key := range []string{"apiVersion", "kind"} {
		if value, ok := obj[key]; ok {
			state[key] = value
		}
	}
	if _, found := meta["managedFields"]; found {
		state["managedFields"] = true
	}
	return state, nil
}

func (b *Binding) transformObserved(raw json.RawMessage, listItem bool) (*Object, error) {
	if b.metadataOnly {
		return nil, fmt.Errorf("cache transforms require full objects")
	}
	before, err := cacheDocument(raw)
	if err != nil {
		return nil, err
	}
	if b.stripManagedFields {
		delete(before, "managedFields")
		raw, err = stripManagedFields(raw)
		if err != nil {
			return nil, err
		}
	}
	item, err := b.decode(raw, listItem)
	if err != nil || item.ResourceVersion == "" || item.Generation < 0 || !b.acceptsNamespace(item.Namespace) || !validObjectName(item.Name) {
		return nil, fmt.Errorf("invalid cache transform input")
	}
	// The callback owns its input, and may return an alias of it. Keep the
	// comparison state independent and take ownership of the returned bytes.
	output, err := b.transform.apply(item.DeepCopyObject().(*Object))
	if err != nil {
		return nil, fmt.Errorf("cache transform failed")
	}
	output = bytes.Clone(output)
	after, err := cacheDocument(output)
	if err != nil {
		return nil, err
	}
	if !b.stripManagedFields {
		delete(before, "managedFields")
		delete(after, "managedFields")
	}
	result, err := b.decode(output, listItem)
	if err != nil || !reflect.DeepEqual(before, after) || item.Name != result.Name || item.Namespace != result.Namespace ||
		item.UID != result.UID || item.ResourceVersion != result.ResourceVersion || item.Generation != result.Generation ||
		!reflect.DeepEqual(item.DeletionTimestamp, result.DeletionTimestamp) || !reflect.DeepEqual(item.DeletionGracePeriodSeconds, result.DeletionGracePeriodSeconds) ||
		!reflect.DeepEqual(item.Finalizers, result.Finalizers) || !reflect.DeepEqual(item.OwnerReferences, result.OwnerReferences) ||
		b.stripManagedFields && result.ManagedFields != nil {
		return nil, fmt.Errorf("invalid cache transform output or protected field changed")
	}
	return result, nil
}
