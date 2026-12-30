package main

import (
	"fmt"
	"maps"
	"slices"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// RequestKey identifies a concrete root name and namespace (empty for cluster scope).
type RequestKey = client.ObjectKey

// RequestMapper receives an immutable secondary. It may target a key even if
// the corresponding root has never existed or is excluded by a selector.
type RequestMapper func(*Object) []RequestKey

// MapRequests registers a secondary in the keyed controller's own scope.
// Results must be valid object names in the event namespace. Updates enqueue
// the union of keys from both observations, including when those sets agree.
func (m *Manager) MapRequests(name string, resource Resource, mapper RequestMapper) error {
	if mapper == nil {
		return fmt.Errorf("expected a request mapper")
	}
	return m.registerMapping(name, FieldMapping{Resource: resource, explicitScope: true, requests: mapper})
}

// MapRequestField maps one string or a list of strings to root names.
func (m *Manager) MapRequestField(name string, resource Resource, path string) error {
	extract, err := fieldKeys(path)
	if err != nil {
		return err
	}
	return m.MapRequests(name, resource, func(obj *Object) []RequestKey {
		names := extract(obj)
		keys := make([]RequestKey, 0, len(names))
		for _, n := range names {
			keys = append(keys, RequestKey{Namespace: obj.Namespace, Name: n})
		}
		return keys
	})
}

type requestNames map[string]struct{}

func (names requestNames) collect(ns string, keys []RequestKey) {
	for _, key := range keys {
		if key.Namespace == ns && validObjectName(key.Name) {
			names[key.Name] = struct{}{}
		}
	}
}

func (names requestNames) enqueue(q *workQueue, ns string) {
	for _, name := range slices.Sorted(maps.Keys(names)) {
		q.add(RequestKey{Namespace: ns, Name: name})
	}
}

func (mapper RequestMapper) enqueue(q *workQueue, root Resource, old, current *Object) {
	// Preserve per-object mapping, including prior indexed fields on delete.
	names := make(requestNames)
	ns := ""
	for _, obj := range []*Object{old, current} {
		if obj == nil || !root.acceptsNamespace(obj.Namespace) {
			continue
		}
		ns = obj.Namespace
		names.collect(ns, mapper(obj))
	}
	names.enqueue(q, ns)
}
