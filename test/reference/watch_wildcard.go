package main

import (
	"fmt"
	"slices"
	"strings"
)

// A wildcard remains a single logical source. Its namespace overrides are
// disjoint physical watches with independent snapshots and resource versions.
func (entry *registration) namespaceOverrides(target Resource) []string {
	var names []string
	for key := range entry.namespaceSelectors {
		if key.kindKey() == target.kindKey() && key.Namespace != "*" {
			names = append(names, key.Namespace)
		}
	}
	slices.Sort(names)
	return names
}

// Resolve the effective selectors before computing the sharing key, both
// for the pre-election handoff plan and for subscriptions after election.
func (entry *registration) planBindings(logical *Binding) ([]*Binding, error) {
	parts, err := logical.physicalBindings()
	if err != nil || len(entry.namespaceSelectors) == 0 {
		return parts, err
	}
	if logical.resource.Namespace == "*" {
		names := entry.namespaceOverrides(logical.resource)
		_, fallback := entry.namespaceSelectors[logical.resource]
		if len(names) == 0 && !fallback {
			return parts, nil
		}
		if logical.discovery == nil || logical.legacy != nil {
			return nil, fmt.Errorf("wildcard overrides require a discovered resource")
		}
		parts = make([]*Binding, 0, len(names)+1)
		for _, ns := range names {
			part := *logical
			part.resource.Namespace = ns
			part.path, err = part.resource.collectionPath(part.discovery)
			if err != nil {
				return nil, err
			}
			parts = append(parts, &part)
		}
		all := *logical
		all.excluded = strings.Join(names, "+")
		parts = append(parts, &all)
	}
	for _, part := range parts {
		if logical == part {
			continue
		}
		part.selectors = part.selectors.overriddenBy(entry.namespaceSelectors[part.resource])
		if enabled, ok := entry.namespaceBookmarks[part.resource]; ok {
			part.noBookmarks = !enabled
		}
		if projection, ok := entry.namespaceTransforms[part.resource]; ok {
			part.stripManagedFields, part.transform = projection.strip, projection.transform
		}
		if part.excluded != "" {
			// Match controller-runtime's namespaceAllSelector ordering:
			// sorted exclusions precede any user field selector.
			field := "metadata.namespace!=" + strings.ReplaceAll(part.excluded, "+", ",metadata.namespace!=")
			if part.selectors.Field != "" {
				field += "," + part.selectors.Field
			}
			part.selectors.Field = field
		}
	}
	return parts, nil
}

func excludedNamespace(excluded, ns string) bool {
	return excluded != "" && (Resource{Namespace: excluded}).acceptsNamespace(ns)
}

func (b *Binding) acceptsNamespace(ns string) bool {
	return b.resource.acceptsNamespace(ns) && !excludedNamespace(b.excluded, ns)
}

// Query each selected physical store only once. The wildcard feed may
// contain many of the requested namespaces, but must never delay a read of
// an explicit namespace that has its own consistency barrier.
func (r *CacheReader) listPartitioned(resource Resource, query CacheQuery, excluded string) ([]*Object, error) {
	includeFallback := resource.Namespace == "*"
	if !includeFallback {
		for ns := range strings.SplitSeq(resource.Namespace, "+") {
			if !excludedNamespace(excluded, ns) {
				includeFallback = true
				break
			}
		}
	}
	var result []*Object
	if includeFallback {
		rows, err := r.listSource(resource, query, 0)
		if err != nil {
			return nil, err
		}
		result = rows
	}
	// The residual wildcard and all overrides form two sorted sets. Their
	// first N rows suffice for the global first N, regardless of feed count.
	var names []string
	for ns := range strings.SplitSeq(excluded, "+") {
		if resource.acceptsNamespace(ns) {
			names = append(names, ns)
		}
	}
	rows, err := r.listNamespaces(resource, query, names)
	if err != nil {
		return nil, err
	}
	result = append(result, rows...)
	slices.SortFunc(result, func(a, b *Object) int {
		if a.Namespace == b.Namespace {
			return strings.Compare(a.Name, b.Name)
		}
		return strings.Compare(a.Namespace+"/", b.Namespace+"/")
	})
	if query.Limit > 0 && int64(len(result)) > query.Limit {
		clear(result[query.Limit:])
		result = result[:query.Limit]
	}
	return result, nil
}
