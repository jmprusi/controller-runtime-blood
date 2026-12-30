package main

import "fmt"

// NamespaceTransform selects a complete replacement for the kind's cache
// transform. Retain keeps the requested representation (including a metadata
// projection); it never changes the resource, scope, selectors or live reads.
type NamespaceTransform string

const (
	TransformRetain       NamespaceTransform = "retain"
	TransformStripManaged NamespaceTransform = "strip-managed-fields"
	TransformStripStatus  NamespaceTransform = "strip-status"
	TransformStripBoth    NamespaceTransform = "strip-both"
)

type cacheProjection struct {
	strip     bool
	transform *cacheTransform
}

// An explicit kind transform replaces the entire manager default. Combining
// the two built-ins at kind scope is still supported. No namespace override
// is copied into another namespace, including the '*' residual partition.
func (s watchSource) stripFor(defaultStrip bool) bool {
	return s.stripManagedFields || defaultStrip && !s.retain && !s.bypass && s.transform == nil
}

// RetainManagedFields opts a static kind out of DefaultStripManagedFields.
func (m *Manager) RetainManagedFields(name, version, kind string) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{retain: true})
}

// RetainDynamicManagedFields selects identity for future subscriptions.
func (m *Manager) RetainDynamicManagedFields(name, version, kind string) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{dynamic: true, retain: true})
}

// SetNamespaceTransform replaces the cache transform of one static watch
// partition. A '*' override is used only for the residual namespaces.
func (m *Manager) SetNamespaceTransform(name, version, kind, namespace string, mode NamespaceTransform) error {
	var p cacheProjection
	switch mode {
	case TransformRetain:
	case TransformStripManaged:
		p.strip = true
	case TransformStripStatus:
		p.transform = stripStatusTransform
	case TransformStripBoth:
		p.strip, p.transform = true, stripStatusTransform
	default:
		return fmt.Errorf("invalid namespace transform")
	}
	return m.configureNamespace(name, Resource{version, kind, namespace}, WatchSelectors{}, &p, nil)
}

// TransformNamespaceWatch installs a private callback for a single physical
// partition. It receives the original full object and replaces all inherited
// transforms. The same identity protections as TransformWatch apply.
func (m *Manager) TransformNamespaceWatch(name, version, kind, namespace string, transform CacheTransform) error {
	if transform == nil {
		return fmt.Errorf("missing cache transform")
	}
	p := cacheProjection{transform: &cacheTransform{apply: transform}}
	return m.configureNamespace(name, Resource{version, kind, namespace}, WatchSelectors{}, &p, nil)
}
