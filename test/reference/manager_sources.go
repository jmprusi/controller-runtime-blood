package main

import (
	"fmt"
	"strings"
)

// WatchMetadata reads just ObjectMeta for an owned or mapped watch. A
// keyed request controller may also select its own root. Object callbacks
// must see their full root to avoid treating an absent spec as desired state.
func (m *Manager) WatchMetadata(name, version, kind string) error {
	return m.selectMetadata(name, Resource{Version: version, Kind: kind}, false)
}

// WatchDynamicMetadata chooses the representation before the first
// subscription. The same selection applies to every namespace of this kind
// for this registration. It never creates a subscription by itself.
func (m *Manager) WatchDynamicMetadata(name, version, kind string) error {
	return m.selectMetadata(name, Resource{Version: version, Kind: kind}, true)
}

// AllowDynamicCluster authorizes this registration to request a specific
// cluster-scoped dependency. It neither creates a stream nor permits
// cross-namespace access to namespaced kinds. Discovery verifies scope.
func (m *Manager) AllowDynamicCluster(name, version, kind string) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{dynamic: true, cluster: true})
}

func (m *Manager) selectMetadata(name string, key Resource, dynamic bool) error {
	return m.configureSource(name, key, watchSource{dynamic: dynamic, metadataOnly: true})
}

func (m *Manager) configureSource(name string, key Resource, add watchSource) error {
	if err := key.validate(); err != nil {
		return err
	}
	if add.bookmarks == nil && !add.metadataOnly && !add.stripManagedFields && !add.retain && !add.cluster && !add.bypass && add.transform == nil && add.selectors == (WatchSelectors{}) {
		return fmt.Errorf("empty watch selectors")
	}
	if err := add.selectors.validate(); err != nil {
		return err
	}
	for i := range m.controllers {
		entry := &m.controllers[i]
		if entry.name != name {
			continue
		}
		if entry.watchesKind(key) == add.dynamic {
			return fmt.Errorf("controller %s: unexpected watch source %s", name, key.Kind)
		}
		if add.bypass && entry.policy.Operator == nil && entry.policy.Request == nil {
			return fmt.Errorf("controller %s: cache bypass requires a worker API client", name)
		}
		if add.bypass && !add.dynamic {
			if m.DefaultSelectors != (WatchSelectors{}) {
				return fmt.Errorf("controller %s: static bypass conflicts with default selectors", name)
			}
			if key == entry.resource.kindKey() && entry.policy.Selector != "" {
				return fmt.Errorf("controller %s: static bypass conflicts with root selector", name)
			}
			for target := range entry.namespaceSelectors {
				if target.kindKey() == key {
					return fmt.Errorf("controller %s: static bypass conflicts with namespace selector", name)
				}
			}
		}
		if add.metadataOnly && key == entry.resource.kindKey() && entry.policy.Request == nil {
			return fmt.Errorf("metadata-only roots require a keyed request controller")
		}
		if add.metadataOnly {
			for target, projection := range entry.namespaceTransforms {
				if target.kindKey() == key && projection.transform != nil {
					return fmt.Errorf("cache transforms require full objects")
				}
			}
		}
		have, exists := entry.sources[key]
		if add.dynamic && (!entry.policy.readsCache() || entry.resource.Namespace == "" && !have.cluster && !add.cluster) {
			return fmt.Errorf("dynamic source requires a cache reader and a namespaced root or an explicit cluster grant")
		}
		if exists && have.dynamic != add.dynamic {
			return fmt.Errorf("controller %s: conflicting watch types", name)
		}
		if (have.retain || add.retain) && (have.retain && add.retain || have.stripManagedFields || add.stripManagedFields ||
			have.transform != nil || add.transform != nil || have.bypass || add.bypass) {
			return fmt.Errorf("controller %s: explicit retention conflicts with another transform or bypass", name)
		}
		if (have.bypass || add.bypass) && (have.bookmarks != nil || add.bookmarks != nil || have.metadataOnly || add.metadataOnly || have.stripManagedFields || add.stripManagedFields ||
			have.transform != nil || add.transform != nil || have.selectors != (WatchSelectors{}) || add.selectors != (WatchSelectors{})) {
			return fmt.Errorf("controller %s: cache bypass conflicts with watch projections or selectors", name)
		}
		if (have.metadataOnly || add.metadataOnly) && (have.transform != nil || add.transform != nil) {
			return fmt.Errorf("cache transforms require full objects")
		}
		if have.bookmarks != nil && add.bookmarks != nil || have.bypass && add.bypass || have.cluster && add.cluster || have.metadataOnly && add.metadataOnly || have.stripManagedFields && add.stripManagedFields ||
			have.transform != nil && add.transform != nil ||
			have.selectors.Label != "" && add.selectors.Label != "" ||
			have.selectors.Field != "" && add.selectors.Field != "" {
			return fmt.Errorf("duplicate watch option for %s", name)
		}
		if add.bookmarks != nil {
			have.bookmarks = add.bookmarks
		}
		have.dynamic = add.dynamic
		have.cluster = have.cluster || add.cluster
		have.bypass = have.bypass || add.bypass
		have.retain = have.retain || add.retain
		have.metadataOnly = have.metadataOnly || add.metadataOnly
		have.stripManagedFields = have.stripManagedFields || add.stripManagedFields
		if add.transform != nil {
			have.transform = add.transform
		}
		have.selectors = have.selectors.overriddenBy(add.selectors)
		if entry.sources == nil {
			entry.sources = make(map[Resource]watchSource)
		}
		entry.sources[key] = have
		return nil
	}
	return fmt.Errorf("unknown controller %q for watch", name)
}

func (m *Manager) validateSources() error {
	if m.DefaultSelectors != (WatchSelectors{}) {
		if !m.ShareInformers {
			return fmt.Errorf("default selectors require shared informers")
		}
		if err := m.DefaultSelectors.validate(); err != nil {
			return err
		}
	}
	if m.DefaultEnableWatchBookmarks != nil && !m.ShareInformers {
		return fmt.Errorf("default watch bookmarks require shared informers")
	}
	if m.DefaultStripManagedFields && !m.ShareInformers {
		return fmt.Errorf("default transform requires shared informers")
	}
	for _, entry := range m.controllers {
		if !m.ShareInformers && len(entry.namespaceSelectors) != 0 {
			return fmt.Errorf("controller %s: namespace selectors require shared informers", entry.name)
		}
		for key, source := range entry.sources {
			if source.bypass && !source.dynamic && m.DefaultSelectors != (WatchSelectors{}) {
				return fmt.Errorf("controller %s: static bypass conflicts with default selectors", entry.name)
			}
			if source.bookmarks != nil && !m.ShareInformers {
				return fmt.Errorf("watch bookmarks require shared informers")
			}
			if source.retain && !m.ShareInformers {
				return fmt.Errorf("controller %s: explicit retention requires shared informers", entry.name)
			}
			if source.bypass && !m.ShareInformers {
				return fmt.Errorf("controller %s: cache bypass requires shared informers", entry.name)
			}
			if source.dynamic && (!m.ShareInformers || entry.watchesKind(key)) {
				return fmt.Errorf("controller %s: dynamic options require shared informers and a distinct kind", entry.name)
			}
		}
	}
	return nil
}

func declaredDynamic(readers []string, source string) bool {
	for _, reader := range readers {
		flag, value, _ := strings.Cut(reader, "=")
		if dynamicPolicy(flag) && (value == source || strings.HasPrefix(value, source+",")) {
			return true
		}
	}
	return false
}

// Cache policies specify their dynamic source in the command. Do not accept
// an unused flag that could falsely suggest the cache omits a sensitive field.
func (m *Manager) selectMetadataFlags(specs, readers []string) error {
	for _, spec := range specs {
		parts := strings.Split(spec, ",")
		if len(parts) != 3 {
			return fmt.Errorf("expected --metadata-only=CONTROLLER,API_VERSION,KIND")
		}
		dynamic := declaredDynamic(readers, spec)
		if err := m.selectMetadata(parts[0], Resource{Version: parts[1], Kind: parts[2]}, dynamic); err != nil {
			return err
		}
	}
	return nil
}
