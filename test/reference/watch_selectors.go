package main

import (
	"fmt"
	"net/url"
	"strings"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
)

// WatchSelectors constrain LIST and WATCH on the server. They do not affect
// live reads or a reconciler's writes. Empty fields leave the defaults alone.
type WatchSelectors struct{ Label, Field string }

type watchSource struct {
	bookmarks                                 *bool
	dynamic, metadataOnly, stripManagedFields bool
	cluster, bypass, retain                   bool
	transform                                 *cacheTransform
	selectors                                 WatchSelectors
}

func (s WatchSelectors) validate() error {
	if strings.ContainsAny(s.Label, "\r\n\x00") || strings.ContainsAny(s.Field, "\r\n\x00") {
		return fmt.Errorf("invalid watch selector")
	}
	if s.Label != "" {
		if _, err := labels.Parse(s.Label); strings.TrimSpace(s.Label) == "" || err != nil {
			return fmt.Errorf("invalid watch label selector")
		}
	}
	if s.Field != "" {
		// Unlike the field selector parser, reject omitted terms. Silently
		// dropping them can turn an intended restriction into an empty one.
		terms := 1
		for i := 0; i < len(s.Field); i++ {
			switch s.Field[i] {
			case '\\':
				i++
			case ',':
				terms++
			}
		}
		parsed, err := fields.ParseSelector(s.Field)
		if err != nil || len(parsed.Requirements()) != terms {
			return fmt.Errorf("invalid watch field selector")
		}
		for _, requirement := range parsed.Requirements() {
			if _, err := parseFieldPath(requirement.Field); err != nil || strings.Contains(requirement.Field, "[") {
				return fmt.Errorf("invalid watch field name")
			}
		}
	}
	return nil
}

func (s WatchSelectors) labels(base string) string {
	if base == "" {
		return s.Label
	}
	if s.Label == "" {
		return base
	}
	return base + "," + s.Label
}

func (s WatchSelectors) apply(query url.Values, base string) {
	if label := s.labels(base); label != "" {
		query.Set("labelSelector", label)
	}
	if s.Field != "" {
		query.Set("fieldSelector", s.Field)
	}
}

func (s WatchSelectors) overriddenBy(other WatchSelectors) WatchSelectors {
	if other.Label != "" {
		s.Label = other.Label
	}
	if other.Field != "" {
		s.Field = other.Field
	}
	return s
}

// SelectNamespaceWatch replaces individual filters for one namespace of a
// selected or wildcard static source. On wildcard sources "*" configures only
// the fallback feed. The root controller selector is always retained.
func (m *Manager) SelectNamespaceWatch(name, version, kind, namespace string, selectors WatchSelectors) error {
	if selectors == (WatchSelectors{}) {
		return fmt.Errorf("empty namespace selectors")
	}
	if err := selectors.validate(); err != nil {
		return err
	}
	return m.configureNamespace(name, Resource{version, kind, namespace}, selectors, nil, nil)
}

func (m *Manager) configureNamespace(name string, key Resource, selectors WatchSelectors, projection *cacheProjection, bookmarks *bool) error {
	if err := key.kindKey().validate(); err != nil {
		return err
	}
	namespace := key.Namespace
	for i := range m.controllers {
		entry := &m.controllers[i]
		if entry.name != name {
			continue
		}
		target, found := entry.staticResource(key)
		if !found || !multiScope(target.Namespace) || !(target.Namespace == "*" && namespace == "*") && !target.acceptsNamespace(namespace) {
			return fmt.Errorf("controller %s: namespace selector requires a member of a multi-namespace static source", name)
		}
		source := entry.sources[key.kindKey()]
		if source.bypass {
			return fmt.Errorf("controller %s: namespace selector conflicts with static bypass", name)
		}
		have, exists := entry.namespaceSelectors[key]
		if !exists && target.Namespace == "*" && namespace != "*" && len(entry.namespaceOverrides(target)) >= 32 {
			return fmt.Errorf("controller %s: at most 32 namespace overrides per watch", name)
		}
		if have.Label != "" && selectors.Label != "" || have.Field != "" && selectors.Field != "" {
			return fmt.Errorf("duplicate namespace selector for controller %s", name)
		}
		if bookmarks != nil {
			if _, duplicate := entry.namespaceBookmarks[key]; duplicate {
				return fmt.Errorf("duplicate namespace bookmark policy for controller %s", name)
			}
			if entry.namespaceBookmarks == nil {
				entry.namespaceBookmarks = make(map[Resource]bool)
			}
			entry.namespaceBookmarks[key] = *bookmarks
		}
		if projection != nil {
			if _, duplicate := entry.namespaceTransforms[key]; duplicate {
				return fmt.Errorf("duplicate namespace transform for controller %s", name)
			}
			if source.metadataOnly && projection.transform != nil {
				return fmt.Errorf("cache transforms require full objects")
			}
			if entry.namespaceTransforms == nil {
				entry.namespaceTransforms = make(map[Resource]cacheProjection)
			}
			entry.namespaceTransforms[key] = *projection
		}
		if entry.namespaceSelectors == nil {
			entry.namespaceSelectors = make(map[Resource]WatchSelectors)
		}
		entry.namespaceSelectors[key] = have.overriddenBy(selectors)
		return nil
	}
	return fmt.Errorf("unknown controller %q for namespace selector", name)
}

// SelectWatch adds constraints to a static root, mapped or owned source.
// A controller's existing root label selector is always preserved.
func (m *Manager) SelectWatch(name, version, kind string, selectors WatchSelectors) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{selectors: selectors})
}

// SelectDynamicWatch configures a future CacheReader subscription. A cache
// miss on a filtered stream only establishes absence within the selector.
func (m *Manager) SelectDynamicWatch(name, version, kind string, selectors WatchSelectors) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{dynamic: true, selectors: selectors})
}

func (m *Manager) selectWatchFlags(flags, readers []string) error {
	for _, arg := range flags {
		flag, spec, _ := strings.Cut(arg, "=")
		namespaced := flag == "--namespace-label-selector" || flag == "--namespace-field-selector"
		count := 4
		if namespaced {
			count = 5
		}
		parts := strings.SplitN(spec, ",", count)
		if len(parts) != count || parts[count-1] == "" {
			return fmt.Errorf("invalid selector arguments for %s", flag)
		}
		selectors := WatchSelectors{}
		if flag == "--watch-label-selector" || flag == "--namespace-label-selector" {
			selectors.Label = parts[count-1]
		} else {
			selectors.Field = parts[count-1]
		}
		if namespaced {
			if err := m.SelectNamespaceWatch(parts[0], parts[1], parts[2], parts[3], selectors); err != nil {
				return err
			}
			continue
		}
		key := Resource{Version: parts[1], Kind: parts[2]}
		dynamic := declaredDynamic(readers, strings.Join(parts[:3], ","))
		if err := m.configureSource(parts[0], key, watchSource{dynamic: dynamic, selectors: selectors}); err != nil {
			return err
		}
	}
	return nil
}
