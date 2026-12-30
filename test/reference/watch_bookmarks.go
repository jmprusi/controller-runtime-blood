package main

import (
	"fmt"
	"strings"
)

// The absence of a setting means "inherit". Store only the resolved boolean
// in a physical watch's sharing key, including for lazy subscriptions.
func (s watchSource) disableBookmarks(defaultEnabled *bool) bool {
	if s.bookmarks != nil {
		return !*s.bookmarks
	}
	return defaultEnabled != nil && !*defaultEnabled
}

// SetWatchBookmarks requests optional progress notifications on a static
// source. This option never changes how a received BOOKMARK is processed.
func (m *Manager) SetWatchBookmarks(name, version, kind string, enabled bool) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{bookmarks: &enabled})
}

// SetDynamicWatchBookmarks configures each lazily subscribed namespace of
// the given kind. A root override does not become a dependency default.
func (m *Manager) SetDynamicWatchBookmarks(name, version, kind string, enabled bool) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{dynamic: true, bookmarks: &enabled})
}

// SetNamespaceWatchBookmarks replaces the effective kind default on a
// selected or wildcard static source. "*" changes the fallback feed only.
func (m *Manager) SetNamespaceWatchBookmarks(name, version, kind, namespace string, enabled bool) error {
	return m.configureNamespace(name, Resource{version, kind, namespace}, WatchSelectors{}, nil, &enabled)
}

func (m *Manager) selectBookmarkFlags(flags, readers []string) error {
	for _, arg := range flags {
		option, spec, _ := strings.Cut(arg, "=")
		parts := strings.Split(spec, ",")
		value := parts[len(parts)-1]
		if value != "true" && value != "false" {
			return fmt.Errorf("expected true or false for %s", option)
		}
		enabled := value == "true"
		switch option {
		case "--default-watch-bookmarks":
			if m.DefaultEnableWatchBookmarks != nil || len(parts) != 1 {
				return fmt.Errorf("expected one --default-watch-bookmarks=true|false")
			}
			m.DefaultEnableWatchBookmarks = &enabled
		case "--namespace-watch-bookmarks":
			if len(parts) != 5 {
				return fmt.Errorf("expected --namespace-watch-bookmarks=CONTROLLER,API_VERSION,KIND,NAMESPACE,true|false")
			}
			if err := m.SetNamespaceWatchBookmarks(parts[0], parts[1], parts[2], parts[3], enabled); err != nil {
				return err
			}
		default:
			if len(parts) != 4 {
				return fmt.Errorf("expected --watch-bookmarks=CONTROLLER,API_VERSION,KIND,true|false")
			}
			set := m.SetWatchBookmarks
			if declaredDynamic(readers, strings.Join(parts[:3], ",")) {
				set = m.SetDynamicWatchBookmarks
			}
			if err := set(parts[0], parts[1], parts[2], enabled); err != nil {
				return err
			}
		}
	}
	return nil
}
