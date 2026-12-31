package main

import (
	"fmt"
	"strings"
	"time"
)

// Static watches may share a feed but never a predicate. Built-ins are
// alternatives, followed by the registration's optional custom predicate.
type watchFilter struct {
	syncPeriod time.Duration
	custom     EventPredicate
	builtins   map[string]EventPredicate
}

func (filter watchFilter) accepts(event ObjectEvent) bool {
	for _, test := range filter.builtins {
		if test(event) {
			return filter.custom == nil || filter.custom(event)
		}
	}
	return len(filter.builtins) == 0 && (filter.custom == nil || filter.custom(event))
}

func (m *Manager) secondaryFilter(name, version, kind string) (*watchFilter, error) {
	key := Resource{Version: version, Kind: kind}
	for i := range m.controllers {
		entry := &m.controllers[i]
		if entry.name != name {
			continue
		}
		if key == entry.resource.kindKey() || !entry.watchesKind(key) {
			return nil, fmt.Errorf("controller %s requires a registered static secondary for watch filters", name)
		}
		if entry.watchFilters == nil {
			entry.watchFilters = make(map[Resource]*watchFilter)
		}
		if entry.watchFilters[key] == nil {
			entry.watchFilters[key] = &watchFilter{}
		}
		return entry.watchFilters[key], nil
	}
	return nil, fmt.Errorf("unknown watch filter controller %q", name)
}

// WatchPredicate filters notifications from one previously registered
// secondary. It never gates store/index maintenance, root events or work
// already in the queue. Use AnyEvent or AllEvents to compose policies.
func (m *Manager) WatchPredicate(name, version, kind string, predicate EventPredicate) error {
	if predicate == nil {
		return fmt.Errorf("missing watch predicate")
	}
	filter, err := m.secondaryFilter(name, version, kind)
	if err != nil {
		return err
	}
	if filter.custom != nil {
		return fmt.Errorf("duplicate watch predicate")
	}
	filter.custom = predicate
	return nil
}

// WatchFilter selects a built-in per secondary. Repeated distinct built-ins
// are ORed. A custom WatchPredicate must also allow the notification.
func (m *Manager) WatchFilter(name, version, kind, filterName string) error {
	var test EventPredicate
	switch filterName {
	case "create":
		test = func(e ObjectEvent) bool { return e.Kind == EventInitial || e.Kind == EventAdded }
	case "update":
		test = func(e ObjectEvent) bool { return e.Kind == EventUpdated }
	case "delete":
		test = func(e ObjectEvent) bool { return e.Kind == EventDeleted || e.Kind == EventLost }
	case "unknown-delete":
		test = func(e ObjectEvent) bool { return e.DeleteStateUnknown }
	default:
		var err error
		test, err = eventFilterNamed(filterName)
		if err != nil {
			return err
		}
	}
	filter, err := m.secondaryFilter(name, version, kind)
	if err != nil {
		return err
	}
	if filter.builtins == nil {
		filter.builtins = make(map[string]EventPredicate)
	}
	if filter.builtins[filterName] != nil {
		return fmt.Errorf("duplicate watch filter")
	}
	filter.builtins[filterName] = test
	return nil
}

func (m *Manager) selectWatchFilters(specs []string) error {
	for _, spec := range specs {
		parts := strings.Split(spec, ",")
		if !m.Options.Watch || !m.Options.Cache || len(parts) != 4 {
			return fmt.Errorf("expected --watch --cache and --watch-filter=CONTROLLER,API_VERSION,KIND,FILTER")
		}
		if err := m.WatchFilter(parts[0], parts[1], parts[2], parts[3]); err != nil {
			return err
		}
	}
	return nil
}

// The object and owner indexes are updated by deliver. Keep field joins in
// sync as well, but never run a direct request mapper for a suppressed event.
func (c *ownerChain) suppressed(level int, event ObjectEvent) bool {
	filter := c.watchFilters[c.stores[level].resource.kindKey()]
	if filter == nil || filter.accepts(event) {
		return false
	}
	if i := level - len(c.parents) - 1; i >= 0 {
		if index := c.mappingState[i].events; index != nil {
			if event.New != nil {
				index.Put(event.New)
			} else {
				index.Delete(index.objectKey(event.Old))
			}
		}
	}
	return true
}
