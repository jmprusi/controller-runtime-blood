package main

import (
	"fmt"
	"strings"
)

// Event filters live on the registration. They never affect list/watch
// selectors or the physical feed shared with other controllers.
func (m *Manager) selectEventFilters(specs []string) error {
	if len(specs) == 0 {
		return nil
	}
	if !m.Options.Watch || !m.Options.Cache {
		return fmt.Errorf("--event-filter requires --watch and --cache")
	}
	selected := make(map[string][]EventPredicate)
	seen := make(map[string]bool)
	for _, spec := range specs {
		name, filter, ok := strings.Cut(spec, ",")
		if !ok || name == "" || seen[spec] {
			return fmt.Errorf("expected unique --event-filter=CONTROLLER,FILTER")
		}
		predicate, err := eventFilterNamed(filter)
		if err != nil {
			return err
		}
		seen[spec] = true
		selected[name] = append(selected[name], predicate)
	}
	for i := range m.controllers {
		entry := &m.controllers[i]
		if filters := selected[entry.name]; len(filters) > 0 {
			entry.policy.Filter = AnyEvent(filters...)
			delete(selected, entry.name)
		}
	}
	if len(selected) > 0 {
		return fmt.Errorf("unknown event filter controller")
	}
	return nil
}
