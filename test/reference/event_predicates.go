package main

import (
	"fmt"
	"maps"
	"slices"
)

type ObjectEventKind uint8

const (
	EventInitial ObjectEventKind = iota // initial LIST
	EventAdded                          // new watch or relist key
	EventUpdated                        // new version of a known key
	EventDeleted                        // explicit deletion, including an unseen tombstone
	EventLost                           // absent from a complete replacement LIST
)

// ObjectEvent borrows immutable snapshots. Initial and added events have
// New only. Updates have both. Old is the tombstone on delete, or the last
// cached object for a key lost on relist.
type ObjectEvent struct {
	Kind     ObjectEventKind
	Old, New *Object
	// DeleteStateUnknown marks an omission from a completed relist.
	// An explicit watch deletion, including an unseen tombstone, is known.
	DeleteStateUnknown bool
}

// EventPredicate is a pure, synchronous filter on notifications.
// It cannot invalidate the cache, secondary routes or already queued work.
type EventPredicate func(ObjectEvent) bool

func AnyEvent(filters ...EventPredicate) EventPredicate {
	checks := slices.Clone(filters)
	return func(e ObjectEvent) bool {
		for _, match := range checks {
			if match(e) {
				return true
			}
		}
		return false
	}
}

func AllEvents(filters ...EventPredicate) EventPredicate {
	checks := slices.Clone(filters)
	return func(e ObjectEvent) bool {
		for _, match := range checks {
			if !match(e) {
				return false
			}
		}
		return true
	}
}

// Incarnation changes and the first step of finalization must remain
// observable even when the selected field itself did not change.
func (e ObjectEvent) lifecycleChange() bool {
	return e.Kind != EventUpdated || e.Old.UID != e.New.UID ||
		(e.Old.DeletionTimestamp == nil && e.New.DeletionTimestamp != nil)
}

func GenerationChanged(e ObjectEvent) bool {
	return e.lifecycleChange() || e.Old.Generation != e.New.Generation
}

func LabelsChanged(e ObjectEvent) bool {
	return e.lifecycleChange() || !maps.Equal(e.Old.Labels, e.New.Labels)
}

func AnnotationsChanged(e ObjectEvent) bool {
	return e.lifecycleChange() || !maps.Equal(e.Old.Annotations, e.New.Annotations)
}

func ResourceVersionChanged(e ObjectEvent) bool {
	return e.lifecycleChange() || e.Old.ResourceVersion != e.New.ResourceVersion
}

func (s source) eventFilter() EventPredicate {
	if len(s.controllers) == 0 {
		return nil
	}
	return s.controllers[0].Filter
}

func (s source) matches(event ObjectEvent) bool {
	match := s.eventFilter()
	return match == nil || match(event)
}

func eventFilterNamed(name string) (EventPredicate, error) {
	switch name {
	case "generation":
		return GenerationChanged, nil
	case "labels":
		return LabelsChanged, nil
	case "annotations":
		return AnnotationsChanged, nil
	case "resource-version":
		return ResourceVersionChanged, nil
	default:
		return nil, fmt.Errorf("unknown event filter %q", name)
	}
}
