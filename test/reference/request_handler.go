package main

import (
	"fmt"
	"strings"
)

// RequestHandler sees one immutable event after its secondary predicates.
// Initial/Added carry New, Updated carries Old and New, Deleted carries the
// wire tombstone and Lost the previous object with DeleteStateUnknown set.
type RequestHandler func(ObjectEvent) []RequestKey

// HandleRequests watches a static secondary in the keyed controller's scope.
// A pure handler may return zero or more keys, including absent roots. Only
// valid names in the event namespace are admitted. Queues deduplicate per
// event and apply their normal coalescing, priority and retry rules.
func (m *Manager) HandleRequests(name string, resource Resource, handler RequestHandler) error {
	if handler == nil {
		return fmt.Errorf("expected a request event handler")
	}
	return m.registerMapping(name, FieldMapping{Resource: resource, explicitScope: true, handler: handler})
}

func (handler RequestHandler) enqueue(q *workQueue, root Resource, event ObjectEvent) {
	obj := event.New
	if obj == nil {
		obj = event.Old
	}
	if obj == nil || !root.acceptsNamespace(obj.Namespace) ||
		event.Old != nil && event.Old.Namespace != obj.Namespace {
		return
	}
	ns := obj.Namespace
	names := make(requestNames)
	names.collect(ns, handler(event))
	names.enqueue(q, ns)
}

// Compile the example's field choices once. Keep their order relative to
// existing --map-request sources and register only one feed per group-kind.
type requestRoute struct {
	resource Resource
	field    string
	phases   map[string]KeyFunc
}

func addRequestRoute(routes []requestRoute, scope, flag, value string) ([]requestRoute, error) {
	parts := strings.Split(value, ",")
	if flag == "--map-request" && len(parts) != 3 {
		return nil, fmt.Errorf("expected --map-request=VERSION,KIND,FIELD_PATH")
	}
	if flag == "--handle-request" && len(parts) != 4 {
		return nil, fmt.Errorf("expected --handle-request=VERSION,KIND,EVENT,FIELD_PATH")
	}
	resource := Resource{Version: parts[0], Kind: parts[1], Namespace: scope}
	if flag == "--map-request" {
		return append(routes, requestRoute{resource: resource, field: parts[2]}), nil
	}
	phase := parts[2]
	switch phase {
	case "initial", "create", "update-old", "update-new", "delete", "unknown-delete":
	default:
		return nil, fmt.Errorf("unknown request event phase")
	}
	extract, err := fieldKeys(parts[3])
	if err != nil {
		return nil, err
	}
	for _, existing := range routes {
		if existing.resource != resource {
			continue
		}
		if existing.phases == nil || existing.phases[phase] != nil {
			return nil, fmt.Errorf("duplicate request mapping or event phase")
		}
		existing.phases[phase] = extract
		return routes, nil
	}
	return append(routes, requestRoute{resource: resource, phases: map[string]KeyFunc{phase: extract}}), nil
}

func (route requestRoute) keys(event ObjectEvent) []RequestKey {
	var keys []RequestKey
	collect := func(phase string, obj *Object) {
		if extract := route.phases[phase]; extract != nil && obj != nil {
			for _, name := range extract(obj) {
				keys = append(keys, RequestKey{Namespace: obj.Namespace, Name: name})
			}
		}
	}
	switch event.Kind {
	case EventInitial:
		collect("initial", event.New)
	case EventAdded:
		collect("create", event.New)
	case EventUpdated:
		collect("update-old", event.Old)
		collect("update-new", event.New)
	case EventDeleted:
		collect("delete", event.Old)
	case EventLost:
		collect("unknown-delete", event.Old)
	}
	return keys
}
