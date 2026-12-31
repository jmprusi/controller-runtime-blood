package main

import (
	"fmt"
	"maps"
	"slices"
)

// KeyFunc maps one immutable object to zero or more join keys. The same
// key can be shared by many objects. Empty keys and duplicates are ignored.
type KeyFunc func(*Object) []string

// FieldIndex is scoped to one resource and namespace. Remembering the last
// keys for each object lets us remove stale entries without rescanning the
// cache or re-evaluating the callback on a deletion tombstone.
type FieldIndex struct {
	scope   Resource
	extract KeyFunc
	byName  map[string][]string
	byKey   map[string]map[string]struct{}
}

func NewFieldIndex(extract KeyFunc) *FieldIndex {
	return newScopedFieldIndex("", extract)
}

func newScopedFieldIndex(scope string, extract KeyFunc) *FieldIndex {
	return &FieldIndex{scope: Resource{Namespace: scope}, extract: extract, byName: make(map[string][]string), byKey: make(map[string]map[string]struct{})}
}

func (f *FieldIndex) objectKey(obj *Object) string {
	return f.scope.key(obj.Namespace, obj.Name)
}

func (f *FieldIndex) Put(obj *Object) {
	name := f.objectKey(obj)
	values := slices.Clone(f.extract(obj))
	slices.Sort(values)
	keys := slices.Compact(values)
	if len(keys) > 0 && keys[0] == "" {
		keys = keys[1:]
	}
	if slices.Equal(f.byName[name], keys) {
		return
	}
	f.Delete(name)
	if len(keys) == 0 {
		return
	}
	f.byName[name] = keys
	for _, key := range keys {
		if f.byKey[key] == nil {
			f.byKey[key] = make(map[string]struct{})
		}
		f.byKey[key][name] = struct{}{}
	}
}

func (f *FieldIndex) Delete(name string) {
	for _, key := range f.byName[name] {
		delete(f.byKey[key], name)
		if len(f.byKey[key]) == 0 {
			delete(f.byKey, key)
		}
	}
	delete(f.byName, name)
}

// Lookup returns a detached list of matching object names in lexical order.
func (f *FieldIndex) Lookup(value string) []string {
	return slices.Sorted(maps.Keys(f.byKey[value]))
}

// FieldMapping pairs two indexes for joins, or maps a secondary observation
// directly to concrete request keys without indexing root objects.
type FieldMapping struct {
	Resource            Resource
	eventKeys, rootKeys KeyFunc
	requests            RequestMapper
	handler             RequestHandler
	explicitScope       bool
}

type mappingState struct {
	events, roots *FieldIndex
	requests      RequestMapper
	handler       RequestHandler
}

// Map inherits its root's namespace. Multi-namespace registrations join
// only objects in the same namespace.
func (m *Manager) Map(name, version, kind string, eventKeys, rootKeys KeyFunc) error {
	return m.addMapping(name, Resource{Version: version, Kind: kind}, false, eventKeys, rootKeys)
}

// MapFrom watches exactly the given resource scope. Keys are compared
// literally across scopes. The mapper must supply any namespace qualifiers
// it requires. Object identities always retain their own namespace.
func (m *Manager) MapFrom(name string, resource Resource, eventKeys, rootKeys KeyFunc) error {
	return m.addMapping(name, resource, true, eventKeys, rootKeys)
}

func (m *Manager) addMapping(name string, resource Resource, explicit bool, eventKeys, rootKeys KeyFunc) error {
	if eventKeys == nil || rootKeys == nil {
		return fmt.Errorf("mapping requires event and root key functions")
	}
	return m.registerMapping(name, FieldMapping{Resource: resource, eventKeys: eventKeys, rootKeys: rootKeys, explicitScope: explicit})
}

func (m *Manager) registerMapping(name string, mapping FieldMapping) error {
	resource := mapping.Resource
	for i := range m.controllers {
		entry := &m.controllers[i]
		if entry.name != name {
			continue
		}
		if (mapping.requests != nil || mapping.handler != nil) && (entry.policy.Request == nil || resource.Namespace != entry.resource.Namespace) {
			return fmt.Errorf("controller %s requires a keyed registration with the same mapping scope", name)
		}
		if !mapping.explicitScope {
			resource.Namespace = entry.resource.Namespace
			if resource.Namespace == "" {
				return fmt.Errorf("controller %s requires a namespaced root for --map", name)
			}
		}
		if len(entry.owned)+len(entry.mappings) >= 63 {
			return fmt.Errorf("controller %s supports at most 63 secondary sources", name)
		}
		if err := resource.validateScope(); err != nil {
			return err
		}
		if entry.watchesKind(resource) {
			return fmt.Errorf("controller %s repeats a resource", name)
		}
		mapping.Resource = resource
		entry.mappings = append(entry.mappings, mapping)
		return nil
	}
	return fmt.Errorf("unknown controller %q", name)
}

// MapFields joins values found through object fields, literal map keys
// and explicit [*] array steps. A leaf may be a string or a list of strings.
func (m *Manager) MapFields(name, version, kind, eventPath, rootPath string) error {
	return m.mapFields(name, Resource{Version: version, Kind: kind}, false, eventPath, rootPath)
}

// MapFieldsFrom compares field values across explicitly selected scopes.
func (m *Manager) MapFieldsFrom(name string, resource Resource, eventPath, rootPath string) error {
	return m.mapFields(name, resource, true, eventPath, rootPath)
}

func (m *Manager) mapFields(name string, resource Resource, explicit bool, eventPath, rootPath string) error {
	eventKeys, err := fieldKeys(eventPath)
	if err != nil {
		return err
	}
	rootKeys, err := fieldKeys(rootPath)
	if err != nil {
		return err
	}
	return m.addMapping(name, resource, explicit, eventKeys, rootKeys)
}

// Implicit joins stay inside a namespace. Reader indexes are independent
// of this routing rule and use the original field value.
func joinIndex(scope string, extract KeyFunc) *FieldIndex {
	if !multiScope(scope) {
		return NewFieldIndex(extract)
	}
	return newScopedFieldIndex(scope, func(obj *Object) []string {
		values := extract(obj)
		keys := make([]string, 0, len(values))
		for _, value := range values {
			if value != "" {
				keys = append(keys, obj.Namespace+"/"+value)
			}
		}
		return keys
	})
}

func (c *ownerChain) prepareMappings() error {
	for _, m := range c.mappings {
		if m.requests != nil || m.handler != nil {
			c.mappingState = append(c.mappingState, mappingState{requests: m.requests, handler: m.handler})
			continue
		}
		if m.eventKeys == nil || m.rootKeys == nil {
			return fmt.Errorf("incomplete mapping for %s", m.Resource.Kind)
		}
		index := joinIndex
		if m.explicitScope {
			index = newScopedFieldIndex
		}
		c.mappingState = append(c.mappingState, mappingState{
			events: index(m.Resource.Namespace, m.eventKeys),
			roots:  index(c.stores[0].resource.Namespace, m.rootKeys),
		})
	}
	return nil
}

// Live reads are pinned to an observed, eligible root. Never translate
// arbitrary external values into a request path.
func (c *ownerChain) mapChange(q *workQueue, level int, old *Object, event ObjectEvent) error {
	// For explicit deletes, joins retain the previous indexed association
	// while a handler receives the same tombstone as the watch predicate.
	current := event.New
	if level == 0 {
		for _, m := range c.mappingState {
			if m.roots == nil {
				continue
			}
			if current == nil {
				m.roots.Delete(m.roots.objectKey(old))
				continue
			}
			name := m.roots.objectKey(current)
			previous := m.roots.byName[name]
			m.roots.Put(current)
			keys := m.roots.byName[name]
			if current.UID == "" || !c.accepts(current) || (c.accepts(old) && old.UID == current.UID && slices.Equal(previous, keys)) {
				continue
			}
			for _, k := range keys {
				if len(m.events.byKey[k]) != 0 {
					c.route(q, 0, current)
					break
				}
			}
		}
		return nil
	}
	i := level - (len(c.stores) - len(c.mappingState))
	if i < 0 {
		return nil
	}
	m := c.mappingState[i]
	if m.handler != nil {
		m.handler.enqueue(q, c.stores[0].resource, event)
		return nil
	}
	if m.requests != nil {
		m.requests.enqueue(q, c.stores[0].resource, old, current)
		return nil
	}
	names := make(map[string]struct{})
	collect := func(keys []string) {
		for _, key := range keys {
			for name := range m.roots.byKey[key] {
				names[name] = struct{}{}
			}
		}
	}
	if old != nil {
		keys := m.events.byName[m.events.objectKey(old)]
		if keys == nil && current == nil {
			// A deletion can be the first event we receive for this name.
			keys = m.events.extract(old)
		}
		collect(keys)
	}
	if current == nil {
		m.events.Delete(m.events.objectKey(old))
	} else if current != old {
		// A resync's old/current alias the same cached object. Its
		// indexed association was already collected above.
		m.events.Put(current)
		collect(m.events.byName[m.events.objectKey(current)])
	}
	for _, name := range slices.Sorted(maps.Keys(names)) {
		if root := c.stores[0].Get(name); root != nil && root.UID != "" {
			c.route(q, 0, root)
		}
	}
	return nil
}
