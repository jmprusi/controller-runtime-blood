package main

import (
	"fmt"
	"maps"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

// IndexFunc installs a pure extractor on an existing static source. The
// alias is '@' followed by a DNS label. Query it through CacheQuery.Fields
// or CountMatches. Equal aliases on a shared feed remain controller-local.
// The callback may run concurrently across namespaces and must not do I/O.
func (m *Manager) IndexFunc(name string, target Resource, alias string, keys KeyFunc) error {
	entry, err := m.indexSource(name, target)
	if err != nil {
		return err
	}
	if keys == nil || !strings.HasPrefix(alias, "@") || len(validation.IsDNS1123Label(alias[1:])) != 0 {
		return fmt.Errorf("expected a callback and an index alias @<dns-label>")
	}
	if entry.callbacks == nil {
		entry.callbacks = make(map[Resource]map[string]KeyFunc)
	}
	if entry.callbacks[target] == nil {
		entry.callbacks[target] = make(map[string]KeyFunc)
	}
	if entry.callbacks[target][alias] != nil {
		return fmt.Errorf("controller %s repeats field index %s", name, alias)
	}
	entry.callbacks[target][alias] = keys
	return nil
}

// Prefix every user-supplied alias, even a string that resembles the
// internal key. A path never starts with '@'.
func privateAlias(id int, alias string) string {
	return "@" + strconv.Itoa(id) + ":" + alias
}

func scopedFields[V any](id int, fields map[string]V) map[string]V {
	for path := range fields {
		if !strings.HasPrefix(path, "@") {
			continue
		}
		scoped := make(map[string]V, len(fields))
		for key, value := range fields {
			if strings.HasPrefix(key, "@") {
				key = privateAlias(id, key)
			}
			scoped[key] = value
		}
		return scoped
	}
	return fields
}

func (f *sharedFeed) addCallbacks(id int, callbacks map[string]KeyFunc) {
	for alias, keys := range callbacks {
		if f.callbacks == nil {
			f.callbacks = make(map[string]KeyFunc)
		}
		f.callbacks[privateAlias(id, alias)] = func(obj *Object) []string {
			// A user callback cannot mutate another subscriber's snapshot.
			return keys(obj.DeepCopyObject().(*Object))
		}
	}
}

func (f *sharedFeed) newStore() (*readerStore, error) {
	store, err := newReaderStore(f.binding.resource, f.paths)
	if err != nil {
		return nil, err
	}
	store.excluded = f.binding.excluded
	maps.Copy(store.keys, f.callbacks)
	if err := store.replace(f.initial); err != nil {
		return nil, err
	}
	return store, nil
}
