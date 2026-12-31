package main

import (
	"fmt"
	"maps"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

func clusterPolicy(mode string) bool {
	return mode == "--watch-cluster-value" || mode == "--watch-cluster-count" || mode == "--watch-cluster-collection-count"
}

func dynamicPolicy(mode string) bool {
	return clusterPolicy(mode) || mode == "--watch-value" || mode == "--watch-count" || mode == "--watch-collection-count"
}

// A sample policy couples a cache read with the mapping that wakes the
// controller when the result could change. The manager itself has no
// knowledge of counts, annotation names or ConfigMap contents.
func registerCachePolicy(m *Manager, flag string, selectors cacheSelectors) error {
	mode, spec, _ := strings.Cut(flag, "=")
	parts := strings.Split(spec, ",")
	cluster := clusterPolicy(mode)
	dynamic := dynamicPolicy(mode)
	collection := mode == "--watch-collection-count" || mode == "--watch-cluster-collection-count"
	byController := mode == "--index-controller-uid"
	count := mode == "--cache-count" || mode == "--watch-count" || mode == "--watch-cluster-count"
	var limit uint64
	if collection && len(parts) == 4 {
		raw, ok := strings.CutPrefix(parts[3], "limit=")
		n, err := strconv.ParseUint(raw, 10, 63)
		if !ok || err != nil {
			return fmt.Errorf("expected limit=0..9223372036854775807 for %s", mode)
		}
		limit = n
		parts = parts[:3]
	}
	noPaths := collection || byController
	if noPaths && len(parts) != 3 || !noPaths && (len(parts) < 5 || !count && len(parts) != 5) {
		return fmt.Errorf("invalid %s arguments", mode)
	}
	name, version, kind := parts[0], parts[1], parts[2]
	var entry *registration
	for i := range m.controllers {
		if m.controllers[i].name == name {
			entry = &m.controllers[i]
			break
		}
	}
	if entry == nil || entry.policy.readsCache() || !m.ShareInformers {
		return fmt.Errorf("%s requires --share-informers and one cache policy per registered controller", mode)
	}
	secondary := Resource{Version: version, Kind: kind, Namespace: entry.resource.Namespace}
	if byController {
		return registerControllerUIDPolicy(m, entry, secondary, selectors)
	}
	if cluster {
		secondary.Namespace = ""
	}
	targetFor := func(obj *Object) Resource {
		target := secondary
		if !cluster {
			target.Namespace = obj.Namespace
		}
		return target
	}
	var eventPath, rootPath string
	var rootKeys KeyFunc
	if !collection {
		eventPath, rootPath = parts[3], parts[4]
		if !count {
			eventPath, rootPath = "metadata.name", parts[3]
		}
		var err error
		rootKeys, err = fieldKeys(rootPath)
		if err != nil {
			return err
		}
	}
	if dynamic {
		if err := secondary.validateScope(); err != nil {
			return err
		}
		if !cluster && secondary.Namespace == "" || entry.watchesKind(secondary) {
			return fmt.Errorf("controller %s needs a distinct source in the requested scope for %s", name, mode)
		}
	} else if err := m.MapFields(name, version, kind, eventPath, rootPath); err != nil {
		return err
	}
	annotation := entry.policy.Annotation
	if collection {
		query := CacheQuery{Selector: selectors[name], Limit: int64(limit)}
		delete(selectors, name)
		entry.policy.DesiredCached = func(obj *Object, reader *CacheReader) (string, bool, error) {
			current, present := obj.Annotations[annotation]
			if obj.UID == "" {
				return current, present, nil
			}
			items, ready, err := reader.ReadCollection(targetFor(obj), "", query, obj)
			if err != nil || !ready {
				return current, present, err
			}
			return strconv.Itoa(len(items)), true, nil
		}
	} else if !count {
		values, err := fieldKeys(parts[4])
		if err != nil {
			return err
		}
		entry.policy.DesiredCached = func(obj *Object, reader *CacheReader) (string, bool, error) {
			targetResource := targetFor(obj)
			keys := rootKeys(obj)
			var target string
			if len(keys) != 0 {
				target = keys[0]
			}
			var item *Object
			var err error
			if dynamic {
				// A pending initial list is different from a confirmed miss.
				// Keep the annotation until the manager schedules a live read.
				current, present := obj.Annotations[annotation]
				if obj.UID == "" {
					return current, present, nil
				}
				var ready bool
				item, ready, err = reader.ReadObject(targetResource, "", target, obj)
				if err != nil || !ready {
					return current, present, err
				}
			} else if target != "" {
				item, err = reader.Get(targetResource, target)
			}
			if err != nil || item == nil {
				return "", false, err
			}
			if result := values(item); len(result) > 0 {
				return result[0], true, nil
			}
			return "", false, nil
		}
	} else {
		routes, filters, err := countOptions(dynamic, eventPath, rootKeys, parts[5:])
		if err != nil {
			return err
		}
		filters.Selector = selectors[name]
		delete(selectors, name)
		if !dynamic {
			if err := m.IndexField(name, version, kind, eventPath); err != nil {
				return err
			}
			for path := range filters.Fields {
				if err := m.IndexField(name, version, kind, path); err != nil {
					return err
				}
			}
		}
		entry.policy.DesiredCached = func(obj *Object, reader *CacheReader) (string, bool, error) {
			targetResource := targetFor(obj)
			set := WatchSet{Fields: make(map[string][]string)}
			var slots []countSlot
			for _, route := range routes {
				keys := route.keys(obj)
				if route.slot != "" {
					slot := countSlot{name: route.slot}
					slot.set.addCountRoute(route.path, keys)
					slots = append(slots, slot)
					continue
				}
				set.addCountRoute(route.path, keys)
			}
			// A single static equality can start at the smallest filter
			// bucket. Multiple routes need a single snapshot of the union.
			if !dynamic && len(set.Fields[eventPath]) == 1 && len(filters.Fields) > 0 {
				query := filters
				query.Fields = maps.Clone(filters.Fields)
				query.Fields[eventPath] = set.Fields[eventPath][0]
				items, err := reader.List(targetResource, query)
				return strconv.Itoa(len(items)), true, err
			}
			if dynamic {
				current, present := obj.Annotations[annotation]
				if obj.UID == "" {
					return current, present, nil
				}
				var ready bool
				var err error
				if len(slots) != 0 {
					slots = append(slots, countSlot{set: set})
					set, ready, err = watchCountSlots(reader, targetResource, obj, slots)
				} else if len(routes) == 1 {
					ready, err = reader.WatchField(targetResource, eventPath, set.Fields[eventPath], obj)
				} else {
					ready, err = reader.WatchSet(targetResource, set, obj)
				}
				if err != nil || !ready {
					return current, present, err
				}
			}
			if len(set.Names) == 0 && len(set.Fields) == 0 {
				return "0", true, nil
			}
			if dynamic {
				for path := range filters.Fields {
					if err := reader.IndexField(targetResource, path); err != nil {
						return "", false, err
					}
				}
			}
			n, err := reader.CountMatches(targetResource, set, filters)
			return strconv.Itoa(n), true, err
		}
	}
	entry.policy.Desired = nil
	if cluster {
		return m.AllowDynamicCluster(name, version, kind)
	}
	return nil
}

type countRoute struct {
	slot string
	path string // empty for an explicit name subscription
	keys KeyFunc
}

type countSlot struct {
	name string
	set  WatchSet
}

func (set *WatchSet) addCountRoute(path string, keys []string) {
	if len(keys) == 0 {
		return
	}
	if path == "" {
		set.Names = append(set.Names, keys...)
	} else {
		if set.Fields == nil {
			set.Fields = make(map[string][]string)
		}
		set.Fields[path] = append(set.Fields[path], keys...)
	}
}

// Install active routes before detaching empty ones so a move between
// slots keeps the collection synced. Count a single snapshot of the union.
func watchCountSlots(reader *CacheReader, resource Resource, root *Object, slots []countSlot) (WatchSet, bool, error) {
	var all WatchSet
	for _, slot := range slots {
		all.addCountRoute("", slot.set.Names)
		for path, values := range slot.set.Fields {
			all.addCountRoute(path, values)
		}
	}
	for _, name := range all.Names {
		if !validObjectName(name) {
			return all, false, fmt.Errorf("invalid dependency name")
		}
	}
	ready := true
	for _, empty := range []bool{false, true} {
		for _, slot := range slots {
			if (len(slot.set.Names) == 0 && len(slot.set.Fields) == 0) != empty {
				continue
			}
			var synced bool
			var err error
			if slot.name == "" {
				synced, err = reader.WatchSet(resource, slot.set, root)
			} else if empty {
				synced, err = reader.UnwatchSlot(resource, slot.name, root)
			} else {
				synced, err = reader.WatchSetSlot(resource, slot.name, slot.set, root)
			}
			if err != nil {
				return all, false, err
			}
			ready = ready && synced
		}
	}
	return all, ready, nil
}

// Parse routes and filters separately so their order cannot change validation.
func countOptions(dynamic bool, eventPath string, rootKeys KeyFunc, args []string) ([]countRoute, CacheQuery, error) {
	if _, err := fieldKeys(eventPath); err != nil {
		return nil, CacheQuery{}, err
	}
	routes := []countRoute{{path: eventPath, keys: rootKeys}}
	slots := map[string]bool{}
	query := CacheQuery{Labels: map[string]string{}, Fields: map[string]string{}}
	for _, arg := range args {
		k, v, ok := strings.Cut(arg, "=")
		if rest, named := strings.CutPrefix(k, "slot:"); dynamic && named {
			slot, path, split := strings.Cut(rest, ":")
			if !ok || !split || len(validation.IsDNS1123Label(slot)) > 0 || slots[slot] {
				return nil, CacheQuery{}, fmt.Errorf("invalid or duplicate watch slot")
			}
			slots[slot] = true
			if path == "name" {
				path = ""
			} else if _, err := fieldKeys(path); err != nil {
				return nil, CacheQuery{}, err
			}
			keys, err := fieldKeys(v)
			if err != nil {
				return nil, CacheQuery{}, err
			}
			routes = append(routes, countRoute{slot: slot, path: path, keys: keys})
			continue
		}
		if dynamic && (strings.HasPrefix(arg, "name:") || strings.HasPrefix(arg, "match:")) {
			path, root := "", strings.TrimPrefix(arg, "name:")
			if event, match := strings.CutPrefix(k, "match:"); match {
				if _, err := fieldKeys(event); err != nil {
					return nil, CacheQuery{}, err
				}
				path, root = event, v
			}
			keys, err := fieldKeys(root)
			if err != nil {
				return nil, CacheQuery{}, err
			}
			routes = append(routes, countRoute{path: path, keys: keys})
			continue
		}
		if path, field := strings.CutPrefix(k, "field:"); field {
			if v == "" || query.Fields[path] != "" {
				return nil, CacheQuery{}, fmt.Errorf("empty or duplicate field filter %q", arg)
			}
			if _, err := fieldKeys(path); err != nil {
				return nil, CacheQuery{}, err
			}
			query.Fields[path] = v
			continue
		}
		_, duplicate := query.Labels[k]
		if !ok || duplicate || len(validation.IsQualifiedName(k)) != 0 || len(validation.IsValidLabelValue(v)) != 0 {
			return nil, CacheQuery{}, fmt.Errorf("invalid or duplicate cache label %q", arg)
		}
		query.Labels[k] = v
	}
	for _, route := range routes {
		path := route.path
		if path == "" {
			path = "metadata.name"
		}
		if _, conflict := query.Fields[path]; conflict {
			return nil, CacheQuery{}, fmt.Errorf("field filter conflicts with route %q", path)
		}
	}
	return routes, query, nil
}
