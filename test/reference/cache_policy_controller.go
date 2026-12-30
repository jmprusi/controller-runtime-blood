package main

import "strconv"

const controllerUIDAlias = "@controller-uid"

func controllerUIDKeys(obj *Object) []string {
	if ref := ownerOf(obj); ref != nil {
		return []string{string(ref.UID)}
	}
	return nil
}

// Use the same extractor for routing changes and querying the cache.
// This example counts references by UID. It does not authorize writes to
// children and does not replace the runtime's controlling-owner checks.
func registerControllerUIDPolicy(m *Manager, entry *registration, source Resource, selectors cacheSelectors) error {
	if err := m.Map(entry.name, source.Version, source.Kind, controllerUIDKeys,
		func(obj *Object) []string { return []string{string(obj.UID)} }); err != nil {
		return err
	}
	if err := m.IndexFunc(entry.name, source, controllerUIDAlias, controllerUIDKeys); err != nil {
		return err
	}
	selector := selectors[entry.name]
	delete(selectors, entry.name)
	annotation := entry.policy.Annotation
	entry.policy.Desired = nil
	entry.policy.DesiredCached = func(obj *Object, reader *CacheReader) (string, bool, error) {
		if obj.UID == "" {
			current, present := obj.Annotations[annotation]
			return current, present, nil
		}
		child := source
		child.Namespace = obj.Namespace
		items, err := reader.List(child, CacheQuery{
			Selector: selector, Fields: map[string]string{controllerUIDAlias: string(obj.UID)},
		})
		return strconv.Itoa(len(items)), true, err
	}
	return nil
}
