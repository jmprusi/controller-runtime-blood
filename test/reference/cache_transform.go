package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// StripManagedFields omits field ownership history from an informer.
// This is applied before cache indexes, mappings and callbacks observe the
// event. Explicit client reads still return the requested representation.
func (m *Manager) StripManagedFields(name, version, kind string) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{stripManagedFields: true})
}

// StripDynamicManagedFields applies the transform to future subscriptions.
func (m *Manager) StripDynamicManagedFields(name, version, kind string) error {
	return m.configureSource(name, Resource{Version: version, Kind: kind}, watchSource{dynamic: true, stripManagedFields: true})
}

func (m *Manager) selectTransformFlags(specs, readers []string) error {
	for _, flag := range specs {
		option, spec, _ := strings.Cut(flag, "=")
		parts := strings.Split(spec, ",")
		if option == "--namespace-transform" {
			if len(parts) != 5 {
				return fmt.Errorf("expected --namespace-transform=CONTROLLER,API_VERSION,KIND,NAMESPACE,MODE")
			}
			if err := m.SetNamespaceTransform(parts[0], parts[1], parts[2], parts[3], NamespaceTransform(parts[4])); err != nil {
				return err
			}
			continue
		}
		if len(parts) != 3 {
			return fmt.Errorf("expected %s=CONTROLLER,API_VERSION,KIND", option)
		}
		selectSource, selectDynamic := m.StripManagedFields, m.StripDynamicManagedFields
		if option == "--strip-status" {
			selectSource, selectDynamic = m.StripStatus, m.StripDynamicStatus
		} else if option == "--retain-managed-fields" {
			selectSource, selectDynamic = m.RetainManagedFields, m.RetainDynamicManagedFields
		}
		if declaredDynamic(readers, spec) {
			selectSource = selectDynamic
		}
		if err := selectSource(parts[0], parts[1], parts[2]); err != nil {
			return err
		}
	}
	return nil
}

// Keep unknown values as RawMessage. Both the parsed ObjectMeta and the
// retained bytes must omit managedFields, including for metadata-only feeds.
func stripManagedFields(raw json.RawMessage) (json.RawMessage, error) {
	if !bytes.Contains(raw, []byte(`"managedFields"`)) && !bytes.Contains(raw, []byte(`\u`)) {
		return raw, nil
	}
	var obj, meta map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return nil, fmt.Errorf("invalid cache object")
	}
	if obj["metadata"] == nil {
		return raw, nil
	}
	if json.Unmarshal(obj["metadata"], &meta) != nil {
		return nil, fmt.Errorf("invalid cache metadata")
	}
	if _, ok := meta["managedFields"]; !ok {
		return raw, nil
	}
	delete(meta, "managedFields")
	cleaned, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	obj["metadata"] = cleaned
	return json.Marshal(obj)
}

func (b *Binding) observedObject(raw json.RawMessage, listItem, bookmark bool) (*Object, error) {
	if !bookmark && b.transform != nil {
		return b.transformObserved(raw, listItem)
	}
	if b.stripManagedFields {
		var err error
		raw, err = stripManagedFields(raw)
		if err != nil {
			return nil, err
		}
	}
	if b.metadataOnly {
		return metadataObject(b.resource, raw, listItem, bookmark)
	}
	return b.decode(raw, listItem)
}
