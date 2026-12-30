package main

import (
	"context"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The mapping belongs to this registration. A shared physical child feed
// never broadens another controller's accepted parent types.
type ownerVersion struct {
	resource  Resource
	reference string
	level     int
}
type ownerVersions []ownerVersion

// AllowOwnerVersion accepts a second served version of a declared owner.
// Resolve it during manager startup, not from untrusted watch payloads.
func (m *Manager) AllowOwnerVersion(name, version, kind, reference string) error {
	group, _, grouped := strings.Cut(version, "/")
	other, _, ok := strings.Cut(reference, "/")
	if !grouped || !ok || group != other || version == reference || (Resource{Version: reference, Kind: kind}).validate() != nil {
		return fmt.Errorf("owner version must be a different version of the same API group")
	}
	for i := range m.controllers {
		entry := &m.controllers[i]
		if entry.name != name {
			continue
		}
		level, parent, ok := entry.ownerLevel(Resource{Version: version, Kind: kind})
		if !ok {
			return fmt.Errorf("unregistered owner %s %s", version, kind)
		}
		if !slices.Contains(entry.parents, level) && !(level == 0 && (entry.policy.Operator != nil || entry.policy.Request != nil)) {
			return fmt.Errorf("controller %s does not use this owner", name)
		}
		item := ownerVersion{parent, reference, level}
		if slices.Contains(entry.ownerVersions, item) || len(entry.ownerVersions) >= 32 {
			return fmt.Errorf("duplicate or excessive owner version")
		}
		entry.ownerVersions = append(entry.ownerVersions, item)
		return nil
	}
	return fmt.Errorf("unknown controller %q for owner version", name)
}

func (aliases ownerVersions) bind(ctx context.Context, bindings []*Binding) error {
	if len(aliases) == 0 {
		return nil
	}
	versions := map[string]*metav1.APIResourceList{}
	for _, b := range bindings {
		versions[b.resource.Version] = b.discovery
	}
	for _, alias := range aliases {
		b := bindings[alias.level]
		other := alias.resource
		other.Version = alias.reference
		list := versions[other.Version]
		if list == nil {
			var err error
			list, err = b.api.discover(ctx, other.Version)
			if err != nil {
				return fmt.Errorf("owner version %s: %w", other.Version, err)
			}
			versions[other.Version] = list
		}
		path, err := other.collectionPath(list)
		if err != nil {
			return fmt.Errorf("owner version %s: %w", other.Version, err)
		}
		if strings.TrimPrefix(path, discoveryPath(other.Version)) != strings.TrimPrefix(b.path, discoveryPath(b.resource.Version)) {
			return fmt.Errorf("owner version %s refers to a different resource", other.Version)
		}
	}
	bindings[0].ownerVersions = slices.Clone(aliases)
	return nil
}

func (aliases ownerVersions) matches(parent *Object, ref *metav1.OwnerReference) bool {
	if ref == nil || parent == nil || ref.Name != parent.Name || ref.Kind != parent.Kind || ref.UID == "" || ref.UID != parent.UID {
		return false
	}
	if parent.APIVersion == ref.APIVersion {
		return true
	}
	for _, alias := range aliases {
		r := alias.resource
		if r.Kind == parent.Kind && r.Version == parent.APIVersion && alias.reference == ref.APIVersion && r.acceptsNamespace(parent.Namespace) {
			return true
		}
	}
	return false
}

// ControlledBy checks the same concrete parent UID, name, kind and scope.
// Without an explicitly verified mapping the API version must match exactly.
func (c *OperatorClient) ControlledBy(child, root *Object) bool {
	return child != nil && root != nil && (root.Namespace == "" || root.Namespace == child.Namespace) && c.ownerVersions.matches(root, ownerOf(child))
}
