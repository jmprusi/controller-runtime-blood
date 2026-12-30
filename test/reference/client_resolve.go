package main

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	kjson "sigs.k8s.io/json"
)

// RESTMapping identifies one root resource and its canonical API scope.
type RESTMapping struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Group      string `json:"group"`
	Version    string `json:"version"`
	Resource   string `json:"resource"`
	Namespaced bool   `json:"namespaced"`
}

func validateMapping(group, kind, apiVersion string) error {
	if group != "" && len(validation.IsDNS1123Subdomain(group)) != 0 {
		return fmt.Errorf("invalid API group")
	}
	if apiVersion == "" {
		return validateKind(operation{version: "v1", kind: kind})
	}
	if (group == "" && apiVersion != "v1") || (group != "" && !strings.HasPrefix(apiVersion, group+"/")) {
		return fmt.Errorf("API version does not match group")
	}
	return validateKind(operation{version: apiVersion, kind: kind})
}

// A missing namespaced field cannot safely default to cluster scope. Preserve
// the distinction while decoding, before handing the typed list to the cache.
func decodeResourceList(version string, body []byte) (*metav1.APIResourceList, error) {
	var wire struct {
		metav1.TypeMeta
		GroupVersion string `json:"groupVersion"`
		Resources    []struct {
			metav1.APIResource
			Scope *bool `json:"namespaced"`
		} `json:"resources"`
	}
	duplicates, err := kjson.UnmarshalStrict(body, &wire, kjson.DisallowDuplicateFields)
	if err != nil || len(duplicates) != 0 || wire.GroupVersion != version ||
		(wire.Kind != "" && wire.Kind != "APIResourceList") || (wire.APIVersion != "" && wire.APIVersion != "v1") ||
		wire.Resources == nil {
		return nil, fmt.Errorf("invalid discovery response for %s", version)
	}
	list := &metav1.APIResourceList{TypeMeta: wire.TypeMeta, GroupVersion: version, APIResources: make([]metav1.APIResource, len(wire.Resources))}
	for i, r := range wire.Resources {
		if r.Scope == nil || r.Name == "" || r.Kind == "" {
			return nil, fmt.Errorf("invalid resource in %s discovery", version)
		}
		r.Namespaced = *r.Scope
		list.APIResources[i] = r.APIResource
	}
	return list, nil
}

// Validate every advertised pair before using any of it to construct a URL.
func groupVersions(group string, body []byte) ([]string, error) {
	var info metav1.APIGroup
	duplicates, err := kjson.UnmarshalStrict(body, &info, kjson.DisallowDuplicateFields)
	if err != nil || len(duplicates) != 0 || info.Name != group || len(info.Versions) == 0 ||
		(info.Kind != "" && info.Kind != "APIGroup") || (info.APIVersion != "" && info.APIVersion != "v1") {
		return nil, fmt.Errorf("invalid discovery response for group %s", group)
	}
	versions := make([]string, 0, len(info.Versions))
	seen := map[string]bool{}
	preferred := info.PreferredVersion
	if preferred != (metav1.GroupVersionForDiscovery{}) {
		versions = append(versions, preferred.GroupVersion)
	}
	for _, v := range info.Versions {
		if len(validation.IsDNS1123Label(v.Version)) != 0 || v.GroupVersion != group+"/"+v.Version || seen[v.GroupVersion] {
			return nil, fmt.Errorf("invalid version in %s discovery", group)
		}
		seen[v.GroupVersion] = true
		if v != preferred {
			versions = append(versions, v.GroupVersion)
		}
	}
	if len(versions) != len(info.Versions) {
		return nil, fmt.Errorf("preferred version not served for %s", group)
	}
	return versions, nil
}

// A group lookup belongs to one authenticated client. Invalidating while a
// fetch is in progress detaches it, so late replies cannot restore stale data.
type groupLookup struct {
	ready    chan struct{}
	versions []string
	err      error
}

func (c *apiClient) servedVersions(ctx context.Context, group string) ([]string, error) {
	lookup := &groupLookup{ready: make(chan struct{})}
	cache := c.discovered
	if cache != nil {
		if actual, loaded := cache.groups.LoadOrStore(group, lookup); loaded {
			pending := actual.(*groupLookup)
			select {
			case <-pending.ready:
				return pending.versions, pending.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	defer close(lookup.ready)
	data, err := c.call(ctx, http.MethodGet, "/apis/"+group, "", nil, nil)
	if err != nil {
		lookup.err = &discoveryError{err}
	} else {
		lookup.versions, lookup.err = groupVersions(group, data)
	}
	if lookup.err != nil && cache != nil {
		cache.groups.CompareAndDelete(group, lookup)
	}
	return lookup.versions, lookup.err
}

// InvalidateGroup forgets the served versions and all cached resource lists
// for this group, including explicit versions. The core group is "".
func (c *OperatorClient) InvalidateGroup(group string) {
	cache := c.api.discovered
	if cache == nil {
		return
	}
	cache.groups.Delete(group)
	cache.versions.Range(func(key, value any) bool {
		version := key.(string)
		if (group == "" && version == "v1") || strings.HasPrefix(version, group+"/") {
			cache.versions.CompareAndDelete(key, value)
		}
		return true
	})
}

// ResolveKind uses the preferred then advertised versions, unless apiVersion
// pins a full G/V. The empty group always maps directly through /api/v1.
func (c *OperatorClient) ResolveKind(ctx context.Context, group, kind, apiVersion string) (RESTMapping, error) {
	if err := validateMapping(group, kind, apiVersion); err != nil {
		return RESTMapping{}, err
	}
	versions := []string{apiVersion}
	if group == "" {
		versions[0] = "v1"
	} else if apiVersion == "" {
		var err error
		versions, err = c.api.servedVersions(ctx, group)
		if err != nil {
			return RESTMapping{}, err
		}
	}
	for _, gv := range versions {
		_, list, err := c.api.resolveTarget(ctx, operation{verb: "list", version: gv, kind: kind})
		if _, missing := err.(*discoveryMiss); missing {
			continue
		}
		if err != nil {
			return RESTMapping{}, err
		}
		version := strings.TrimPrefix(gv, group+"/")
		for _, root := range list.APIResources {
			if root.Kind != kind || strings.Contains(root.Name, "/") {
				continue
			}
			if (root.Group != "" && root.Group != group) || (root.Version != "" && root.Version != version) {
				return RESTMapping{}, fmt.Errorf("unexpected group/version for %s", kind)
			}
			for _, other := range list.APIResources {
				if other.Name == root.Name && other.Kind != kind {
					return RESTMapping{}, fmt.Errorf("ambiguous resource for %s", kind)
				}
			}
			return RESTMapping{gv, kind, group, version, root.Name, root.Namespaced}, nil
		}
	}
	return RESTMapping{}, &discoveryMiss{fmt.Errorf("kind %s not found in served versions", kind)}
}
