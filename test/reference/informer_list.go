package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Retry the identical URL on transient errors. This budget belongs to one
// page and is independent of both watch recovery and per-object retries.
func (b *Binding) controllerPage(ctx context.Context, path string) ([]byte, error) {
	accept := "application/json"
	if b.metadataOnly {
		accept = metadataListAccept
	}
	var recovery watchRecovery
	for {
		data, err := b.api.callWithAccept(ctx, http.MethodGet, path, "", accept, nil, nil)
		if err == nil {
			return data, nil
		}
		delay, again := recovery.next(err)
		if !again {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
}

// Visit into private, unpublished state. Even the direct queue discards
// pending work if a continuation expires before the final page.
func (b *Binding) list(ctx context.Context, selector string, visit func(*Object) error, discard func()) (string, error) {
	if selectedScope(b.resource.Namespace) {
		return "", fmt.Errorf("selected scope requires individual namespace lists")
	}
	var version string
	restarts := 0
	seen := map[string]bool{}
	query := url.Values{}
	if b.api.listPageSize > 0 {
		query.Set("limit", strconv.Itoa(b.api.listPageSize))
	}
	b.selectors.apply(query, selector)
	for {
		path := b.path
		if len(query) > 0 {
			path += "?" + query.Encode()
		}
		data, err := b.controllerPage(ctx, path)
		if err != nil {
			var status *APIError
			if len(seen) != 0 && restarts < 2 && errors.As(err, &status) && status.HTTPCode == http.StatusGone {
				// A continuation is valid for one snapshot only. Never use
				// a replacement token supplied in a 410 response.
				discard()
				restarts++
				clear(seen)
				query.Del("continue")
				version = ""
				continue
			}
			return "", err
		}
		var page struct {
			metav1.TypeMeta `json:",inline"`
			metav1.ListMeta `json:"metadata"`
			Items           []json.RawMessage `json:"items"`
		}
		if err := json.Unmarshal(data, &page); err != nil {
			return "", err
		}
		if b.metadataOnly {
			if !metadataListType(b.resource, "", page.APIVersion, page.Kind) ||
				!validMetadataItems(page.APIVersion, page.Kind, page.Items, data) {
				return "", fmt.Errorf("invalid metadata list")
			}
		} else if page.APIVersion != b.resource.Version || page.Kind == "" || page.Kind == "Status" {
			return "", fmt.Errorf("unexpected list type %s %s", page.APIVersion, page.Kind)
		}
		if len(seen) > 0 && version != page.ResourceVersion {
			return "", fmt.Errorf("inconsistent list resourceVersion")
		}
		version = page.ResourceVersion
		for _, item := range page.Items {
			obj, err := b.observedObject(item, true, false)
			if err != nil {
				return "", err
			}
			// A shared producer can start its watch before subscribers
			// process the snapshot. Reject invalid keys before publication.
			if !b.acceptsNamespace(obj.Namespace) || !validObjectName(obj.Name) {
				return "", fmt.Errorf("invalid list key %s", client.ObjectKeyFromObject(obj))
			}
			if err := visit(obj); err != nil {
				return "", err
			}
		}
		if page.Continue == "" {
			return version, nil
		}
		if seen[page.Continue] {
			return "", fmt.Errorf("repeated list continuation")
		}
		seen[page.Continue] = true
		query.Set("continue", page.Continue)
	}
}

func (b *Binding) snapshot(ctx context.Context, level int) ([]*Object, string, error) {
	var items []*Object
	if b.legacy != nil {
		var list v1.ConfigMapList
		ctx, cancel := context.WithTimeout(ctx, requestTimeout)
		defer cancel()
		if err := b.legacy.List(ctx, &list, client.InNamespace(b.resource.Namespace), client.MatchingLabels{enabled: "true"}); err != nil {
			return nil, "", err
		}
		if list.ResourceVersion == "" {
			return nil, "", fmt.Errorf("list missing resourceVersion")
		}
		for i := range list.Items {
			items = append(items, typedObject(&list.Items[i]))
		}
		return items, list.ResourceVersion, nil
	}
	version, err := b.list(ctx, b.informerSelector(level), func(obj *Object) error {
		items = append(items, obj)
		return nil
	}, func() { items = nil })
	if err == nil && version == "" {
		err = fmt.Errorf("list missing resourceVersion")
	}
	return items, version, err
}
