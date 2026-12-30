package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ListOptions selects objects and controls the maximum size of each page.
// Continue is for ListPage only. ListKind defaults to the item kind plus
// "List", and can be overridden for a CRD with a custom spec.names.listKind.
type ListOptions struct {
	LabelSelector, FieldSelector string
	ResourceVersion, Continue    string
	ResourceVersionMatch         metav1.ResourceVersionMatch
	TimeoutSeconds               int64 // Server timeout per page. Zero omits the option.
	ListKind                     string
	Limit                        int64
	MetadataOnly                 bool
}

// ObjectList preserves server order and raw item JSON. ResourceVersion
// belongs to the collection snapshot, not any one item's revision.
type ObjectList struct {
	APIVersion, Kind          string
	ResourceVersion, Continue string
	Items                     []*Object
	rawMetadata               json.RawMessage
}

func (opts ListOptions) operation(resource Resource) (operation, error) {
	if opts.Limit < 0 {
		return operation{}, fmt.Errorf("invalid list limit")
	}
	op := operation{
		verb: "list", version: resource.Version, kind: resource.Kind, namespace: resource.Namespace,
		labelSelector: opts.LabelSelector, fieldSelector: opts.FieldSelector,
		resourceVersionMatch: opts.ResourceVersionMatch, timeoutSeconds: opts.TimeoutSeconds,
		resourceVersion: opts.ResourceVersion, continuation: opts.Continue, listKind: opts.ListKind, metadataOnly: opts.MetadataOnly,
	}
	if opts.Limit > 0 {
		op.limit = strconv.FormatInt(opts.Limit, 10)
	}
	return op, nil
}

func (op operation) validateList(all bool) error {
	if err := op.validateCollectionOptions(); err != nil {
		return err
	}
	if op.verb != "list" || all && op.continuation != "" {
		return fmt.Errorf("all pages requires a list without a starting continuation")
	}
	if op.listKind != "" {
		if op.listKind == "Status" || op.listKind == op.kind || validateKind(operation{version: op.version, kind: op.listKind}) != nil {
			return fmt.Errorf("invalid list kind")
		}
	}
	return (Resource{op.version, op.kind, op.namespace}).validate()
}

func collectionScope(discovery *metav1.APIResourceList, op operation) Resource {
	// A namespaced list without a namespace addresses the global collection.
	// Keep the discovered URL fixed and qualify only the local identity keys.
	scope := Resource{op.version, op.kind, op.namespace}
	if scope.Namespace == "" {
		for _, api := range discovery.APIResources {
			if api.Kind == op.kind && !strings.Contains(api.Name, "/") && api.Namespaced {
				scope.Namespace = "*"
				break
			}
		}
	}
	return scope
}

func (c *apiClient) readList(ctx context.Context, op operation, all bool) (ObjectList, error) {
	return c.readListPages(ctx, op, all, nil)
}

// An automatic dependency has one concrete scope. Check it against the same
// discovery document that resolved the URL before issuing even the first page.
func (c *apiClient) readListPages(ctx context.Context, op operation, all bool, expected *Resource) (_ ObjectList, err error) {
	if op.metadataOnly {
		defer func() { err = metadataError(err) }()
	}
	if err := op.validateList(all); err != nil {
		return ObjectList{}, err
	}
	target, discovery, err := c.resolveTarget(ctx, op)
	if err != nil {
		return ObjectList{}, err
	}
	path := target.path
	scope := collectionScope(discovery, op)
	if expected != nil && *expected != scope {
		return ObjectList{}, fmt.Errorf("discovered resource scope differs from dependency")
	}
	kind := op.listKind
	if kind == "" {
		kind = op.kind + "List"
	}
	result := ObjectList{APIVersion: op.version, Kind: kind}
	accept := "application/json"
	if op.metadataOnly {
		result.APIVersion, result.Kind = metadataVersion, metadataListKind
		accept = metadataListAccept
	}
	seen := make(map[string]bool)
	keys := make(map[string]bool)
	for {
		if op.continuation != "" {
			// The opaque continuation embeds the snapshot. The API server
			// rejects a separate resourceVersion on subsequent requests.
			seen[op.continuation] = true
			op.resourceVersion = ""
			op.resourceVersionMatch = ""
		}
		page := path
		if query := op.query(); query != "" {
			page += "?" + query
		}
		body, err := c.callWithAccept(ctx, http.MethodGet, page, "", accept, nil, nil)
		if err != nil {
			return ObjectList{}, err
		}
		if err := result.appendPage(scope, op, body, keys); err != nil {
			return ObjectList{}, err
		}
		if seen[result.Continue] {
			return ObjectList{}, fmt.Errorf("repeated list continuation")
		}
		if !all || result.Continue == "" {
			if all {
				result.rawMetadata = nil
			}
			return result, nil
		}
		op.continuation = result.Continue
	}
}

func (result *ObjectList) appendPage(scope Resource, op operation, body []byte, keys map[string]bool) error {
	var page struct {
		APIVersion string            `json:"apiVersion"`
		Kind       string            `json:"kind"`
		Metadata   json.RawMessage   `json:"metadata"`
		Items      []json.RawMessage `json:"items"`
	}
	var meta struct {
		ResourceVersion string          `json:"resourceVersion"`
		Continue        json.RawMessage `json:"continue"`
		Remaining       *int64          `json:"remainingItemCount"`
	}
	if json.Unmarshal(body, &page) != nil || json.Unmarshal(page.Metadata, &meta) != nil ||
		(page.Items == nil && (!op.metadataOnly || !validMetadataItems(page.APIVersion, page.Kind, page.Items, body))) {
		return fmt.Errorf("invalid list metadata or items array")
	}
	if op.metadataOnly {
		if !metadataListType(scope, op.listKind, page.APIVersion, page.Kind) {
			return fmt.Errorf("unexpected metadata list type")
		}
		result.rawMetadata = page.Metadata
	} else if page.APIVersion != result.APIVersion || page.Kind != result.Kind {
		return fmt.Errorf("expected a %s %s page", result.APIVersion, result.Kind)
	}
	if meta.ResourceVersion == "" || result.ResourceVersion != "" && result.ResourceVersion != meta.ResourceVersion {
		return fmt.Errorf("missing or inconsistent list resourceVersion")
	}
	if meta.Remaining != nil && *meta.Remaining < 0 {
		return fmt.Errorf("invalid remainingItemCount")
	}
	result.ResourceVersion, result.Continue = meta.ResourceVersion, ""
	if token := meta.Continue; token != nil && (token[0] != '"' || json.Unmarshal(token, &result.Continue) != nil) {
		return fmt.Errorf("invalid list continuation")
	}
	for _, raw := range page.Items {
		var obj *Object
		var err error
		if op.metadataOnly {
			obj, err = metadataObject(scope, raw, true, false)
		} else {
			obj, err = listObject(scope, raw)
		}
		if err != nil {
			return err
		}
		key := scope.key(obj.Namespace, obj.Name)
		if keys[key] {
			return fmt.Errorf("duplicate list object %q", key)
		}
		keys[key] = true
		result.Items = append(result.Items, obj)
	}
	return nil
}

// LIST items may omit GVK, but explicit identity must match. Decode only
// the metadata needed by operators. Unknown fields and numbers stay raw.
func listObject(scope Resource, raw json.RawMessage) (*Object, error) {
	var item struct {
		APIVersion json.RawMessage   `json:"apiVersion"`
		Kind       json.RawMessage   `json:"kind"`
		Metadata   metav1.ObjectMeta `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &item); err != nil {
		return nil, fmt.Errorf("invalid list item")
	}
	matches := func(field json.RawMessage, expected string) bool {
		var actual string
		return field == nil || json.Unmarshal(field, &actual) == nil && actual == expected
	}
	meta := item.Metadata
	if !matches(item.APIVersion, scope.Version) || !matches(item.Kind, scope.Kind) ||
		!validObjectName(meta.Name) || !scope.acceptsNamespace(meta.Namespace) ||
		meta.UID == "" || meta.ResourceVersion == "" || meta.Generation < 0 {
		return nil, fmt.Errorf("invalid list item identity or revision for %s", scope.Kind)
	}
	return &Object{
		TypeMeta:   metav1.TypeMeta{APIVersion: scope.Version, Kind: scope.Kind},
		ObjectMeta: meta, Raw: raw,
	}, nil
}

// Publish only after every page has passed validation. A merged list has
// no continuation or remainingItemCount, even when its first page did.
func (result ObjectList) write(out io.Writer) error {
	items := make([]json.RawMessage, len(result.Items))
	for i, obj := range result.Items {
		items[i] = obj.Raw
	}
	var metadata any = metav1.ListMeta{ResourceVersion: result.ResourceVersion}
	if result.rawMetadata != nil {
		metadata = result.rawMetadata
	}
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(struct {
		metav1.TypeMeta
		Metadata any               `json:"metadata"`
		Items    []json.RawMessage `json:"items"`
	}{
		metav1.TypeMeta{APIVersion: result.APIVersion, Kind: result.Kind},
		metadata, items,
	}); err != nil {
		return err
	}
	_, err := data.WriteTo(out)
	return err
}
