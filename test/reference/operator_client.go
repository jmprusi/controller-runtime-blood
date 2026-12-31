package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The manager seeds each worker client with its controller's immutable
// discovery results. Lazily requested versions never cross credentials.
type discoveryCache struct {
	versions sync.Map // group/version -> *discoverySlot
	groups   sync.Map // group -> *groupLookup
}

type discoverySlot struct {
	atomic.Pointer[metav1.APIResourceList]
	// Serialize refreshes for this group/version without blocking cached
	// hits or holding up a concurrently invalidated replacement slot.
	refreshing chan struct{}
}

func (c *discoveryCache) slot(version string) *discoverySlot {
	if c == nil {
		return nil
	}
	if slot, ok := c.versions.Load(version); ok {
		return slot.(*discoverySlot)
	}
	slot, _ := c.versions.LoadOrStore(version, &discoverySlot{refreshing: make(chan struct{}, 1)})
	return slot.(*discoverySlot)
}

func (c *discoveryCache) put(list *metav1.APIResourceList) {
	if c != nil && list != nil {
		c.slot(list.GroupVersion).Store(list)
	}
}

type OperatorClient struct {
	fieldValidation string
	writes          *CacheReader
	ownerVersions   ownerVersions
	api             *apiClient
	metrics         *controllerMetrics
	recorder        *eventRecorder
}

// WithFieldValidation returns an independent view over the same connection
// and discovery cache. Empty inherits the outer default. Explicit per-call
// settings win. This covers create, update and patch (including apply patches)
// and their subresources, but leaves dedicated Apply methods unchanged.
func (c *OperatorClient) WithFieldValidation(mode string) (*OperatorClient, error) {
	view := *c
	if mode != "" {
		if err := (operation{verb: "patch", fieldValidation: mode}).validateWriteOptions(); err != nil {
			return nil, err
		}
		view.fieldValidation = mode
	}
	return &view, nil
}

// RecordEvent is best effort. Use short descriptive messages without
// credentials or resource payloads. Disabled recorders do no work.
func (c *OperatorClient) RecordEvent(obj *Object, category, reason, action, note string) {
	if c.recorder != nil {
		c.recorder.enqueue(obj, category, reason, action, note)
	}
}

// WithDiscoveryRefresh returns a view sharing the transport and cached
// discovery. A cached kind or subresource miss can trigger one fresh lookup
// before issuing the operation. Object requests are never replayed.
func (c *OperatorClient) WithDiscoveryRefresh() *OperatorClient {
	view, api := *c, *c.api
	api.refreshOnMiss = true
	view.api = &api
	return &view
}

// InvalidateDiscovery drops the cached group/version for the next operation.
// An in-flight lookup may complete, but only into its detached slot. Existing
// informer bindings and their collection URLs are intentionally unchanged.
func (c *OperatorClient) InvalidateDiscovery(version string) {
	if cache := c.api.discovered; cache != nil {
		cache.versions.Delete(version)
	}
}

func (b *Binding) seedOperator(bindings []*Binding) {
	api := *b.api // share the authenticated HTTP transport, including cancellation
	api.discovered = &discoveryCache{}
	for _, entry := range bindings {
		api.discovered.put(entry.discovery)
	}
	b.operator = &OperatorClient{api: &api, ownerVersions: b.ownerVersions}
}

func (b *Binding) operatorClient() *OperatorClient { return b.operator }

func operationFor(obj *Object, verb string) operation {
	return operation{verb: verb, version: obj.APIVersion, kind: obj.Kind, namespace: obj.Namespace, name: obj.Name}
}

// Execute uses the same discovery, wire format and API errors as the generic
// client. A watch belongs to an informer, never a worker's bounded attempt.
func (c *OperatorClient) Execute(ctx context.Context, op operation, body any) ([]byte, error) {
	if op.hasBody() && op.fieldValidation == "" {
		op.fieldValidation = c.fieldValidation
	}
	return c.execute(ctx, op, body)
}

func (c *OperatorClient) execute(ctx context.Context, op operation, body any) ([]byte, error) {
	if err := (Resource{op.version, op.kind, op.namespace}).validate(); err != nil {
		return nil, err
	}
	switch op.verb {
	case "get", "delete", "delete-collection", "update", "patch", "apply", "list", "create":
	default:
		return nil, fmt.Errorf("invalid worker operation %q", op.verb)
	}
	if err := op.validateNameAndSubresource(); err != nil {
		return nil, err
	}
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			return nil, err
		}
	}
	var out bytes.Buffer
	write, err := c.writes.beginRequest(ctx, &op, data)
	if err != nil {
		return nil, err
	}
	err = c.api.executeTracked(ctx, op, data, &out, c.writes)
	if err = write.finish(out.Bytes(), err); err != nil {
		return nil, err
	}
	if c.metrics != nil && !op.dryRun && (op.verb == "patch" || op.verb == "apply") {
		c.metrics.patches.Add(1)
	}
	return out.Bytes(), nil
}

// Get checks identity and optimistic locking metadata before an object can
// authorize a write. Only a confirmed NotFound means absence.
func (c *OperatorClient) Get(ctx context.Context, resource Resource, name string) (*Object, error) {
	if err := resource.validate(); err != nil {
		return nil, err
	}
	if !validObjectName(name) {
		return nil, fmt.Errorf("invalid object name")
	}
	op := operation{verb: "get", version: resource.Version, kind: resource.Kind, namespace: resource.Namespace, name: name}
	raw, err := c.Execute(ctx, op, nil)
	if objectNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	b := Binding{resource: resource}
	obj, err := b.decode(raw, false)
	if err != nil {
		return nil, err
	}
	if obj.Name != name || obj.Namespace != resource.Namespace || obj.UID == "" || obj.ResourceVersion == "" {
		return nil, fmt.Errorf("unexpected identity or missing revision for %s %s", resource.Kind, name)
	}
	return obj, nil
}

// Only a named HTTP 404 with consistent status fields authorizes creation
// or the release of a finalizer. A discovery error is not an object lookup.
func objectNotFound(err error) bool {
	var lookup *discoveryError
	var status *APIError
	return errors.As(err, &status) && !errors.As(err, &lookup) && !status.inconsistent404 && status.HTTPCode == 404 && status.Code == 404 &&
		(status.Reason == "" || status.Reason == metav1.StatusReasonNotFound)
}

// Missing or plain-text bodies are valid HTTP errors. If the server sent a
// structured error, inspect the original fields before Status defaults can
// hide a malformed code, a conflicting reason or duplicate JSON members.
func validMissingResponse(body []byte) bool {
	raw := bytes.TrimSpace(body)
	if len(raw) == 0 || raw[0] != '{' && raw[0] != '[' {
		return true
	}
	fields, err := childJSON(raw)
	if err != nil {
		return false
	}
	for key, expected := range map[string]any{
		"kind": "Status", "status": "Failure", "code": json.Number("404"), "reason": "NotFound",
	} {
		if value, present := fields[key]; present && value != expected {
			return false
		}
	}
	return true
}

// Delete only the observed revision. A replacement with the same name must
// survive, and an update requires another ownership check.
func (c *OperatorClient) Delete(ctx context.Context, obj *Object) error {
	if obj.UID == "" || obj.ResourceVersion == "" {
		return fmt.Errorf("delete requires UID and resourceVersion")
	}
	op := operationFor(obj, "delete")
	op.deleteOptions = &metav1.DeleteOptions{
		TypeMeta:      metav1.TypeMeta{APIVersion: "v1", Kind: "DeleteOptions"},
		Preconditions: &metav1.Preconditions{UID: &obj.UID, ResourceVersion: &obj.ResourceVersion},
	}
	_, err := c.Execute(ctx, op, nil)
	// DELETE can acknowledge an already missing object in a Status body.
	// Callers still need a separate GET before releasing a finalizer.
	var status *APIError
	if objectNotFound(err) || errors.As(err, &status) && status.HTTPCode == 200 && status.Code == 404 && apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (c *OperatorClient) SetFinalizer(ctx context.Context, obj *Object, key string, present bool) (bool, error) {
	if key == "" || obj.ResourceVersion == "" || obj.UID == "" {
		return false, fmt.Errorf("finalizer requires a key, UID and resourceVersion")
	}
	if slices.Contains(obj.Finalizers, key) == present {
		return false, nil
	}
	if present && obj.DeletionTimestamp != nil {
		return false, fmt.Errorf("cannot add a finalizer during deletion")
	}
	keys := make([]string, 0, len(obj.Finalizers)+1)
	for _, f := range obj.Finalizers {
		if f != key {
			keys = append(keys, f)
		}
	}
	if present {
		keys = append(keys, key)
	}
	_, err := c.Execute(ctx, operationFor(obj, "patch"), map[string]any{"metadata": map[string]any{"resourceVersion": obj.ResourceVersion, "finalizers": keys}})
	return err == nil, err
}

func (c *OperatorClient) PatchStatus(ctx context.Context, obj *Object, status any) error {
	if obj.UID == "" || obj.ResourceVersion == "" {
		return fmt.Errorf("status requires UID and resourceVersion")
	}
	op := operationFor(obj, "patch")
	op.status = true
	_, err := c.Execute(ctx, op, map[string]any{"metadata": map[string]string{"resourceVersion": obj.ResourceVersion}, "status": status})
	return err
}

func controlledBy(child, root *Object) bool {
	return (&OperatorClient{}).ControlledBy(child, root)
}

// ListPage returns one decoded page. On a continued request the opaque token
// supersedes ResourceVersion. Omit Namespace to list all namespaces.
func (c *OperatorClient) ListPage(ctx context.Context, resource Resource, opts ListOptions) (ObjectList, error) {
	op, err := opts.operation(resource)
	if err != nil {
		return ObjectList{}, err
	}
	return c.api.readList(ctx, op, false)
}

// ListObjects follows every page of a single snapshot. Any failure,
// including token expiry, discards the partial collection.
func (c *OperatorClient) ListObjects(ctx context.Context, resource Resource, opts ListOptions) (ObjectList, error) {
	op, err := opts.operation(resource)
	if err != nil {
		return ObjectList{}, err
	}
	return c.api.readList(ctx, op, true)
}

// GetMetadata returns only metadata, with the original resource identity.
// A missing named object returns nil. A missing discovery endpoint is an error.
func (c *OperatorClient) GetMetadata(ctx context.Context, resource Resource, name string) (*Object, error) {
	if err := resource.validate(); err != nil {
		return nil, err
	}
	if !validObjectName(name) {
		return nil, fmt.Errorf("invalid object name")
	}
	op := operation{verb: "get", version: resource.Version, kind: resource.Kind, namespace: resource.Namespace, name: name, metadataOnly: true}
	obj, err := c.api.getMetadata(ctx, op)
	if objectNotFound(err) {
		return nil, nil
	}
	return obj, err
}
