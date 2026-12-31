package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Resource identifies the sole watch scope of a registration. Cluster-scoped
// resources take no namespace. Use "*" for all namespaces, or a
// plus-separated selection for a shared manager registration.
type Resource struct{ Version, Kind, Namespace string }

func (r Resource) validate() error {
	if err := validateKind(operation{version: r.Version, kind: r.Kind}); err != nil {
		return err
	}
	if r.Namespace != "" && len(validation.IsDNS1123Label(r.Namespace)) != 0 {
		return fmt.Errorf("invalid namespace")
	}
	return nil
}

type Binding struct {
	excluded                                      string // Sorted, + separated namespaces omitted by a wildcard fallback.
	ownerVersions                                 ownerVersions
	metadataOnly, stripManagedFields, noBookmarks bool
	transform                                     *cacheTransform
	selectors                                     WatchSelectors
	selector                                      string
	discovery                                     *metav1.APIResourceList
	operator                                      *OperatorClient
	resource                                      Resource
	api                                           *apiClient
	path                                          string
	legacy                                        client.WithWatch
}

func Bind(ctx context.Context, endpoint, ca, token string, resource Resource) (*Binding, error) {
	return bindConfigured(ctx, connectionConfig{endpoint: endpoint, caFile: ca, tokenFile: token}, resource)
}

func bindConfigured(ctx context.Context, config connectionConfig, resource Resource) (*Binding, error) {
	if selectedScope(resource.Namespace) {
		return nil, fmt.Errorf("selected namespaces require a shared manager watch")
	}
	return bindManagerSource(ctx, config, resource, nil, nil, 0, nil)
}

func bindManagerSource(ctx context.Context, config connectionConfig, resource Resource, rest *restClientMetrics, rate *apiRate, maxRetries int, warnings *apiWarningSink) (*Binding, error) {
	if err := resource.validateScope(); err != nil {
		return nil, err
	}
	api, err := newConfiguredClient(config)
	if err != nil {
		return nil, err
	}
	api.rest, api.rate, api.maxRetries = rest, rate, maxRetries
	api.warnings = warnings
	list, err := api.discover(ctx, resource.Version)
	if err != nil {
		api.http.CloseIdleConnections()
		return nil, err
	}
	path, err := resource.collectionPath(list)
	if err != nil {
		api.http.CloseIdleConnections()
		return nil, err
	}
	return &Binding{resource: resource, api: api, path: path, selector: enabled + "=true", discovery: list}, nil
}

func (b *Binding) Close() { b.api.http.CloseIdleConnections() }

func (t queueTransport) CloseIdleConnections() {
	if closer, ok := t.RoundTripper.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

// Object is immutable while a reconciliation is in flight. Data is used by
// the typed legacy client. Generic callbacks receive the complete wire JSON.
type Object struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`
	Raw               json.RawMessage   `json:"-"`
	Data              map[string]string `json:"-"`
}

func (o *Object) DeepCopyObject() runtime.Object {
	copy := *o
	copy.ObjectMeta = *o.ObjectMeta.DeepCopy()
	copy.Data = maps.Clone(o.Data)
	copy.Raw = append(json.RawMessage(nil), o.Raw...)
	return &copy
}

func typedObject(cm *v1.ConfigMap) *Object {
	return &Object{TypeMeta: metav1.TypeMeta{Kind: "ConfigMap", APIVersion: "v1"}, ObjectMeta: cm.ObjectMeta, Data: cm.Data}
}

func (b *Binding) decode(raw json.RawMessage, listItem bool) (*Object, error) {
	obj := &Object{Raw: raw}
	if err := json.Unmarshal(raw, obj); err != nil {
		return nil, err
	}
	// Typed LISTs commonly supply the object type only on the enclosing list.
	if listItem {
		if obj.Kind == "" {
			obj.Kind = b.resource.Kind
		}
		if obj.APIVersion == "" {
			obj.APIVersion = b.resource.Version
		}
	}
	if obj.APIVersion != b.resource.Version || obj.Kind != b.resource.Kind {
		return nil, fmt.Errorf("expected %s %s, got %s %s", b.resource.Version, b.resource.Kind, obj.APIVersion, obj.Kind)
	}
	return obj, nil
}

func (r Mirror) read(ctx context.Context, key client.ObjectKey) (*Object, error) {
	if b := r.binding; b != nil {
		path, err := b.objectPath(key)
		if err != nil {
			return nil, err
		}
		data, err := b.api.call(ctx, "GET", path, "", nil, nil)
		if err != nil {
			return nil, err
		}
		return b.decode(data, false)
	}
	var cm v1.ConfigMap
	if err := r.Get(ctx, key, &cm); err != nil {
		return nil, err
	}
	return typedObject(&cm), nil
}

// Capture every page before dispatching any work. A continuation token is
// opaque, and all pages must belong to the same snapshot.
func (s source) seed(ctx context.Context, q *workQueue) (string, error) {
	if s.canCompactSeed() {
		s.versions = make(map[client.ObjectKey]string)
	}
	b := s.binding
	if b == nil {
		var list v1.ConfigMapList
		ctx, cancel := context.WithTimeout(ctx, requestTimeout)
		defer cancel()
		if err := s.List(ctx, &list, client.InNamespace(s.namespace), client.MatchingLabels{enabled: "true"}); err != nil {
			return "", err
		}
		for i := range list.Items {
			if err := s.observe(q, typedObject(&list.Items[i])); err != nil {
				return "", err
			}
		}
		return list.ResourceVersion, nil
	}
	q.defaultPriority = s.initialPriority()
	defer func() { q.defaultPriority = 0 }()
	return b.list(ctx, b.selector, func(obj *Object) error { return s.observe(q, obj) }, func() {
		// Workers have not started. Drop everything derived from the
		// expired snapshot, including pending and prioritized keys.
		clear(s.store)
		clear(s.versions)
		if m := q.queueStats(); m != nil {
			m.discardReady()
		}
		*q = workQueue{defaultPriority: q.defaultPriority, metrics: q.metrics, options: q.options}
	})
}

// Adapt the generic client's streaming decoder to the same watch interface
// as controller-runtime. Stop waits for the blocked HTTP read to exit.
type resourceStream struct {
	events chan watch.Event
	done   chan struct{}
	cancel context.CancelFunc
}

func (s *resourceStream) ResultChan() <-chan watch.Event { return s.events }
func (s *resourceStream) Stop()                          { s.cancel(); <-s.done }

func (b *Binding) watch(ctx context.Context, version, selector string) watch.Interface {
	ctx, cancel := context.WithCancel(ctx)
	stream := &resourceStream{make(chan watch.Event), make(chan struct{}), cancel}
	go func() {
		defer close(stream.done)
		defer close(stream.events)
		err := b.runWatch(ctx, version, selector, stream.events)
		if err == nil || ctx.Err() != nil {
			return
		}
		status := metav1.Status{Status: metav1.StatusFailure, Message: err.Error()}
		var apiErr *APIError
		if errors.As(err, &apiErr) {
			status = apiErr.Status()
			status.Message = apiErr.Error()
		}
		select {
		case stream.events <- watch.Event{Type: watch.Error, Object: &status}:
		case <-ctx.Done():
		}
	}()
	return stream
}
