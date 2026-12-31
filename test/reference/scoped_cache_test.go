package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Each report is also a barrier. The fixture never advances the watch past a
// checkpoint until the reader has actually observed and reported the snapshot.
type scopedReport struct {
	Name    string `json:"name"`
	UID     string `json:"uid"`
	RV      string `json:"rv"`
	Role    string `json:"role"`
	Count   int    `json:"count"`
	Indexed string `json:"indexed"`
	Stale   int    `json:"stale"`
	Missing bool   `json:"missing"`
	Denied  bool   `json:"denied"`
}

type scopedRun func(context.Context, string, func(scopedReport) error) error

func TestScopedCacheUpstream(t *testing.T) {
	checkScopedCache(t, runScopedCache)
}

// Start a real application-owned cache. There is deliberately no manager,
// controller, workqueue, write client or live reader in this example.
func runScopedCache(ctx context.Context, endpoint string, emit func(scopedReport) error) (err error) {
	cfg := &rest.Config{Host: endpoint, Proxy: http.ProxyURL(nil)}
	transport, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return err
	}
	dc, err := discovery.NewDiscoveryClientForConfigAndClient(cfg, transport)
	if err != nil {
		return err
	}
	resources, err := dc.ServerResourcesForGroupVersionWithContext(ctx, "v1")
	if err != nil {
		return err
	}
	gv := metav1.GroupVersionForDiscovery{GroupVersion: resources.GroupVersion, Version: "v1"}
	reader, err := cache.New(cfg, cache.Options{
		Mapper: restmapper.NewDiscoveryRESTMapper([]*restmapper.APIGroupResources{{
			Group:              metav1.APIGroup{Versions: []metav1.GroupVersionForDiscovery{gv}, PreferredVersion: gv},
			VersionedResources: map[string][]metav1.APIResource{"v1": resources.APIResources},
		}}),
		DefaultNamespaces:           map[string]cache.Config{"dev": {}},
		DefaultLabelSelector:        labels.SelectorFromSet(labels.Set{"team": "blue"}),
		ReaderFailOnMissingInformer: true,
		NewInformer: func(lw toolscache.ListerWatcher, obj runtime.Object, period time.Duration, indexes toolscache.Indexers) toolscache.SharedIndexInformer {
			return toolscache.NewSharedIndexInformer(projectionListFirst{lw, toolscache.ToListerWatcherWithContext(lw)}, obj, period, indexes)
		},
	})
	if err != nil {
		return err
	}
	if err := reader.IndexField(ctx, &corev1.ConfigMap{}, "data.role", func(obj client.Object) []string {
		return []string{obj.(*corev1.ConfigMap).Data["role"]}
	}); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- reader.Start(ctx); cancel() }()
	defer func() {
		cancel()
		if stopErr := <-done; stopErr != nil && err == nil {
			err = stopErr
		}
	}()
	if !reader.WaitForCacheSync(ctx) {
		return fmt.Errorf("scoped cache never synced: %w", ctx.Err())
	}

	get := func(ns, name string) (corev1.ConfigMap, error) {
		var cm corev1.ConfigMap
		err := reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &cm)
		return cm, err
	}
	list := func(ns string, opts ...client.ListOption) ([]corev1.ConfigMap, error) {
		var cms corev1.ConfigMapList
		err := reader.List(ctx, &cms, append(opts, client.InNamespace(ns))...)
		return cms.Items, err
	}
	_, outsideGet := get("other", "demo")
	_, outsideList := list("other")
	_, badIndex := list("dev", client.MatchingFields{"data.message": "x"})
	otherKind := reader.Get(ctx, client.ObjectKey{Namespace: "dev", Name: "demo"}, &corev1.Secret{})
	var uncached *cache.ErrResourceNotCached
	denied := outsideGet != nil && !apierrors.IsNotFound(outsideGet) && outsideList != nil && badIndex != nil && errors.As(otherKind, &uncached)
	cm, err := get("dev", "demo")
	if err != nil {
		return err
	}
	cm.Data["role"] = "local edit" // Get must not expose the store by reference.
	for i, stage := range []struct{ name, rv, previous, missing string }{
		{"demo", "10", "marker", "absent"},
		{"demo", "160", "worker", "absent"},
		{"replacement", "200", "marker", "demo"},
		{"replacement", "201", "leader", "gone"},
	} {
		// Initial reads are immediate after sync. After a relist client-go
		// may deliver inserts and the missed deletions in different deltas.
		if i > 0 {
			err := wait.PollUntilContextCancel(ctx, 5*time.Millisecond, true, func(ctx context.Context) (bool, error) {
				got, err := get("dev", stage.name)
				if apierrors.IsNotFound(err) {
					return false, nil
				}
				if err != nil || got.ResourceVersion != stage.rv {
					return false, err
				}
				if i == 2 {
					rows, err := list("dev")
					return len(rows) == 1, err
				}
				return true, nil
			})
			if err != nil {
				return fmt.Errorf("waiting for RV %s: %w", stage.rv, err)
			}
		}
		got, err := get("dev", stage.name)
		if err != nil {
			return err
		}
		rows, err := list("dev")
		if err != nil {
			return err
		}
		indexed, err := list("dev", client.MatchingFields{"data.role": got.Data["role"]}, client.MatchingLabels{"team": "blue"})
		if err != nil {
			return err
		}
		old, err := list("dev", client.MatchingFields{"data.role": stage.previous})
		if err != nil {
			return err
		}
		_, miss := get("dev", stage.missing)
		report := scopedReport{Name: got.Name, UID: string(got.UID), RV: got.ResourceVersion, Role: got.Data["role"], Count: len(rows), Stale: len(old), Missing: apierrors.IsNotFound(miss), Denied: denied}
		if len(indexed) == 1 {
			report.Indexed = indexed[0].Name
		}
		if err := emit(report); err != nil {
			return err
		}
	}
	return nil
}

func checkScopedCache(t *testing.T, run scopedRun) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	expected := []scopedReport{
		{"demo", "uid-demo", "10", "worker", 2, "demo", 0, true, true},
		{"demo", "uid-demo", "160", "marker", 2, "demo", 0, true, true},
		{"replacement", "uid-replacement", "200", "leader", 1, "replacement", 0, true, true},
		{"replacement", "uid-replacement", "201", "finished", 1, "replacement", 0, true, true},
	}
	ready := [3]chan struct{}{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	reports := 0
	emit := func(got scopedReport) error {
		if reports >= len(expected) || got != expected[reports] {
			return fmt.Errorf("unexpected cache report %d: %+v", reports, got)
		}
		if reports < len(ready) {
			close(ready[reports])
		}
		reports++
		return nil
	}
	object := func(name, role string, rv int) corev1.ConfigMap {
		return corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Namespace: "dev", Name: name, UID: types.UID("uid-" + name), ResourceVersion: fmt.Sprint(rv), Labels: map[string]string{"team": "blue"}},
			Data:       map[string]string{"role": role},
		}
	}

	var step atomic.Int32
	stopped := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		encoder := json.NewEncoder(w)
		q := r.URL.Query()
		phase := step.Add(1)
		if phase == 1 && r.Method == "GET" && r.URL.Path == "/api/v1" && len(q) == 0 {
			_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[
                {"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["get","list","watch"]},
                {"name":"secrets","singularName":"secret","namespaced":true,"kind":"Secret","verbs":["get","list","watch"]}]}`)
			return
		}
		fail := func() {
			t.Errorf("unexpected scoped cache request %d: %s %s", phase, r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			cancel()
		}
		if r.Method != "GET" || r.URL.Path != attachedCollection || q.Get("labelSelector") != "team=blue" || q.Has("fieldSelector") || q.Has("sendInitialEvents") {
			fail()
			return
		}
		page := func(rv, token string, item corev1.ConfigMap) {
			_ = encoder.Encode(corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"},
				ListMeta: metav1.ListMeta{ResourceVersion: rv, Continue: token}, Items: []corev1.ConfigMap{item}})
		}
		watch, rv, token := q.Get("watch"), q.Get("resourceVersion"), q.Get("continue")
		if watch == "" && q.Get("limit") == "500" {
			switch {
			case phase == 2 && token == "":
				page("10", "next+/=", object("gone", "peer", 9))
				return
			case phase == 3 && token == "next+/=":
				page("10", "", object("demo", "worker", 10))
				return
			case phase == 5 && token == "":
				page("200", "", object("replacement", "leader", 200))
				return
			}
		}
		if watch != "true" || token != "" || !(phase == 4 && rv == "10" || phase == 6 && rv == "200") {
			fail()
			return
		}
		flush := w.(http.Flusher)
		flush.Flush()
		await := func(index int) bool {
			select {
			case <-ready[index]:
				return true
			case <-ctx.Done():
				return false
			case <-r.Context().Done():
				return false
			}
		}
		send := func(cm corev1.ConfigMap) bool {
			err := encoder.Encode(map[string]any{"type": "MODIFIED", "object": cm})
			flush.Flush()
			return err == nil
		}
		if phase == 4 {
			if !await(0) {
				return
			}
			// A standalone store has no dispatcher to drain the usual
			// 128-entry subscriber channel. Drive it beyond that bound.
			for revision := 11; revision < 160; revision++ {
				if !send(object("demo", "worker", revision)) {
					return
				}
			}
			if !send(object("demo", "marker", 160)) || !await(1) {
				return
			}
			_, _ = io.WriteString(w, `{"type":"ERROR","object":{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Expired","message":"old watch","code":410}}`+"\n")
			return
		}
		if !await(2) || !send(object("replacement", "finished", 201)) {
			return
		}
		select {
		case <-r.Context().Done():
			close(stopped)
		case <-ctx.Done():
		}
	}))
	defer server.Close()
	defer cancel() // Release a handler blocked on an unmet barrier on test failure.
	if err := run(ctx, server.URL, emit); err != nil {
		t.Fatalf("scoped cache failed after request %d, report %d: %v", step.Load(), reports, err)
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("cache scope returned without closing the active watch")
	}
	if reports != len(expected) || step.Load() != 6 {
		t.Fatalf("got %d reports and %d requests, want 4 and 6", reports, step.Load())
	}
}
