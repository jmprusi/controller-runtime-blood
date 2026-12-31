package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The callback copies just these values. In particular it never publishes
// shared maps or retains a reference to the informer's mutable object graph.
type projectedConfigMap struct {
	NS      string `json:"ns"`
	Name    string `json:"name"`
	UID     string `json:"uid"`
	RV      string `json:"rv"`
	Message string `json:"message"`
}

type cacheProjectionResult struct {
	Left      projectedConfigMap   `json:"left"`
	Right     projectedConfigMap   `json:"right"`
	Missing   bool                 `json:"missing"`
	Matches   []projectedConfigMap `json:"matches"`
	Limited   []projectedConfigMap `json:"limited"`
	Scoped    []projectedConfigMap `json:"scoped"`
	Empty     []projectedConfigMap `json:"empty"`
	Outside   bool                 `json:"outside"`
	Unindexed bool                 `json:"unindexed"`
}

func projectConfigMap(cm *corev1.ConfigMap) projectedConfigMap {
	return projectedConfigMap{cm.Namespace, cm.Name, string(cm.UID), cm.ResourceVersion, cm.Data["message"]}
}

// Match the ordinary LIST + WATCH startup used by this managed source.
type projectionListFirst struct {
	toolscache.ListerWatcher
	toolscache.ListerWatcherWithContext
}

func (projectionListFirst) IsWatchListSemanticsUnSupported() bool { return true }

func TestCacheProjectionUpstream(t *testing.T) {
	checkCacheProjection(t, func(ctx context.Context, file, left, right string) (out cacheProjectionResult, err error) {
		// Reuse the fixture's single group-version discovery for the mapper.
		// No live client is used for any of the object reads.
		c, err := attachedUpstreamClient(ctx, file)
		if err != nil {
			return out, err
		}
		cfg, err := clientcmd.BuildConfigFromFlags("", file)
		if err != nil {
			return out, err
		}
		cfg.Proxy = http.ProxyURL(nil)
		reader, err := cache.New(cfg, cache.Options{
			Mapper: c.RESTMapper(), ReaderFailOnMissingInformer: true,
			DefaultNamespaces: map[string]cache.Config{left: {}, right: {}},
			NewInformer: func(lw toolscache.ListerWatcher, obj runtime.Object, period time.Duration, indexes toolscache.Indexers) toolscache.SharedIndexInformer {
				return toolscache.NewSharedIndexInformer(projectionListFirst{lw, toolscache.ToListerWatcherWithContext(lw)}, obj, period, indexes)
			},
		})
		if err != nil {
			return out, err
		}
		if err := reader.IndexField(ctx, &corev1.ConfigMap{}, "data.role", func(obj client.Object) []string {
			return []string{obj.(*corev1.ConfigMap).Data["role"]}
		}); err != nil {
			return out, err
		}
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- reader.Start(ctx) }()
		defer func() {
			cancel()
			if stopErr := <-done; stopErr != nil && err == nil {
				err = stopErr
			}
		}()
		if !reader.WaitForCacheSync(ctx) {
			return out, fmt.Errorf("cache synchronization failed: %v", ctx.Err())
		}
		get := func(ns, name string) (projectedConfigMap, error) {
			var cm corev1.ConfigMap
			err := reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &cm, client.UnsafeDisableDeepCopy)
			return projectConfigMap(&cm), err
		}
		list := func(ns, team, index string, limit int64) ([]projectedConfigMap, error) {
			var cms corev1.ConfigMapList
			if err := reader.List(ctx, &cms, client.UnsafeDisableDeepCopy, client.InNamespace(ns),
				client.MatchingFields{index: "worker"}, client.MatchingLabels{"team": team}, client.Limit(limit)); err != nil {
				return nil, err
			}
			rows := make([]projectedConfigMap, len(cms.Items))
			for i := range cms.Items {
				rows[i] = projectConfigMap(&cms.Items[i])
			}
			return rows, nil
		}
		if out.Left, err = get(left, "demo"); err != nil {
			return out, err
		}
		if out.Right, err = get(right, "demo"); err != nil {
			return out, err
		}
		_, miss := get(left, "not-found")
		out.Missing = apierrors.IsNotFound(miss)
		if out.Matches, err = list("", "blue", "data.role", 0); err != nil {
			return out, err
		}
		if out.Limited, err = list("", "blue", "data.role", 2); err != nil {
			return out, err
		}
		if out.Scoped, err = list(right, "blue", "data.role", 0); err != nil {
			return out, err
		}
		if out.Empty, err = list("", "absent", "data.role", 0); err != nil {
			return out, err
		}
		_, badGet := get("default", "demo")
		_, badList := list("default", "blue", "data.role", 0)
		out.Outside = badGet != nil && !apierrors.IsNotFound(badGet) && badList != nil
		_, badIndex := list(left, "blue", "data.missing", 0)
		out.Unindexed = badIndex != nil
		return out, nil
	})
}

func checkCacheProjection(t *testing.T, run func(context.Context, string, string, string) (cacheProjectionResult, error)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	namespaces := []string{"dev", "qa"}
	var data [2]corev1.ConfigMapList
	for i, ns := range namespaces {
		data[i] = corev1.ConfigMapList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"}, ListMeta: metav1.ListMeta{ResourceVersion: "18"}}
		for j, row := range []struct{ name, team, role string }{
			{"wrong-team", "red", "worker"}, {"wrong-role", "blue", "reader"}, {"demo", "blue", "worker"}, {"peer", "blue", "worker"},
		} {
			data[i].Items = append(data[i].Items, corev1.ConfigMap{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
				ObjectMeta: metav1.ObjectMeta{Name: row.name, Namespace: ns, UID: types.UID(ns + "-" + row.name), ResourceVersion: fmt.Sprint(i*4 + j + 1), Labels: map[string]string{"team": row.team}},
				Data:       map[string]string{"message": ns + "/" + row.name + " ☃", "role": row.role, "private": "never project this field"},
			})
		}
	}
	var discovery atomic.Int32
	var lists, watches [2]atomic.Int32
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		q := r.URL.Query()
		if r.ProtoMajor != 2 || r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer cache-reader" ||
			q.Get("labelSelector") != "" || q.Get("fieldSelector") != "" || q.Get("continue") != "" ||
			(q.Get("limit") != "" && q.Get("limit") != "500") {
			t.Error("unexpected transport, credentials or leaked cache query")
			w.WriteHeader(400)
			return
		}
		if r.URL.Path == "/api/v1" {
			discovery.Add(1)
			_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["list","watch"]}]}`)
			return
		}
		for i, ns := range namespaces {
			if r.URL.Path != "/api/v1/namespaces/"+ns+"/configmaps" {
				continue
			}
			if q.Get("watch") == "" {
				lists[i].Add(1)
				_ = json.NewEncoder(w).Encode(data[i])
				return
			}
			if q.Get("watch") != "true" || q.Get("resourceVersion") != "18" {
				t.Error("watch did not use list cursor")
			}
			watches[i].Add(1)
			w.(http.Flusher).Flush()
			select {
			case <-ctx.Done():
			case <-r.Context().Done():
			}
			return
		}
		t.Errorf("unexpected direct request to %s", r.URL.Path)
		w.WriteHeader(http.StatusForbidden)
	}))
	s.EnableHTTP2 = true
	ca := warningTLS(t, s)
	t.Cleanup(s.Close)
	conf := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: local
  cluster: {server: %q, certificate-authority-data: %s}
contexts:
- name: local
  context: {cluster: local, user: worker}
current-context: local
users:
- name: worker
  user: {token: cache-reader}
`, s.URL, base64.StdEncoding.EncodeToString(ca))
	file := filepath.Join(t.TempDir(), "cache.yaml")
	if err := os.WriteFile(file, []byte(conf), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := run(ctx, file, namespaces[0], namespaces[1])
	if err != nil {
		t.Fatal(err)
	}
	if discovery.Load() != 1 {
		t.Fatalf("discovery calls: %d", discovery.Load())
	}
	var all, right []projectedConfigMap
	for i, ns := range namespaces {
		// The source can finish immediately after cache sync, racing the
		// initial watch dial. No second feed or relist is permitted.
		if lists[i].Load() != 1 || watches[i].Load() > 1 {
			t.Errorf("%s lists=%d watches=%d", ns, lists[i].Load(), watches[i].Load())
		}
		for _, cm := range data[i].Items[2:] {
			row := projectConfigMap(&cm)
			all = append(all, row)
			if i == 1 {
				right = append(right, row)
			}
		}
	}
	if got.Left != all[0] || got.Right != right[0] || !got.Missing || !got.Outside || !got.Unindexed {
		t.Errorf("unexpected scoped Get or invalid access results: %+v", got)
	}
	// The native implementation sorts keys. The upstream index does not,
	// so even limited lists are checked by membership and uniqueness.
	verify := func(name string, rows, allowed []projectedConfigMap, size int) {
		t.Helper()
		if rows == nil || len(rows) != size {
			t.Fatalf("%s: expected %d rows, got %#v", name, size, rows)
		}
		remaining := make(map[projectedConfigMap]bool, len(allowed))
		for _, item := range allowed {
			remaining[item] = true
		}
		for _, item := range rows {
			if !remaining[item] {
				t.Errorf("%s: duplicate or unexpected projection: %+v", name, item)
			}
			delete(remaining, item)
		}
	}
	verify("matches", got.Matches, all, 4)
	verify("limited", got.Limited, all, 2)
	verify("scoped", got.Scoped, right, 2)
	verify("empty", got.Empty, nil, 0)
}
