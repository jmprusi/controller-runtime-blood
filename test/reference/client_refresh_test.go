package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func discoveryReply(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}
}

func TestDiscoveryRefreshReader(t *testing.T) {
	const fresh = `{"groupVersion":"v1","resources":[{"name":"pods","kind":"Pod","namespaced":true}]}`
	const item = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"demo","namespace":"dev","uid":"one","resourceVersion":"1"}}`
	const page = `{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"1"},"items":[` + item + `]}`
	resource := Resource{Version: "v1", Kind: "Pod", Namespace: "dev"}
	for _, method := range []string{"get", "get-metadata", "list", "page", "list-metadata", "page-metadata"} {
		t.Run(method, func(t *testing.T) {
			discovery, reads := 0, 0
			client := subresourceClient(func(req *http.Request) (*http.Response, error) {
				if req.Method != "GET" {
					t.Fatalf("unexpected method %s", req.Method)
				}
				switch req.URL.Path {
				case "/api/v1":
					discovery++
					return discoveryReply(200, fresh), nil
				case "/api/v1/namespaces/dev/pods/demo":
					reads++
					return discoveryReply(200, item), nil
				case "/api/v1/namespaces/dev/pods":
					reads++
					return discoveryReply(200, page), nil
				default:
					return nil, fmt.Errorf("unexpected path %s", req.URL)
				}
			})
			client.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "namespaces", Kind: "Namespace"}}})
			view := client.WithDiscoveryRefresh()
			if _, err := client.Get(t.Context(), resource, "demo"); err == nil || discovery != 0 {
				t.Fatal("enabled refresh on original client")
			}
			for range 2 {
				opts := ListOptions{MetadataOnly: strings.HasSuffix(method, "-metadata")}
				var err error
				switch method {
				case "get":
					_, err = view.Get(t.Context(), resource, "demo")
				case "get-metadata":
					_, err = view.GetMetadata(t.Context(), resource, "demo")
				case "list", "list-metadata":
					_, err = view.ListObjects(t.Context(), resource, opts)
				default:
					_, err = view.ListPage(t.Context(), resource, opts)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if discovery != 1 || reads != 2 {
				t.Fatalf("discovery=%d reads=%d", discovery, reads)
			}
		})
	}
}

func TestDiscoveryRefreshSubresource(t *testing.T) {
	const fresh = `{"groupVersion":"apps/v1","resources":[{"name":"deployments","kind":"Deployment","namespaced":true},{"name":"deployments/scale","kind":"Scale","group":"autoscaling","version":"v1","namespaced":true,"verbs":["patch"]}]}`
	root := metav1.APIResource{Name: "deployments", Kind: "Deployment", Namespaced: true}
	op := operation{verb: "patch", kind: "Deployment", version: "apps/v1", name: "demo", namespace: "dev", subresource: "scale"}
	body := map[string]any{"apiVersion": "autoscaling/v1", "kind": "Scale", "spec": map[string]int{"replicas": 3}}
	paths := []string{}
	client := subresourceClient(func(req *http.Request) (*http.Response, error) {
		paths = append(paths, req.Method+" "+req.URL.Path)
		if req.Method == "GET" {
			return discoveryReply(200, fresh), nil
		}
		return discoveryReply(404, `{"kind":"Status","reason":"NotFound"}`), nil
	}).WithDiscoveryRefresh()
	cache := client.api.discovered
	cache.put(&metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{root}})
	if _, err := client.Execute(t.Context(), op, body); err == nil {
		t.Fatal("missing mutation error")
	}
	if strings.Join(paths, ",") != "GET /apis/apps/v1,PATCH /apis/apps/v1/namespaces/dev/deployments/demo/scale" {
		t.Fatalf("unexpected replay: %v", paths)
	}
	for _, entries := range [][]metav1.APIResource{
		{root, root},
		{{Name: "deployments", Kind: "Deployment", Namespaced: false}},
		{{Name: "..", Kind: "Deployment", Namespaced: true}},
		{root, {Name: "deployments/scale", Kind: "Scale", Namespaced: true, Verbs: metav1.Verbs{"get"}}},
		{root, {Name: "deployments/scale", Kind: "Scale", Namespaced: false, Verbs: metav1.Verbs{"patch"}}},
	} {
		cache.put(&metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: entries})
		if _, err := client.Execute(t.Context(), op, body); err == nil || len(paths) != 2 {
			t.Fatalf("unexpected lookup on invalid discovery %v: %v", entries, paths)
		}
	}
}

func TestDiscoveryRefreshConcurrency(t *testing.T) {
	var lookups atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	client := subresourceClient(func(req *http.Request) (*http.Response, error) {
		if lookups.Add(1) == 1 {
			close(started)
			<-release
		}
		return discoveryReply(200, `{"groupVersion":"v1","resources":[{"name":"pods","kind":"Pod","namespaced":true}]}`), nil
	}).WithDiscoveryRefresh()
	client.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1"})
	op := operation{version: "v1", kind: "Pod", name: "demo", namespace: "dev", verb: "get"}
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			path, err := client.api.resolve(t.Context(), op)
			if err != nil || path != "/api/v1/namespaces/dev/pods/demo" {
				t.Errorf("resolution %q %v", path, err)
			}
		})
	}
	<-started
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := client.api.resolve(ctx, op)
	close(release)
	group.Wait()
	if err != context.Canceled || lookups.Load() != 1 {
		t.Fatalf("canceled=%v count=%d", err, lookups.Load())
	}
}

func TestDiscoveryRefreshInflightInvalidation(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	client := subresourceClient(func(req *http.Request) (*http.Response, error) {
		close(started)
		<-release
		return discoveryReply(200, `{"groupVersion":"v1","resources":[{"name":"old","kind":"Pod","namespaced":true}]}`), nil
	}).WithDiscoveryRefresh()
	client.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1"})
	op := operation{version: "v1", kind: "Pod", name: "demo", namespace: "dev", verb: "get"}
	done := make(chan error, 1)
	go func() { _, err := client.api.resolve(t.Context(), op); done <- err }()
	<-started
	client.InvalidateDiscovery("v1")
	client.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "new", Kind: "Pod", Namespaced: true}}})
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if path, err := client.api.resolve(t.Context(), op); err != nil || path != "/api/v1/namespaces/dev/new/demo" {
		t.Fatalf("overwrote new discovery: %s %v", path, err)
	}
}
