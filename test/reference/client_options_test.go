package main

import (
	"io"
	"net/http"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestClientListMatchAndTimeout(t *testing.T) {
	resource := Resource{Version: "v1", Kind: "Pod"}
	opts := ListOptions{ResourceVersion: "opaque+/=", ResourceVersionMatch: metav1.ResourceVersionMatchExact, TimeoutSeconds: 3, Limit: 1}
	var calls int
	client := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		want := "limit=1&resourceVersion=opaque%2B%2F%3D&resourceVersionMatch=Exact&timeoutSeconds=3"
		token := "next"
		if calls == 2 {
			want = "continue=next&limit=1&timeoutSeconds=3"
			token = ""
		}
		if req.URL.Path != "/api/v1/pods" || req.URL.RawQuery != want {
			t.Fatalf("unexpected page %d: %s", calls, req.URL)
		}
		page := `{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"73","continue":"` + token + `"},"items":[]}`
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(page))}, nil
	})
	client.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}}})
	result, err := client.ListObjects(t.Context(), resource, opts)
	if err != nil || calls != 2 || result.ResourceVersion != "73" {
		t.Fatalf("list result %+v, calls %d, err %v", result, calls, err)
	}
	for _, bad := range []ListOptions{
		{TimeoutSeconds: -1}, {TimeoutSeconds: 2147483648},
		{ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan},
		{ResourceVersion: "0", ResourceVersionMatch: metav1.ResourceVersionMatchExact},
		{ResourceVersion: "4", ResourceVersionMatch: "Unknown"},
		{ResourceVersion: "4", ResourceVersionMatch: metav1.ResourceVersionMatchExact, Continue: "next"},
	} {
		if _, err := client.ListPage(t.Context(), resource, bad); err == nil {
			t.Fatalf("accepted invalid options %+v", bad)
		}
	}
}

func TestClientWatchCollectionOptions(t *testing.T) {
	op := operation{verb: "watch", version: "v1", kind: "Pod"}
	if got := op.query(); got != "watch=true" {
		t.Fatalf("default query: %s", got)
	}
	op.allowWatchBookmarks = true
	op.timeoutSeconds = 2147483647
	if err := op.validateCollectionOptions(); err != nil {
		t.Fatal(err)
	}
	if got := op.query(); got != "allowWatchBookmarks=true&timeoutSeconds=2147483647&watch=true" {
		t.Fatalf("bookmark query: %s", got)
	}
	op.allowWatchBookmarks = false
	op.sendInitialEvents = true
	if err := op.validateCollectionOptions(); err != nil {
		t.Fatal(err)
	}
	if got := op.query(); got != "allowWatchBookmarks=true&resourceVersionMatch=NotOlderThan&sendInitialEvents=true&timeoutSeconds=2147483647&watch=true" {
		t.Fatalf("initial events query: %s", got)
	}
	op.resourceVersionMatch = metav1.ResourceVersionMatchExact
	if op.validateCollectionOptions() == nil {
		t.Fatal("initial watch accepted Exact")
	}
	op.sendInitialEvents = false
	op.resourceVersionMatch = metav1.ResourceVersionMatchNotOlderThan
	if op.validateCollectionOptions() == nil {
		t.Fatal("ordinary watch accepted NotOlderThan")
	}
}
