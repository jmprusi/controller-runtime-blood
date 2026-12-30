package main

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func pagedClient(t *testing.T, replies ...string) *OperatorClient {
	t.Helper()
	c := subresourceClient(func(req *http.Request) (*http.Response, error) {
		t.Helper()
		if req.Method != "GET" || req.URL.Path != "/api/v1/pods" || len(replies) == 0 {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL)
		}
		q := req.URL.Query()
		if q.Get("limit") != "1" || q.Get("labelSelector") != "tier=web" || q.Get("fieldSelector") != "metadata.name=app" {
			t.Fatalf("changed selectors or page size: %v", q)
		}
		if q.Has("continue") {
			if q.Get("continue") != "https://not-a-url.test/path?&" || q.Has("resourceVersion") {
				t.Fatalf("bad continued request: %v", q)
			}
		} else if q.Get("resourceVersion") != "initial" {
			t.Fatalf("missing initial cursor: %v", q)
		}
		reply := replies[0]
		replies = replies[1:]
		status := 200
		if strings.Contains(reply, `"reason":"Expired"`) {
			status = 410
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(reply))}, nil
	})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
		{Name: "pods", Kind: "Pod", Namespaced: true},
	}})
	t.Cleanup(func() {
		if len(replies) != 0 {
			t.Errorf("expected %d more page requests", len(replies))
		}
	})
	return c
}

func TestOperatorObjectPages(t *testing.T) {
	resource := Resource{Version: "v1", Kind: "Pod"}
	opts := ListOptions{LabelSelector: "tier=web", FieldSelector: "metadata.name=app", Limit: 1, ResourceVersion: "initial", ListKind: "Roster"}
	first := `{"apiVersion":"v1","kind":"Roster","metadata":{"resourceVersion":"10","continue":"https://not-a-url.test/path?&"},"items":[{"metadata":{"namespace":"dev","name":"app","uid":"a","resourceVersion":"2"},"spec":{"large":123456789012345678901234567890}}]}`
	second := `{"apiVersion":"v1","kind":"Roster","metadata":{"resourceVersion":"10"},"items":[{"metadata":{"namespace":"prod","name":"app","uid":"b","resourceVersion":"3"}}]}`
	page := pagedClient(t, first)
	got, err := page.ListPage(t.Context(), resource, opts)
	if err != nil || len(got.Items) != 1 || got.ResourceVersion != "10" || got.Continue == "" || got.Items[0].Kind != "Pod" || got.Items[0].APIVersion != "v1" || got.Items[0].Namespace != "dev" {
		t.Fatalf("bad first page: %+v %v", got, err)
	}
	next := opts
	next.Continue = got.Continue
	if _, err := page.ListObjects(t.Context(), resource, next); err == nil {
		t.Fatal("accepted a partial starting point")
	}
	secondPage, err := pagedClient(t, second).ListPage(t.Context(), resource, next)
	if err != nil || len(secondPage.Items) != 1 || secondPage.Items[0].Namespace != "prod" || secondPage.Continue != "" {
		t.Fatalf("bad second page: %+v %v", secondPage, err)
	}
	all, err := pagedClient(t, first, second).ListObjects(t.Context(), resource, opts)
	if err != nil || len(all.Items) != 2 || all.Items[0].Namespace != "dev" || all.Items[1].Namespace != "prod" || all.Continue != "" {
		t.Fatalf("bad combined result: %+v %v", all, err)
	}
	var out bytes.Buffer
	if err := all.write(&out); err != nil || !bytes.Contains(out.Bytes(), []byte("123456789012345678901234567890")) {
		t.Fatalf("lost raw number: %s %v", out.String(), err)
	}
	for name, failure := range map[string]string{
		"cycle":             strings.Replace(first, "app", "other", 1),
		"missing-namespace": strings.Replace(second, `"namespace":"prod",`, "", 1),
		"null-kind":         strings.Replace(second, `"items":[{`, `"items":[{"kind":null,`, 1),
		"bad-count":         strings.Replace(second, `"resourceVersion":"10"`, `"resourceVersion":"10","remainingItemCount":-1`, 1),
		"expired":           `{"kind":"Status","reason":"Expired","status":"Failure","code":410}`,
	} {
		t.Run(name, func(t *testing.T) {
			result, err := pagedClient(t, first, failure).ListObjects(t.Context(), resource, opts)
			if err == nil || result.ResourceVersion != "" || len(result.Items) != 0 || name == "expired" && !apierrors.IsResourceExpired(err) {
				t.Fatalf("partial result or missing error: %+v %v", result, err)
			}
		})
	}
}
