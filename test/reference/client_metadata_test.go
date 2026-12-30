package main

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestOperatorMetadata(t *testing.T) {
	resource := Resource{Version: "v1", Kind: "Secret", Namespace: "dev"}
	const full = `{"apiVersion":"v1","kind":"Secret","metadata":{"name":"keys","namespace":"dev","uid":"one","resourceVersion":"23","generation":9007199254740993,"extra":42},"data":{"private":"sensitive"}}`
	status, reply := 200, full
	c := subresourceClient(func(req *http.Request) (*http.Response, error) {
		want := metadataAccept
		switch req.URL.Path {
		case "/api/v1":
			want = "application/json"
		case "/api/v1/namespaces/dev/secrets":
			want = metadataListAccept
		case "/api/v1/namespaces/dev/secrets/keys":
		default:
			t.Fatalf("unexpected URL %s", req.URL)
		}
		if req.Method != "GET" || req.Header.Get("Accept") != want {
			t.Fatalf("bad metadata request %s %v", req.Method, req.Header)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(reply))}, nil
	})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "secrets", Kind: "Secret", Namespaced: true}}})
	check := func(item *Object) {
		t.Helper()
		if item.Kind != "Secret" || item.APIVersion != "v1" || item.UID != "one" || item.ResourceVersion != "23" || item.Generation != 9007199254740993 ||
			!bytes.Contains(item.Raw, []byte(`"kind":"PartialObjectMetadata"`)) || !bytes.Contains(item.Raw, []byte(`"extra":42`)) || bytes.Contains(item.Raw, []byte("sensitive")) {
			t.Fatalf("bad metadata projection %s", item.Raw)
		}
	}
	item, err := c.GetMetadata(t.Context(), resource, "keys")
	if err != nil || item == nil {
		t.Fatalf("read failed %v", err)
	}
	check(item)
	reply = `{"apiVersion":"meta.k8s.io/v1","kind":"PartialObjectMetadataList","metadata":{"resourceVersion":"24"},"items":[` + full + `]}`
	for _, call := range []func() (ObjectList, error){
		func() (ObjectList, error) { return c.ListPage(t.Context(), resource, ListOptions{MetadataOnly: true}) },
		func() (ObjectList, error) {
			return c.ListObjects(t.Context(), resource, ListOptions{MetadataOnly: true})
		},
	} {
		result, err := call()
		if err != nil || result.Kind != metadataListKind || result.ResourceVersion != "24" || len(result.Items) != 1 {
			t.Fatalf("bad metadata list %+v %v", result, err)
		}
		check(result.Items[0])
	}
	status, reply = 404, `{"kind":"Status","reason":"NotFound","message":"sensitive"}`
	if item, err := c.GetMetadata(t.Context(), resource, "keys"); item != nil || err != nil {
		t.Fatalf("not found: %v %v", item, err)
	}
	c.InvalidateDiscovery("v1")
	if item, err := c.GetMetadata(t.Context(), resource, "keys"); item != nil || err == nil || strings.Contains(err.Error(), "sensitive") {
		t.Fatalf("discovery error: %v %v", item, err)
	}
}

func TestMetadataObjectValidation(t *testing.T) {
	scope := Resource{Version: "v1", Kind: "Secret", Namespace: "*"}
	const bookmark = `{"metadata":{"resourceVersion":"9"}}`
	if obj, err := metadataObject(scope, []byte(bookmark), false, true); err != nil || obj.ResourceVersion != "9" || obj.Kind != "Secret" {
		t.Fatalf("bookmark: %+v %v", obj, err)
	}
	for _, raw := range []string{
		bookmark,
		`{"metadata":{"resourceVersion":"2","name":"keys","uid":"u"}}`,
		`{"apiVersion":"v1","kind":"PartialObjectMetadata","metadata":{"resourceVersion":"2","name":"keys","uid":"u","namespace":"dev"}}`,
		`{"apiVersion":null,"metadata":{"resourceVersion":"2","name":"keys","uid":"u","namespace":"dev"}}`,
	} {
		if _, err := metadataObject(scope, []byte(raw), true, false); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
