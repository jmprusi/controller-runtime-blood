package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestListRestartRetiresAllPartialState(t *testing.T) {
	// Both snapshots may validly reuse the same opaque continuation. A
	// failed page must not leave the stale key in either queue or cache.
	const token = "opaque+/="
	calls := 0
	transport := mutationTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		q := req.URL.Query()
		if q.Get("limit") != "1" || q.Get("labelSelector") != "enabled=true" ||
			(calls%2 == 0 && q.Get("continue") != token) || (calls%2 == 1 && q.Has("continue")) {
			t.Fatalf("unexpected page URL: %s", req.URL)
		}
		status := 200
		name, rv, next := "stale", "1", token
		switch calls {
		case 1:
		case 2:
			status = 410
		case 3:
			name, rv = "kept", "4"
		case 4:
			name, rv, next = "fresh", "4", ""
		default:
			t.Fatalf("too many attempts: %d", calls)
		}
		body := fmt.Sprintf(`{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":%q,"continue":%q},"items":[{"metadata":{"namespace":"dev","name":%q,"uid":%q,"resourceVersion":%q}}]}`, rv, next, name, name, rv)
		if status != 200 {
			body = `{"kind":"Status","code":410,"reason":"Expired","metadata":{"continue":"must-ignore"}}`
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	b := &Binding{selector: "enabled=true", resource: Resource{"v1", "Pod", "dev"}, path: "/api/v1/namespaces/dev/pods",
		api: &apiClient{base: "http://fixture", listPageSize: 1, http: &http.Client{Transport: transport}}}
	items, version, err := b.snapshot(t.Context(), 0)
	if err != nil || version != "4" || len(items) != 2 || items[0].Name != "kept" || items[1].Name != "fresh" || calls != 4 {
		t.Fatalf("incomplete replacement snapshot: %v %q %#v", err, version, items)
	}
}

func TestControllerPageSizeLimits(t *testing.T) {
	for _, tc := range []struct {
		n     int
		valid bool
	}{{-1, false}, {0, true}, {1, true}, {2147483647, true}} {
		_, err := (RunOptions{ListPageSize: tc.n}).normalized()
		if (err == nil) != tc.valid {
			t.Fatalf("page size %d: %v", tc.n, err)
		}
	}
}
