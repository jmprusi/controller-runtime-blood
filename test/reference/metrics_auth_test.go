package main

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func TestMetricsBearer(t *testing.T) {
	for _, values := range [][]string{
		nil, {""}, {"Bearer"}, {"Bearer   "}, {"Basic abc"},
		{"Bearer a, Bearer b"}, {"Bearer a", "Bearer a"}, {"Bearer a b"},
		{"Bearer =a"}, {"Bearer x==y"}, {"Bearer ==="}, {"Bearer " + strings.Repeat("x", 8193)},
	} {
		if scrapeToken(values) != "" {
			t.Fatal("accepted ambiguous or invalid authorization")
		}
	}
	if scrapeToken([]string{"bEaReR  ab_Z.0+-~/=="}) != "ab_Z.0+-~/==" {
		t.Fatal("valid token rejected")
	}
}

func TestMetricsSubject(t *testing.T) {
	subject := map[string]any{
		"username": "example", "uid": "opaque", "groups": []any{"first", "second"},
		"extra":              map[string]any{"credential-id": []any{"a", "b"}},
		"resourceAttributes": map[string]any{"verb": "delete"},
	}
	spec, code := metricsSubject(map[string]any{"authenticated": true, "user": subject}, "/metrics")
	expected := map[string]any{
		"user": "example", "uid": "opaque", "groups": subject["groups"], "extra": subject["extra"],
		"nonResourceAttributes": map[string]string{"path": "/metrics", "verb": "get"},
	}
	if code != 200 || !reflect.DeepEqual(spec, expected) {
		t.Fatal("unexpected delegated request")
	}
	for _, data := range []map[string]any{
		nil, {"authenticated": nil}, {"authenticated": true}, {"authenticated": true, "user": map[string]any{}},
		{"authenticated": true, "user": map[string]any{"username": "example", "extra": map[string]any{"k": "v"}}},
		{"authenticated": true, "user": map[string]any{"username": "example", "groups": []any{nil}}},
		{"authenticated": true, "user": subject, "error": "private"},
	} {
		if _, status := metricsSubject(data, "/metrics"); status != 500 {
			t.Fatal("accepted malformed/failed token review")
		}
	}
	if _, code := metricsSubject(map[string]any{}, "/metrics"); code != 401 {
		t.Fatal("Kubernetes omits authenticated=false")
	}
}

func TestMetricsDelegateFailsClosed(t *testing.T) {
	for _, denial := range []string{
		`{}`,
		`{"allowed":true,"denied":true}`,
		`{"allowed":true,"evaluationError":"sensitive"}`,
		`{"allowed":true,"reason":1}`,
		`{"allowed":true,"denied":null}`,
		`{"allowed":true,"\u0061llowed":true}`,
	} {
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" {
				t.Error("scraper header leaked to API")
			}
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/apis/authentication.k8s.io/v1/tokenreviews":
				w.Write([]byte(`{"apiVersion":"authentication.k8s.io/v1","kind":"TokenReview","status":{"authenticated":true,"user":{"username":"sensitive"}}}`))
			case "/apis/authorization.k8s.io/v1/subjectaccessreviews":
				w.Write([]byte(`{"apiVersion":"authorization.k8s.io/v1","kind":"SubjectAccessReview","status":` + denial + `}`))
			default:
				t.Error("unexpected discovery or review endpoint")
			}
		}))
		reviews := &metricsReviewer{api: &apiClient{base: api.URL, http: api.Client()}, slots: make(chan struct{}, 1)}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set("Authorization", "Bearer sensitive")
		diagnostics{metrics: true, state: &lifecycle{reviews: reviews}}.ServeHTTP(rec, req)
		api.Close()
		if rec.Code != 500 || strings.Contains(rec.Body.String(), "sensitive") {
			t.Fatal("malformed decision failed open or disclosed a credential")
		}
	}
}
