package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func podLogFixture(t *testing.T, status int, media, body string) *OperatorClient {
	t.Helper()
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		if req.Method != "GET" || req.URL.RequestURI() != "/api/v1/namespaces/dev/pods/x/log?tailLines=0" || req.Header.Get("Accept") != "application/json" {
			t.Fatalf("unexpected request %s %s %#v", req.Method, req.URL, req.Header)
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {media}, "Retry-After": {"2"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
		{Name: "pods", Kind: "Pod", Namespaced: true}, {Name: "pods/log", Kind: "Pod", Namespaced: true, Verbs: metav1.Verbs{"get"}},
	}})
	return api
}

func TestPodLogCollector(t *testing.T) {
	zero := int64(0)
	opts := PodLogOptions{TailLines: &zero}
	const raw = "tail\x00\xff"
	api := podLogFixture(t, 200, "text/plain; charset=utf-8", raw)
	body, err := api.PodLogs(t.Context(), "dev", "x", opts, int64(len(raw)))
	if err != nil || !bytes.Equal(body, []byte(raw)) {
		t.Fatalf("log bytes %q, err %v", body, err)
	}
	if got, err := api.PodLogs(t.Context(), "dev", "x", opts, 2); err == nil || got != nil {
		t.Fatalf("partial result %q, err %v", got, err)
	}
	for _, limit := range []int64{0, -1, 128<<20 + 1} {
		if _, err := (&OperatorClient{}).PodLogs(t.Context(), "dev", "x", opts, limit); err == nil {
			t.Fatalf("accepted %d", limit)
		}
	}
	opts.Follow = true
	if _, err := (&OperatorClient{}).PodLogs(t.Context(), "dev", "x", opts, 32); err == nil {
		t.Fatal("unbounded collector")
	}
}

func TestPodLogStatus(t *testing.T) {
	zero := int64(0)
	opts := PodLogOptions{TailLines: &zero}
	for _, status := range []int{200, 429} {
		api := podLogFixture(t, status, "application/json", `{"kind":"Status","status":"Failure","code":429,"reason":"TooManyRequests","details":{"retryAfterSeconds":1}}`)
		var errStatus *APIError
		got, err := api.PodLogs(t.Context(), "dev", "x", opts, 1024)
		if got != nil || !errors.As(err, &errStatus) || errStatus.HTTPCode != status || errStatus.Code != 429 || errStatus.RetryAfter != 2*time.Second || errStatus.Details == nil {
			t.Fatalf("lost API error %+v %v", errStatus, err)
		}
	}
	api := podLogFixture(t, 502, "text/plain", `{"message":"sensitive log line"}`)
	if _, err := api.PodLogs(t.Context(), "dev", "x", opts, 1024); err == nil || strings.Contains(err.Error(), "sensitive") {
		t.Fatalf("unsafe error %v", err)
	}
}

func TestPodLogHeaderTimeoutOnlyDisabledForFollow(t *testing.T) {
	transport := &http.Transport{ResponseHeaderTimeout: 10 * time.Second, TLSHandshakeTimeout: 7 * time.Second}
	client := &http.Client{Transport: authenticated{Transport: transport, tokenFile: "rotating"}}
	follow := podLogHTTPClient(client, true)
	auth := follow.Transport.(authenticated)
	if auth.ResponseHeaderTimeout != 0 || auth.TLSHandshakeTimeout != transport.TLSHandshakeTimeout || auth.tokenFile != "rotating" || !auth.DisableKeepAlives {
		t.Fatal("follow lost credential rotation, timeout isolation or TLS settings")
	}
	if podLogHTTPClient(client, false) != client || transport.ResponseHeaderTimeout != 10*time.Second || transport.DisableKeepAlives {
		t.Fatal("follow mutated ordinary request behavior")
	}
}
