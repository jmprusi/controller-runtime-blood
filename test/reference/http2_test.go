package main

import (
	"crypto/tls"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestVerifiedHTTP2(t *testing.T) {
	for _, tc := range []struct {
		name              string
		offered, required bool
		want              int
	}{
		{"default", true, false, 1}, {"h2", true, true, 2}, {"no-alpn", false, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.ProtoMajor != tc.want || r.Header.Get("Authorization") != "Bearer test" {
					t.Errorf("wrong protocol or credential routing: %s", r.Proto)
				}
				fmt.Fprint(w, `{"ok":true}`)
			}))
			if tc.offered {
				s.EnableHTTP2 = true
			} else {
				s.TLS = &tls.Config{NextProtos: []string{}}
			}
			s.StartTLS()
			defer s.Close()
			config := connectionConfig{endpoint: s.URL, http2: tc.required, token: "test", caData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})}
			c, err := newConfiguredClient(config)
			if err != nil {
				t.Fatal(err)
			}
			defer c.http.CloseIdleConnections()
			for _, follow := range []bool{false, true} {
				r, err := podLogHTTPClient(c.http, follow).Get(s.URL + "/api/v1")
				if tc.want == 0 {
					if err == nil || calls.Load() != 0 {
						t.Fatal("sent a request without h2 ALPN")
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				_, _ = io.Copy(io.Discard, r.Body)
				r.Body.Close()
				if r.ProtoMajor != tc.want {
					t.Fatalf("unexpected protocol: %s", r.Proto)
				}
			}
		})
	}
}

func TestHTTP2RequiresTLSAndSeparateSource(t *testing.T) {
	if _, err := newConfiguredClient(connectionConfig{endpoint: "4242", http2: true}); err == nil {
		t.Fatal("plaintext HTTP/2 accepted")
	}
	m := Manager{}
	b := &Binding{api: &apiClient{base: "https://api.example"}, resource: Resource{"v1", "ConfigMap", "dev"}}
	original := m.keyFor(b, 0)
	b.api.http2 = true
	if m.keyFor(b, 0) == original {
		t.Fatal("HTTP protocol not included in feed identity")
	}
}

func TestHTTP2SingleUseMutations(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			body := "{}"
			if method == http.MethodDelete {
				body = ""
			}
			client := apiClient{http2: true, base: "https://api.example"}
			client.http = &http.Client{Transport: mutationTransport(func(req *http.Request) (*http.Response, error) {
				if req.GetBody != nil || req.Body == nil || req.Body == http.NoBody {
					t.Fatal("mutation can be replayed")
				}
				defer req.Body.Close()
				content, err := io.ReadAll(req.Body)
				if err != nil || string(content) != body || req.ContentLength != int64(len(body)) {
					t.Fatalf("changed body or length: %q, %d, %v", content, req.ContentLength, err)
				}
				return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
			})}
			if _, err := client.call(t.Context(), method, "/resource", "", []byte(body), nil); err != nil {
				t.Fatal(err)
			}
		})
	}
}
