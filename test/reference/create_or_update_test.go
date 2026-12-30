package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const updateOriginal = `{"apiVersion":"lab.example/v1","kind":"Widget","metadata":{"labels":{"source":"admission"},"name":"x","namespace":"dev","resourceVersion":"old","uid":"original"},"spec":{"a":1.00e+3,"items":[1,2],"opaque":123456789012345678901234567890,"retained":null},"status":{"ready":false}}`

func updateClient(t *testing.T, status int, observed, method, body, ack string) *OperatorClient {
	t.Helper()
	calls := 0
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 && req.Method == "GET" {
			return discoveryReply(status, observed), nil
		}
		if calls != 2 || req.Method != method {
			t.Fatalf("unexpected %s", req.Method)
		}
		got, err := io.ReadAll(req.Body)
		if err != nil || string(got) != body {
			t.Fatalf("%s body %s, expected %s, error %v", method, got, body, err)
		}
		return discoveryReply(200, ack), nil
	})
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "lab.example/v1", APIResources: []metav1.APIResource{{Name: "widgets", Kind: "Widget", Namespaced: true}}})
	t.Cleanup(func() {
		if calls != 1 && method == "" || calls != 2 && method != "" {
			t.Fatalf("expected GET followed by %q, got %d calls", method, calls)
		}
	})
	return api
}

func TestCreateOrUpdateWith(t *testing.T) {
	r := Resource{"lab.example/v1", "Widget", "dev"}
	const scaffold = `{"apiVersion":"lab.example/v1","kind":"Widget","metadata":{"name":"x","namespace":"dev"}}`
	const post = `{"apiVersion":"lab.example/v1","kind":"Widget","metadata":{"name":"x","namespace":"dev"},"spec":{"items":[1,2]}}`
	put := strings.Replace(updateOriginal, `"items":[1,2]`, `"items":[]`, 1)
	ack := strings.Replace(put, `"old"`, `"new"`, 1)
	for _, tc := range []struct {
		operation                     PatchOperation
		code                          int
		observed, method, body, reply string
	}{
		{PatchCreated, 404, "", "POST", post, updateOriginal},
		{PatchUpdated, 200, updateOriginal, "PUT", put, ack},
		{PatchUnchanged, 200, updateOriginal, "", "", updateOriginal},
	} {
		t.Run(string(tc.operation), func(t *testing.T) {
			api := updateClient(t, tc.code, tc.observed, tc.method, tc.body, tc.reply)
			calls := 0
			result, err := api.CreateOrUpdateWith(t.Context(), r, "x", func(input *Object) (json.RawMessage, error) {
				calls++
				if input.Name != "x" || input.Namespace != "dev" || input.APIVersion != r.Version || input.Kind != r.Kind {
					t.Fatalf("wrong input: %+v", input)
				}
				if input.UID == "" {
					if string(input.Raw) != scaffold || input.ResourceVersion != "" {
						t.Fatalf("invalid scaffold %+v", input)
					}
					return json.RawMessage(`{"spec":{"items":[1,2]}}`), nil
				}
				if input.ResourceVersion != "old" || strings.TrimSpace(string(input.Raw)) != updateOriginal {
					t.Fatalf("invalid observation %+v", input)
				}
				input.Raw[0] = '!'
				input.ResourceVersion = "bad"
				input.Labels["source"] = "bad"
				if tc.operation == PatchUnchanged {
					return json.RawMessage(`{"spec":{"a":1000}}`), nil
				}
				return json.RawMessage(`{"spec":{"a":1000,"items":[]}}`), nil
			})
			if err != nil || calls != 1 || result.Operation != tc.operation || result.Object == nil ||
				strings.TrimSpace(string(result.Object.Raw)) != tc.reply || result.Object.Labels["source"] != "admission" || result.Object.ResourceVersion == "bad" {
				t.Fatalf("result %+v, error %v, callbacks %d", result, err, calls)
			}
		})
	}
}

func TestCreateOrUpdateCallbackGuards(t *testing.T) {
	r := Resource{"lab.example/v1", "Widget", "dev"}
	if _, err := (&OperatorClient{}).CreateOrUpdateWith(t.Context(), r, "x", nil); err == nil {
		t.Fatal("nil callback")
	}
	want := errors.New("policy error")
	for _, code := range []int{404, 200} {
		observed := ""
		if code == 200 {
			observed = updateOriginal
		}
		api := updateClient(t, code, observed, "", "", "")
		if _, err := api.CreateOrUpdateWith(t.Context(), r, "x", func(*Object) (json.RawMessage, error) { return nil, want }); !errors.Is(err, want) {
			t.Fatalf("expected callback error, got %v", err)
		}
	}
	api := updateClient(t, 200, updateOriginal, "", "", "")
	if _, err := api.CreateOrUpdateWith(t.Context(), r, "x", func(*Object) (json.RawMessage, error) { return json.RawMessage(`{"metadata":{"uid":"other"}}`), nil }); err == nil {
		t.Fatal("accepted protected field")
	}
	deleting := strings.Replace(updateOriginal, `"uid"`, `"deletionTimestamp":"2025-01-01T12:00:00Z","uid"`, 1)
	api = updateClient(t, 200, deleting, "", "", "")
	if result, err := api.CreateOrUpdateWith(t.Context(), r, "x", func(*Object) (json.RawMessage, error) { return nil, want }); err != nil || result.Operation != PatchTerminating {
		t.Fatalf("terminating %+v %v", result, err)
	}
}
