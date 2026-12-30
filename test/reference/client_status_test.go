package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const detailedStatus = `{"apiVersion":"v1","kind":"Status","status":"Failure","code":409,"reason":"Conflict","message":"apply conflict","details":{"name":"app","group":"apps","kind":"Deployment","uid":"original","retryAfterSeconds":7,"causes":[{"reason":"FieldManagerConflict","message":"owner","field":"spec.image"},{"reason":"FieldManagerConflict","message":"other","field":"spec.count"}]}}`

func TestClientDetailedStatus(t *testing.T) {
	for _, tc := range []struct {
		name        string
		httpCode    int
		retryHeader string
		wantDelay   time.Duration
	}{
		{"discovery", 403, "2", 7 * time.Second}, {"apply", 409, "9", 9 * time.Second}, {"embedded", 200, "", 7 * time.Second}, {"watch", 200, "11", 11 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := detailedStatus
			if tc.name == "watch" {
				body = `{"type":"ERROR","object":` + body + "}"
			}
			c := subresourceClient(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: tc.httpCode, Header: http.Header{"Retry-After": {tc.retryHeader}}, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			if tc.name != "discovery" {
				c.api.discovered.put(&metav1.APIResourceList{GroupVersion: "apps/v1", APIResources: []metav1.APIResource{{Name: "deployments", Kind: "Deployment", Namespaced: true}}})
			}
			var floor time.Duration
			ctx := context.WithValue(t.Context(), retryDelayKey{}, &floor)
			var err error
			if tc.name == "watch" {
				err = c.api.execute(ctx, operation{verb: "watch", kind: "Deployment", version: "apps/v1", namespace: "dev"}, nil, io.Discard)
			} else {
				_, err = c.ApplyObject(ctx, Resource{"apps/v1", "Deployment", "dev"}, "app", map[string]any{}, ApplyOptions{FieldManager: "test"})
			}
			var failure *APIError
			if !errors.As(err, &failure) || failure.Code != 409 || failure.HTTPCode != tc.httpCode || failure.RetryAfter != tc.wantDelay || floor != 0 {
				t.Fatalf("status %v, floor %s", err, floor)
			}
			wrapped := fmt.Errorf("side effect: %w", err)
			if !apierrors.HasStatusCause(wrapped, "FieldManagerConflict") || !apierrors.IsConflict(wrapped) {
				t.Fatalf("missing conflict: %v", wrapped)
			}
			if cause, ok := apierrors.StatusCause(wrapped, "FieldManagerConflict"); !ok || cause.Field != "spec.image" || cause.Message != "owner" {
				t.Fatal(cause)
			}
			if seconds, ok := apierrors.SuggestsClientDelay(wrapped); !ok || seconds != 7 {
				t.Fatalf("status retry hint %d %v", seconds, ok)
			}
			status := failure.Status()
			d := status.Details
			if d == nil || d.UID != "original" || d.Kind != "Deployment" || d.Group != "apps" || d.Name != "app" || len(d.Causes) != 2 || d.Causes[1].Field != "spec.count" {
				t.Fatalf("invalid details %#v", d)
			}
			d.Causes[0].Field = "modified"
			if failure.Details.Causes[0].Field != "spec.image" {
				t.Fatal("status shared mutable causes")
			}
			var projected *APIError
			if !errors.As(metadataError(err), &projected) || projected.HTTPCode != tc.httpCode || projected.RetryAfter != tc.wantDelay ||
				projected.Details == nil || projected.Details.RetryAfterSeconds != 7 || projected.Details.Name != "" || len(projected.Details.Causes) != 0 {
				t.Fatal("metadata redaction retained private fields or lost retry information")
			}
		})
	}
}

func TestResponseHintsLeaveExternalErrorsUntouched(t *testing.T) {
	for _, path := range []string{"read", "watch-read", "watch-emit", "discovery"} {
		t.Run(path, func(t *testing.T) {
			// A failing monitor can cancel a concurrent HTTP response with its
			// own API error. The original owner may still be reading it.
			failure := &APIError{HTTPCode: 404, Code: 404, Reason: metav1.StatusReasonNotFound, RetryAfter: time.Second}
			before := *failure
			var cause error = failure
			if path == "discovery" {
				cause = &discoveryError{failure}
			}
			ctx, cancel := context.WithCancelCause(t.Context())
			cancel(cause)
			api := subresourceClient(func(*http.Request) (*http.Response, error) {
				var body io.ReadCloser
				if path == "watch-emit" || path == "discovery" {
					body = io.NopCloser(strings.NewReader(`{"type":"ADDED","object":{}}`))
				} else {
					reader, writer := io.Pipe()
					_ = writer.CloseWithError(context.Cause(ctx))
					body = reader
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Retry-After": {"60"}}, Body: body}, nil
			}).api
			var stream func(io.Reader) error
			if path != "read" {
				stream = func(in io.Reader) error {
					return watchJSON(in, func(string, json.RawMessage, json.RawMessage) error { return cause })
				}
			}
			_, err := api.call(t.Context(), http.MethodGet, "/other", "", nil, stream)
			if err != cause || *failure != before {
				t.Fatalf("changed external failure: got %p, want %p; status %#v, want %#v", err, cause, *failure, before)
			}
		})
	}
}

func TestClientAttemptRetryHintIsLocalToReturnedError(t *testing.T) {
	for _, first := range []struct {
		code int
		body string
	}{
		{404, `{"kind":"Status","reason":"NotFound","code":404,"details":{"retryAfterSeconds":30}}`},
		{200, `{"kind":"Greeting"}`},
		{200, detailedStatus},
	} {
		var floor time.Duration
		ctx := context.WithValue(t.Context(), retryDelayKey{}, &floor)
		calls := 0
		api := subresourceClient(func(req *http.Request) (*http.Response, error) {
			calls++
			code, body, hint := first.code, first.body, "60"
			if calls == 2 {
				code, body, hint = 200, detailedStatus, "1"
			}
			return &http.Response{StatusCode: code, Header: http.Header{"Retry-After": {hint}}, Body: io.NopCloser(strings.NewReader(body))}, nil
		}).api
		_, _ = api.call(ctx, http.MethodGet, "/handled", "", nil, nil)
		_, err := api.call(ctx, http.MethodPost, "/second", "", nil, nil)
		if err == nil || floor != 0 {
			t.Fatalf("first %d: error %v, leaked %s", first.code, err, floor)
		}
		key := client.ObjectKey{Namespace: "dev", Name: "app"}
		q := workQueue{options: RunOptions{RetryBase: time.Millisecond, RetryMax: time.Second, MaxAttempts: 3}}
		q.add(key)
		state := q.popReady()
		state.running = true
		now := time.Now()
		if err := q.complete(completion{key: key, err: fmt.Errorf("post: %w", err), retryAfter: floor}, now); err != nil {
			t.Fatal(err)
		}
		if got := state.due.Sub(now); got != 7*time.Second {
			t.Fatalf("first %d: delay %s", first.code, got)
		}
	}
}
