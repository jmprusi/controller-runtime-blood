package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

const releaseRecord = `{"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{"name":"lease","namespace":"dev","resourceVersion":"23"},"spec":{"holderIdentity":"self","leaseDurationSeconds":10,"leaseTransitions":5}}`

func TestReleaseChecksExactOwnerAndVersion(t *testing.T) {
	e := LeaderElection{Namespace: "dev", ID: "lease", Identity: "self"}
	now := time.Unix(1, 123456789)
	want := `{"metadata":{"resourceVersion":"23"},"spec":{"holderIdentity":"","leaseDurationSeconds":1,"leaseTransitions":5,"acquireTime":"1970-01-01T00:00:01.123456Z","renewTime":"1970-01-01T00:00:01.123456Z"}}`
	if got := string(e.releasePatch([]byte(releaseRecord), now)); got != want {
		t.Fatalf("release body %s", got)
	}
	for _, change := range [][2]string{
		{"self", "other"},
		{"holderIdentity", "HolderIdentity"},
		{`"holderIdentity":`, `"holderIdentity":"another","holderIdentity":`},
		{`"self"`, `"self","strategy":"OldestEmulationVersion"`},
		{"dev", "prod"},
		{"23", ""},
	} {
		if body := e.releasePatch([]byte(strings.Replace(releaseRecord, change[0], change[1], 1)), now); body != nil {
			t.Errorf("unsafe release after %q: %s", change, body)
		}
	}
}

func TestReleaseOnlyAfterGracefulStop(t *testing.T) {
	active, cancel := context.WithCancel(t.Context())
	ctx, stop := context.WithCancel(t.Context())
	defer cancel()
	stop()
	failed, fail := context.WithCancelCause(t.Context())
	fail(errors.New("failed"))
	calls := 0
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Context().Err() != nil {
			t.Fatal("canceled context inherited")
		}
		if deadline, ok := req.Context().Deadline(); !ok || time.Until(deadline) > 2*time.Second {
			t.Fatal("unbounded release")
		}
		code, body := 200, releaseRecord
		if calls == 2 {
			code, body = 409, `{"kind":"Status","code":409,"reason":"Conflict"}`
		}
		if calls == 3 {
			body = strings.Replace(releaseRecord, "self", "successor", 1)
		}
		if (calls == 2) != (req.Method == "PATCH") || calls > 3 {
			t.Fatalf("unexpected %s after %d requests", req.Method, calls)
		}
		return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
	}).api
	r := leaseRelease{api: api, election: LeaderElection{Namespace: "dev", ID: "lease", Identity: "self"}}
	r.until = time.Now().Add(time.Minute)
	r.onCancel(ctx, context.Canceled)
	r.election.ReleaseOnCancel = true
	r.onCancel(active, context.Canceled)
	r.onCancel(failed, context.Cause(failed))
	r.onCancel(ctx, errRenewDeadline)
	r.until = time.Now()
	r.onCancel(ctx, context.Canceled)
	if calls != 0 {
		t.Fatal("release without graceful stop of valid leader")
	}
	r.until = time.Now().Add(time.Minute)
	r.onCancel(ctx, context.Canceled)
	if calls != 3 {
		t.Fatalf("got %d requests", calls)
	}
}
