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

// Deliberately separate passage of the deadline from scheduling the timer
// that closes Done. A delayed cancellation cannot extend a Lease window.
type pendingLeaseAlarm struct {
	context.Context
	until time.Time
}

func (c pendingLeaseAlarm) Deadline() (time.Time, bool) { return c.until, true }

func TestRenewalAdmissionDeadline(t *testing.T) {
	for _, stage := range []string{"before-read", "after-read"} {
		t.Run(stage, func(t *testing.T) {
			e := LeaderElection{Namespace: "dev", ID: "lease", Identity: "self", LeaseDuration: 10, RenewDeadline: 3}
			until := time.Now()
			want := 0
			if stage == "after-read" {
				until = until.Add(100 * time.Millisecond)
				want = 1
			}
			ctx := pendingLeaseAlarm{Context: t.Context(), until: until}
			calls := 0
			api := subresourceClient(func(req *http.Request) (*http.Response, error) {
				calls++
				if calls > want || req.Method != "GET" {
					t.Fatalf("admitted %s after the renewal deadline", req.Method)
				}
				time.Sleep(time.Until(until))
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(releaseRecord))}, nil
			})
			_, err := e.obtain(ctx, api.api, true)
			if !errors.Is(err, errRenewDeadline) || calls != want {
				t.Fatalf("calls=%d, expected %d and expired deadline, err=%v", calls, want, err)
			}
		})
	}
}
