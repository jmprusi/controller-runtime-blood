package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

// The renewal goroutine passes this capability back only on cancellation.
// Its owner waits for all manager tasks and any cohosted server to join
// before making the first request. Failed release leaves expiry as fallback.
type leaseRelease struct {
	election LeaderElection
	api      *apiClient
	until    time.Time
}

func (r leaseRelease) onCancel(parent context.Context, result error) {
	cause := context.Cause(parent)
	// Only the manager's own graceful deadline is eligible. A caller
	// deadline, a failed shutdown hook, or an expired Lease stays disarmed.
	timedOut := r.election.ReleaseOnTimeout && result == errGracefulShutdownTimeout
	if r.api == nil || !r.election.ReleaseOnCancel || parent.Err() != context.Canceled ||
		!errors.Is(cause, context.Canceled) || (!errors.Is(result, cause) && !timedOut) {
		return
	}
	now := time.Now()
	if !now.Before(r.until) {
		return
	}
	deadline := now.Add(2 * time.Second)
	if r.until.Before(deadline) {
		deadline = r.until
	}
	ctx, stop := context.WithDeadline(context.Background(), deadline)
	defer stop()
	defer r.api.http.CloseIdleConnections()

	e := r.election
	if lock := e.customLock(r.api); lock != nil {
		e.releaseLock(ctx, lock)
		return
	}
	path := e.path() + "/" + e.ID
	for range 2 {
		if checkLeaseWindow(ctx, time.Now()) != nil {
			return
		}
		data, err := r.api.call(ctx, http.MethodGet, path, "", nil, nil)
		if err != nil {
			return
		}
		body := e.releasePatch(data, time.Now())
		if body == nil || checkLeaseWindow(ctx, time.Now()) != nil {
			return
		}
		_, err = r.api.call(ctx, http.MethodPatch, path, "application/merge-patch+json", body, nil)
		var status *APIError
		if !errors.As(err, &status) || status.HTTPCode != 409 || status.Code != 409 ||
			(status.Reason != "" && status.Reason != "Conflict") || ctx.Err() != nil {
			return
		}
		// A conflict alone permits one retry, gated by another fresh GET.
	}
}

func (e LeaderElection) releasePatch(data []byte, now time.Time) []byte {
	l, err := e.parse(data)
	if err != nil || l.Spec.Holder != e.Identity || e.Identity == "" {
		return nil
	}
	// Reject duplicate keys and check exact field names as well as the
	// case-insensitive struct decoding before trusting the holder and RV.
	doc, err := childJSON(data)
	meta, _ := doc["metadata"].(map[string]any)
	spec, _ := doc["spec"].(map[string]any)
	if err != nil || doc["kind"] != "Lease" || doc["apiVersion"] != leaseVersion ||
		meta["namespace"] != e.Namespace || meta["name"] != e.ID ||
		meta["resourceVersion"] != l.Metadata.Version || spec["holderIdentity"] != e.Identity {
		return nil
	}
	stamp := now.UTC().Format("2006-01-02T15:04:05.000000Z")
	patch, err := json.Marshal(lease{
		Metadata: leaseMeta{Version: l.Metadata.Version, Labels: e.Labels},
		Spec:     &leaseSpec{Holder: "", Duration: 1, Transitions: l.Spec.Transitions, Acquired: stamp, Renewed: stamp},
	})
	if err != nil {
		return nil
	}
	return patch
}
