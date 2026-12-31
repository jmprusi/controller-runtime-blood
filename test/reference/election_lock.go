package main

import (
	"context"
	"errors"
	"maps"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// ElectionRecord is a snapshot of one application lock. ResourceVersion
// identifies this revision. Times are UTC RFC3339 strings. Expiry is judged
// only by the local monotonic clock, never these remote timestamps.
type ElectionRecord struct {
	ResourceVersion      string `json:"-"`
	HolderIdentity       string `json:"holderIdentity"`
	LeaseDurationSeconds int32  `json:"leaseDurationSeconds"`
	LeaderTransitions    int32  `json:"leaderTransitions"`
	AcquireTime          string `json:"acquireTime"`
	RenewTime            string `json:"renewTime"`
}

// ElectionLock is an application-owned atomic store for one manager.
// Read returns nil, nil only for confirmed absence. Write must create
// exclusively when record.ResourceVersion is empty, otherwise compare and
// swap that revision. Return the committed record with a fresh version.
// Respect cancellation and deadlines. Report contention as a Conflict.
// Calls are serialized and the last call may run after manager tasks join.
type ElectionLock interface {
	Read(ctx context.Context, namespace, name string) (*ElectionRecord, error)
	Write(ctx context.Context, namespace, name string, record ElectionRecord, labels map[string]string) (ElectionRecord, error)
}

func (e LeaderElection) customLock(api *apiClient) ElectionLock {
	if e.ConfigMapLock {
		return configMapElectionLock{api}
	}
	return e.Lock
}

var errInvalidElectionRecord = errors.New("invalid election lock record")

func (e LeaderElection) readLock(ctx context.Context, lock ElectionLock) (*lease, error) {
	r, err := lock.Read(ctx, e.Namespace, e.ID)
	if err != nil || r == nil {
		return nil, err
	}
	if r.ResourceVersion == "" || r.LeaseDurationSeconds <= 0 || r.LeaderTransitions < 0 {
		return nil, errInvalidElectionRecord
	}
	for _, stamp := range []string{r.AcquireTime, r.RenewTime} {
		if _, err := time.Parse(time.RFC3339Nano, stamp); err != nil || !strings.HasSuffix(stamp, "Z") {
			return nil, errInvalidElectionRecord
		}
	}
	return &lease{
		Metadata: leaseMeta{Version: r.ResourceVersion},
		Spec:     &leaseSpec{Holder: r.HolderIdentity, Duration: r.LeaseDurationSeconds, Transitions: r.LeaderTransitions, Acquired: r.AcquireTime, Renewed: r.RenewTime},
	}, nil
}

func (e LeaderElection) writeLock(ctx context.Context, lock ElectionLock, request lease) error {
	s := request.Spec
	want := ElectionRecord{ResourceVersion: request.Metadata.Version, HolderIdentity: s.Holder, LeaseDurationSeconds: s.Duration,
		LeaderTransitions: s.Transitions, AcquireTime: s.Acquired, RenewTime: s.Renewed}
	got, err := lock.Write(ctx, e.Namespace, e.ID, want, maps.Clone(e.Labels))
	if err != nil {
		return err
	}
	if got.ResourceVersion == "" || got.ResourceVersion == want.ResourceVersion {
		return errInvalidElectionRecord
	}
	want.ResourceVersion = got.ResourceVersion
	if got != want {
		return errInvalidElectionRecord
	}
	return nil
}

func (e LeaderElection) releaseLock(ctx context.Context, lock ElectionLock) {
	for range 2 {
		if checkLeaseWindow(ctx, time.Now()) != nil {
			return
		}
		old, err := e.readLock(ctx, lock)
		if err != nil || old == nil || e.Identity == "" || old.Spec.Holder != e.Identity || checkLeaseWindow(ctx, time.Now()) != nil {
			return
		}
		stamp := time.Now().UTC().Format("2006-01-02T15:04:05.000000Z")
		request := lease{Metadata: old.Metadata, Spec: &leaseSpec{Duration: 1, Transitions: old.Spec.Transitions, Acquired: stamp, Renewed: stamp}}
		err = e.writeLock(ctx, lock, request)
		var status *APIError
		if !apierrors.IsConflict(err) || ctx.Err() != nil || (errors.As(err, &status) && (status.HTTPCode != 409 || status.Code != 409 ||
			(status.Reason != "" && status.Reason != "Conflict"))) {
			return
		}
	}
}
