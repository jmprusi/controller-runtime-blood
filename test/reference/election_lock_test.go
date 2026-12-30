package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

type memoryElectionLock struct {
	current  *ElectionRecord
	ack      func(*ElectionRecord)
	writes   int
	failRead error
	conflict bool
}

func (l *memoryElectionLock) Read(ctx context.Context, ns, name string) (*ElectionRecord, error) {
	if ns != "ops" || name != "leader" {
		return nil, errors.New("bad identity")
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return l.current, l.failRead
}

func (l *memoryElectionLock) Write(ctx context.Context, ns, name string, r ElectionRecord, labels map[string]string) (ElectionRecord, error) {
	if ctx.Err() != nil || ns != "ops" || name != "leader" || labels["app"] != "mirror" {
		return r, errors.New("incorrect arguments")
	}
	delete(labels, "app")
	l.writes++
	if l.conflict || l.current == nil && r.ResourceVersion != "" || l.current != nil && r.ResourceVersion != l.current.ResourceVersion {
		return r, apierrors.NewConflict(schema.GroupResource{Resource: "locks"}, name, nil)
	}
	r.ResourceVersion = fmt.Sprintf("v%d", l.writes)
	if l.ack != nil {
		l.ack(&r)
	}
	l.current = &r
	return r, nil
}

func customElection(lock ElectionLock) LeaderElection {
	return LeaderElection{Namespace: "ops", ID: "leader", Identity: "self", LeaseDuration: 10, RenewDeadline: 5, RetryPeriod: 1, Labels: map[string]string{"app": "mirror"}, Lock: lock}
}

func TestCustomElectionLockLifecycle(t *testing.T) {
	lock := &memoryElectionLock{}
	e := customElection(lock)
	if err := e.validate(true); err != nil {
		t.Fatal(err)
	}
	if _, err := e.obtain(t.Context(), nil, false); err != nil {
		t.Fatal(err)
	}
	created := *lock.current
	if created.HolderIdentity != e.Identity || created.LeaseDurationSeconds != 10 || created.LeaderTransitions != 0 || e.Labels["app"] != "mirror" {
		t.Fatalf("invalid create %#v", created)
	}
	old, err := e.read(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = e.write(t.Context(), nil, old, true); err != nil {
		t.Fatal(err)
	}
	if lock.current.AcquireTime != created.AcquireTime || lock.current.ResourceVersion == created.ResourceVersion || lock.current.LeaderTransitions != 0 {
		t.Fatal("renewal changed acquire time or reused revision")
	}
	if err = e.write(t.Context(), nil, old, true); !apierrors.IsConflict(err) {
		t.Fatalf("stale CAS: %v", err)
	}
	e.releaseLock(t.Context(), lock)
	if lock.current.HolderIdentity != "" || lock.current.LeaseDurationSeconds != 1 {
		t.Fatal("failed to release")
	}
	if _, err = e.obtain(t.Context(), nil, false); err != nil || lock.current.LeaderTransitions != 1 {
		t.Fatalf("takeover %v %#v", err, lock.current)
	}
	lock.current.HolderIdentity = "successor"
	before := lock.writes
	e.releaseLock(t.Context(), lock)
	if lock.writes != before {
		t.Fatal("released another holder")
	}
	lock.current.HolderIdentity = e.Identity
	lock.conflict = true
	e.releaseLock(t.Context(), lock)
	if lock.writes != before+2 {
		t.Fatal("release retries must be bounded")
	}
}

func TestCustomElectionLockRejectsInvalidRecords(t *testing.T) {
	stamp := time.Now().UTC().Format(time.RFC3339)
	for _, bad := range []func(*ElectionRecord){
		func(r *ElectionRecord) { r.ResourceVersion = "" },
		func(r *ElectionRecord) { r.LeaseDurationSeconds = 0 },
		func(r *ElectionRecord) { r.AcquireTime = "" },
		func(r *ElectionRecord) { r.RenewTime = "unknown" },
		func(r *ElectionRecord) { r.LeaderTransitions = -1 },
	} {
		r := ElectionRecord{ResourceVersion: "old", LeaseDurationSeconds: 1, AcquireTime: stamp, RenewTime: stamp}
		bad(&r)
		lock := &memoryElectionLock{current: &r}
		if _, err := customElection(lock).read(t.Context(), nil); err == nil || lock.writes != 0 {
			t.Fatal("invalid prior accepted")
		}
		lock.current = nil
		lock.ack = bad
		if _, err := customElection(lock).obtain(t.Context(), nil, false); err == nil || lock.writes != 1 {
			t.Fatal("invalid ACK accepted")
		}
	}
	lock := &memoryElectionLock{failRead: errors.New("secret marker")}
	e := customElection(lock)
	if _, err := e.obtain(t.Context(), nil, false); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("unsafe diagnostic")
	}
	lock.failRead = nil
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := e.obtain(ctx, nil, false); !errors.Is(err, context.Canceled) {
		t.Fatal("lost cancellation")
	}
	e.ConfigMapLock = true
	if e.validate(true) == nil {
		t.Fatal("accepted multiple locks")
	}
	e.ConfigMapLock = false
	e.Config = &ElectionClientConfig{}
	if e.validate(true) == nil {
		t.Fatal("custom lock should not inherit credentials")
	}
}

func TestConfigMapElectionClientGoRecord(t *testing.T) {
	if resourcelock.LeaderElectionRecordAnnotationKey != electionAnnotation {
		t.Fatal("annotation key mismatch")
	}
	raw := `{"holderIdentity":"peer","leaseDurationSeconds":10,"leaderTransitions":2,"acquireTime":"2026-01-02T03:04:02Z","renewTime":"2026-01-02T03:04:05Z"}`
	var upstream resourcelock.LeaderElectionRecord
	if err := json.Unmarshal([]byte(raw), &upstream); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(upstream)
	if err != nil {
		t.Fatal(err)
	}
	doc := func(annotation string) []byte {
		value, _ := json.Marshal(annotation)
		return fmt.Appendf(nil, `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"leader","namespace":"ops","resourceVersion":"x","annotations":{"%s":%s}}}`, electionAnnotation, value)
	}
	got, err := configMapRecord(doc(string(encoded)), "ops", "leader")
	if err != nil || got.ResourceVersion != "x" || got.HolderIdentity != upstream.HolderIdentity || int(got.LeaderTransitions) != upstream.LeaderTransitions {
		t.Fatalf("client-go record: %#v %v", got, err)
	}
	for _, invalid := range []string{"", "{}", strings.Replace(raw, `"peer"`, `null`, 1), strings.Replace(raw, `"peer"`, `"peer","holderIdentity":""`, 1),
		strings.Replace(raw, `"peer"`, `"peer","preferredHolder":"x"`, 1)} {
		if _, err = configMapRecord(doc(invalid), "ops", "leader"); err == nil {
			t.Fatal("accepted ambiguous lock record")
		}
	}
}
