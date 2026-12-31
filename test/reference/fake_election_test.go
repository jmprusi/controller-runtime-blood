package main

import (
	"context"
	"encoding/json"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	election "k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	ctrlleader "sigs.k8s.io/controller-runtime/pkg/leaderelection"
	"sigs.k8s.io/controller-runtime/pkg/leaderelection/fake"
)

func newFakeElection(t *testing.T) fake.ControllableResourceLockInterface {
	t.Helper()
	lock, err := fake.NewResourceLock(nil, nil, ctrlleader.Options{})
	if err != nil {
		t.Fatal(err)
	}
	control, ok := lock.(fake.ControllableResourceLockInterface)
	if !ok || control.Identity() == "" {
		t.Fatal("missing controllable election lock or identity")
	}
	return control
}

// Get in the pinned fake returns a pointer to its own record. Copy it at
// each synchronized observation so later writes cannot rewrite our history.
func fakeElectionRead(t *testing.T, lock resourcelock.Interface) resourcelock.LeaderElectionRecord {
	t.Helper()
	r, raw, err := lock.Get(t.Context())
	if err != nil || r == nil || !json.Valid(raw) {
		t.Fatalf("unreadable fake lock: %v", err)
	}
	return *r
}

type fakeElectionStep struct {
	Outcome     string `json:"outcome"`
	Holder      string `json:"holder"`
	Duration    int    `json:"duration"`
	Transitions int    `json:"transitions"`
	Acquired    string `json:"acquired"`
	Renewed     string `json:"renewed"`
}

// Only the process-specific initial identity and timestamps are normalized.
// A denied write must leave the entire last committed record readable.
func checkFakeElection(t *testing.T, got []fakeElectionStep) {
	t.Helper()
	const (
		a = "2026-03-01T10:00:00Z"
		b = "2026-03-01T10:00:01Z"
		d = "2026-03-01T10:00:03Z"
		e = "2026-03-01T10:00:04Z"
	)
	want := []fakeElectionStep{
		{"read", "self", 1, 1, "seed", "seed"},
		{"blocked-create", "self", 1, 1, "seed", "seed"},
		{"blocked-update", "self", 1, 1, "seed", "seed"},
		{"acquired", "self", 4, 1, a, a},
		{"renewed", "self", 4, 1, a, b},
		{"blocked-renewal", "self", 4, 1, a, b},
		{"resumed", "self", 4, 1, a, d},
		{"released", "", 1, 1, e, e},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("election history = %+v, want %+v", got, want)
	}
}

func TestFakeElectionUpstream(t *testing.T) {
	ctx := t.Context()
	lock := newFakeElection(t)
	seed := fakeElectionRead(t, lock)
	if seed.AcquireTime.IsZero() || !seed.RenewTime.After(seed.AcquireTime.Time) {
		t.Fatal("invalid seed timestamps")
	}
	var trace []fakeElectionStep
	observe := func(outcome string) {
		t.Helper()
		current := fakeElectionRead(t, lock)
		holder := current.HolderIdentity
		if holder == lock.Identity() {
			holder = "self"
		}
		a, b := current.AcquireTime.UTC().Format(time.RFC3339Nano), current.RenewTime.UTC().Format(time.RFC3339Nano)
		if current.AcquireTime == seed.AcquireTime {
			a = "seed"
		}
		if current.RenewTime == seed.RenewTime {
			b = "seed"
		}
		trace = append(trace, fakeElectionStep{outcome, holder, current.LeaseDurationSeconds, current.LeaderTransitions, a, b})
	}
	observe("read")
	stamp := func(sec int) metav1.Time { return metav1.NewTime(time.Date(2026, 3, 1, 10, 0, sec, 0, time.UTC)) }
	next := resourcelock.LeaderElectionRecord{
		HolderIdentity: lock.Identity(), LeaseDurationSeconds: 4, LeaderTransitions: 1, AcquireTime: stamp(0), RenewTime: stamp(0),
	}
	lock.BlockLeaderElection()
	if lock.Create(ctx, next) == nil {
		t.Fatal("accepted blocked Create")
	}
	observe("blocked-create")
	if lock.Update(ctx, next) == nil {
		t.Fatal("accepted blocked Update")
	}
	observe("blocked-update")
	commit := func(outcome string) {
		t.Helper()
		if err := lock.Update(ctx, next); err != nil {
			t.Fatal(err)
		}
		observe(outcome)
	}
	lock.UnblockLeaderElection()
	commit("acquired")
	next.RenewTime = stamp(1)
	commit("renewed")
	lock.BlockLeaderElection()
	next.RenewTime = stamp(2)
	if lock.Update(ctx, next) == nil {
		t.Fatal("accepted blocked renewal")
	}
	observe("blocked-renewal")
	lock.UnblockLeaderElection()
	next.RenewTime = stamp(3)
	commit("resumed")
	next.HolderIdentity = ""
	next.LeaseDurationSeconds = 1
	next.AcquireTime, next.RenewTime = stamp(4), stamp(4)
	commit("released")
	checkFakeElection(t, trace)
}

// The upstream fake exposes a mutable record pointer. Synchronize our
// observations with the elector's writes, copying Get under the same lock.
// The fake still decides every write, including the failures.
type countingFakeElection struct {
	fake.ControllableResourceLockInterface
	mu     sync.Mutex
	denied atomic.Int32
}

func (f *countingFakeElection) Describe() string { return "fixture" }

func (f *countingFakeElection) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, raw, err := f.ControllableResourceLockInterface.Get(ctx)
	if err != nil || r == nil {
		return nil, raw, err
	}
	snapshot := *r
	return &snapshot, raw, nil
}

func (f *countingFakeElection) Update(ctx context.Context, r resourcelock.LeaderElectionRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	err := f.ControllableResourceLockInterface.Update(ctx, r)
	if err != nil {
		f.denied.Add(1)
	}
	return err
}

func TestFakeElectionLeaderElector(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		lock := &countingFakeElection{ControllableResourceLockInterface: newFakeElection(t)}
		seed := fakeElectionRead(t, lock)
		lock.BlockLeaderElection()
		started, stopped, joined := make(chan struct{}), make(chan struct{}), make(chan struct{})
		le, err := election.NewLeaderElector(election.LeaderElectionConfig{
			Lock: lock, LeaseDuration: 4 * time.Second, RenewDeadline: 2 * time.Second, RetryPeriod: time.Second,
			ReleaseOnCancel: true,
			Callbacks: election.LeaderCallbacks{
				OnStartedLeading: func(run context.Context) { close(started); <-run.Done(); close(joined) },
				OnStoppedLeading: func() { close(stopped) },
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		go le.Run(ctx)
		synctest.Wait()
		if lock.denied.Load() == 0 || fakeElectionRead(t, lock) != seed {
			t.Fatal("blocked acquisition changed seed or never attempted a write")
		}
		select {
		case <-started:
			t.Fatal("started before successful acquisition")
		default:
		}
		lock.UnblockLeaderElection()
		time.Sleep(3 * time.Second) // beyond one jittered acquisition attempt
		synctest.Wait()
		select {
		case <-started:
		default:
			t.Fatal("never started after unblocking")
		}
		first := fakeElectionRead(t, lock)
		if first.HolderIdentity != lock.Identity() || first.LeaseDurationSeconds != 4 {
			t.Fatalf("bad acquisition: %+v", first)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		renewed := fakeElectionRead(t, lock)
		if !renewed.RenewTime.After(first.RenewTime.Time) || renewed.AcquireTime != first.AcquireTime || renewed.LeaderTransitions != first.LeaderTransitions {
			t.Fatal("renewal lost the current term")
		}
		before := lock.denied.Load()
		lock.BlockLeaderElection()
		time.Sleep(time.Second)
		synctest.Wait()
		if lock.denied.Load() == before || fakeElectionRead(t, lock) != renewed {
			t.Fatal("blocked renewal replaced the last good record")
		}
		lock.UnblockLeaderElection()
		time.Sleep(time.Second)
		synctest.Wait()
		resumed := fakeElectionRead(t, lock)
		if !resumed.RenewTime.After(renewed.RenewTime.Time) || resumed.HolderIdentity != lock.Identity() {
			t.Fatal("failed to resume renewal")
		}
		cancel()
		synctest.Wait()
		select {
		case <-stopped:
		default:
			t.Fatal("elector did not stop")
		}
		select {
		case <-joined:
		default:
			t.Fatal("leadership context did not stop")
		}
		released := fakeElectionRead(t, lock)
		if released.HolderIdentity != "" || released.LeaseDurationSeconds != 1 || released.LeaderTransitions != resumed.LeaderTransitions {
			t.Fatalf("bad voluntary release: %+v", released)
		}
	})
}
