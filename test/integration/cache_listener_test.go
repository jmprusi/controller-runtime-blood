//go:build offline

package integration

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

type listenerSource struct {
	lists, watches     atomic.Int32
	first, replacement *corev1.PodList
	streams            chan *watch.RaceFreeFakeWatcher
}

func (s *listenerSource) IsWatchListSemanticsUnSupported() bool { return true }

func (s *listenerSource) List(_ metav1.ListOptions) (runtime.Object, error) {
	if s.lists.Add(1) == 1 {
		return s.first.DeepCopy(), nil
	}
	return s.replacement.DeepCopy(), nil
}

func (s *listenerSource) Watch(_ metav1.ListOptions) (watch.Interface, error) {
	s.watches.Add(1)
	stream := watch.NewRaceFreeFake()
	s.streams <- stream
	return stream, nil
}

func listenerPod(name, uid, rv string) corev1.Pod {
	return corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev", UID: types.UID(uid), ResourceVersion: rv}}
}

func listenerImage(name, uid, rv string) *corev1.Pod {
	p := listenerPod(name, uid, rv)
	return &p
}

func listenerList(rv string, rows ...corev1.Pod) *corev1.PodList {
	return &corev1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: rv}, Items: rows}
}

func startListener(t *testing.T, first, second *corev1.PodList) (context.Context, cache.SharedIndexInformer, *listenerSource, *watch.RaceFreeFakeWatcher) {
	t.Helper()
	return startListenerWithPeriod(t, first, second, 0)
}

func startListenerWithPeriod(t *testing.T, first, second *corev1.PodList, period time.Duration) (context.Context, cache.SharedIndexInformer, *listenerSource, *watch.RaceFreeFakeWatcher) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	source := &listenerSource{first: first, replacement: second, streams: make(chan *watch.RaceFreeFakeWatcher, 16)}
	informer := cache.NewSharedIndexInformer(source, &corev1.Pod{}, period, cache.Indexers{})
	stopped := make(chan struct{})
	go func() { defer close(stopped); informer.RunWithContext(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("informer failed to stop")
		}
	})
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		t.Fatal("cache did not synchronize")
	}
	select {
	case w := <-source.streams:
		return ctx, informer, source, w
	case <-ctx.Done():
		t.Fatal("missing initial watch")
		return nil, nil, nil, nil
	}
}

type cachedChange struct {
	event, name, previous, current string
	initial, tombstone             bool
}

func attachListener(t *testing.T, ctx context.Context, informer cache.SharedIndexInformer, release <-chan struct{}) (cache.ResourceEventHandlerRegistration, <-chan cachedChange) {
	t.Helper()
	return attachListenerWithPeriod(t, ctx, informer, release, 0)
}

func attachListenerWithPeriod(t *testing.T, ctx context.Context, informer cache.SharedIndexInformer, release <-chan struct{}, period time.Duration) (cache.ResourceEventHandlerRegistration, <-chan cachedChange) {
	t.Helper()
	queue := make(chan cachedChange, 32)
	handle, err := informer.AddEventHandlerWithResyncPeriod(cache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(raw any, initial bool) {
			item := raw.(*corev1.Pod)
			queue <- cachedChange{event: "ADDED", name: item.Name, current: item.ResourceVersion, initial: initial}
			if initial && release != nil {
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
		},
		UpdateFunc: func(old, raw any) {
			before, item := old.(*corev1.Pod), raw.(*corev1.Pod)
			queue <- cachedChange{event: "MODIFIED", name: item.Name, previous: before.ResourceVersion, current: item.ResourceVersion}
		},
		DeleteFunc: func(raw any) {
			tomb, missing := raw.(cache.DeletedFinalStateUnknown)
			if missing {
				raw = tomb.Obj
			}
			item := raw.(*corev1.Pod)
			queue <- cachedChange{event: "DELETED", name: item.Name, previous: item.ResourceVersion, tombstone: missing}
		},
	}, period)
	if err != nil {
		t.Fatal(err)
	}
	return handle, queue
}

func listenerNext(t *testing.T, ctx context.Context, q <-chan cachedChange) cachedChange {
	t.Helper()
	select {
	case item := <-q:
		return item
	case <-ctx.Done():
		t.Fatal("listener did not receive expected event")
		return cachedChange{}
	}
}

func TestCacheListener(t *testing.T) {
	t.Run("listener-specific-resync-replays-local-images-only", func(t *testing.T) {
		rows := listenerList("1", listenerPod("a", "u", "1"))
		ctx, informer, source, stream := startListenerWithPeriod(t, rows, rows, time.Second)
		_, plain := attachListenerWithPeriod(t, ctx, informer, nil, 0)
		start := time.Now()
		timed, periodic := attachListenerWithPeriod(t, ctx, informer, nil, time.Second)
		for _, q := range []<-chan cachedChange{plain, periodic} {
			if got := listenerNext(t, ctx, q); got != (cachedChange{event: "ADDED", name: "a", current: "1", initial: true}) {
				t.Fatal(got)
			}
		}
		if got := listenerNext(t, ctx, periodic); got != (cachedChange{event: "MODIFIED", name: "a", previous: "1", current: "1"}) || time.Since(start) < time.Second {
			t.Fatalf("premature or incorrect resync: %+v", got)
		}
		stream.Modify(listenerImage("a", "u", "2"))
		for _, q := range []<-chan cachedChange{plain, periodic} {
			if got := listenerNext(t, ctx, q); got != (cachedChange{event: "MODIFIED", name: "a", previous: "1", current: "2"}) {
				t.Fatal(got)
			}
		}
		if got := listenerNext(t, ctx, periodic); got != (cachedChange{event: "MODIFIED", name: "a", previous: "2", current: "2"}) {
			t.Fatalf("resync did not use latest local image: %+v", got)
		}
		if err := informer.RemoveEventHandler(timed); err != nil {
			t.Fatal(err)
		}
		stream.Delete(listenerImage("a", "u", "3"))
		if got := listenerNext(t, ctx, plain); got != (cachedChange{event: "DELETED", name: "a", previous: "3"}) {
			t.Fatalf("listener opted out of resync: %+v", got)
		}
		if source.lists.Load() != 1 || source.watches.Load() != 1 {
			t.Fatal("resync caused extra LIST/WATCH")
		}
	})
	t.Run("late-snapshot-ordered-before-changes-and-removable", func(t *testing.T) {
		ctx, informer, source, stream := startListener(t, listenerList("1", listenerPod("a", "u", "1")), listenerList("10"))
		release := make(chan struct{})
		first, a := attachListener(t, ctx, informer, release)
		if got := listenerNext(t, ctx, a); got != (cachedChange{event: "ADDED", name: "a", current: "1", initial: true}) {
			t.Fatal(got)
		}
		if first.HasSynced() {
			t.Fatal("synced before initial callback returned")
		}
		second, b := attachListener(t, ctx, informer, nil)
		if got := listenerNext(t, ctx, b); !got.initial || got.current != "1" {
			t.Fatal(got)
		}
		if !cache.WaitForCacheSync(ctx.Done(), second.HasSynced) {
			t.Fatal("second listener not synced")
		}
		stream.Modify(listenerImage("a", "u", "2"))
		stream.Add(listenerImage("b", "b", "3"))
		for _, want := range []cachedChange{{event: "MODIFIED", name: "a", previous: "1", current: "2"}, {event: "ADDED", name: "b", current: "3"}} {
			if got := listenerNext(t, ctx, b); got != want {
				t.Fatalf("independent listener got %+v want %+v", got, want)
			}
		}
		close(release)
		if !cache.WaitForCacheSync(ctx.Done(), first.HasSynced) {
			t.Fatal("first listener not synced")
		}
		for _, want := range []cachedChange{{event: "MODIFIED", name: "a", previous: "1", current: "2"}, {event: "ADDED", name: "b", current: "3"}} {
			if got := listenerNext(t, ctx, a); got != want {
				t.Fatalf("first listener got %+v want %+v", got, want)
			}
		}
		for i := 0; i < 2; i++ {
			if err := informer.RemoveEventHandler(first); err != nil {
				t.Fatal(err)
			}
		}
		stream.Delete(listenerImage("b", "b", "4"))
		if got := listenerNext(t, ctx, b); got != (cachedChange{event: "DELETED", name: "b", previous: "4"}) {
			t.Fatal(got)
		}
		select {
		case extra := <-a:
			t.Fatalf("removed listener saw %+v", extra)
		default:
		}
		if source.lists.Load() != 1 || source.watches.Load() != 1 {
			t.Fatal("registration caused extra LIST/WATCH")
		}
	})
	t.Run("relist-after-expiry-preserves-old-and-tombstone", func(t *testing.T) {
		before := listenerList("3", listenerPod("a", "a", "1"), listenerPod("b", "b", "2"), listenerPod("kept", "k", "3"))
		after := listenerList("8", listenerPod("a", "a", "5"), listenerPod("kept", "k", "3"), listenerPod("new", "n", "7"))
		ctx, informer, source, stream := startListener(t, before, after)
		registration, ch := attachListener(t, ctx, informer, nil)
		if !cache.WaitForCacheSync(ctx.Done(), registration.HasSynced) {
			t.Fatal("listener not synced")
		}
		initial := map[string]bool{}
		for range before.Items {
			got := listenerNext(t, ctx, ch)
			if !got.initial || got.event != "ADDED" || initial[got.name] {
				t.Fatal(got)
			}
			initial[got.name] = true
		}
		status := apierrors.NewResourceExpired("stale snapshot").ErrStatus
		stream.Error(&status)
		var resumed *watch.RaceFreeFakeWatcher
		select {
		case resumed = <-source.streams:
		case <-ctx.Done():
			t.Fatal("missing relist and restart")
		}
		if source.lists.Load() != 2 {
			t.Fatalf("got %d lists", source.lists.Load())
		}
		resumed.Add(listenerImage("tail", "t", "9"))
		want := map[string]cachedChange{
			"a": {event: "MODIFIED", name: "a", previous: "1", current: "5"},
			"b": {event: "DELETED", name: "b", previous: "2", tombstone: true},
			// Pinned SharedIndexInformer also notifies the late handler of
			// rows replayed at their prior revision on a full replace.
			"kept": {event: "MODIFIED", name: "kept", previous: "3", current: "3"},
			"new":  {event: "ADDED", name: "new", current: "7"},
		}
		for len(want) != 0 {
			got := listenerNext(t, ctx, ch)
			if expected, ok := want[got.name]; !ok || got != expected {
				t.Fatalf("got %+v, remaining %+v", got, want)
			}
			delete(want, got.name)
		}
		if got := listenerNext(t, ctx, ch); got.name != "tail" || got.initial {
			t.Fatal(got)
		}
	})
	t.Run("empty-snapshot-is-immediately-synchronized", func(t *testing.T) {
		ctx, informer, _, stream := startListener(t, listenerList("1"), listenerList("10"))
		registration, ch := attachListener(t, ctx, informer, nil)
		if !cache.WaitForCacheSync(ctx.Done(), registration.HasSynced) {
			t.Fatal("empty listener not synced")
		}
		stream.Add(listenerImage("a", "u", "2"))
		if got := listenerNext(t, ctx, ch); got.initial || got.current != "2" {
			t.Fatal(got)
		}
	})
}
