//go:build offline

package integration

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/scheme"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type trackerWatchOpen struct {
	resource  schema.GroupVersionResource
	namespace string
	options   int
}

// Writes still use client-go's tracker. Only Watch is replaced, and its
// provider owns the source, lifetime and terminal events of each stream.
type externalWatchTracker struct {
	clienttesting.ObjectTracker
	streams []watch.Interface
	opens   []trackerWatchOpen
}

func (s *externalWatchTracker) Watch(gvr schema.GroupVersionResource, ns string, opts ...metav1.ListOptions) (watch.Interface, error) {
	s.opens = append(s.opens, trackerWatchOpen{gvr, ns, len(opts)})
	if ns == "denied" {
		return nil, apierrors.NewForbidden(gvr.GroupResource(), "", errors.New("watch denied"))
	}
	if len(s.streams) == 0 {
		return nil, errors.New("unexpected watch")
	}
	stream := s.streams[0]
	s.streams = s.streams[1:]
	return stream, nil
}

func TestFakeCustomWatch(t *testing.T) {
	pods := core.SchemeGroupVersion.WithResource("pods")
	open := func(t *testing.T, streams ...watch.Interface) (client.WithWatch, *externalWatchTracker) {
		t.Helper()
		for _, stream := range streams {
			t.Cleanup(stream.Stop)
		}
		store := &externalWatchTracker{
			ObjectTracker: clienttesting.NewObjectTracker(scheme.Scheme, scheme.Codecs.UniversalDecoder()),
			streams:       streams,
		}
		return fake.NewClientBuilder().WithObjectTracker(store).Build(), store
	}
	pod := func(name, rv string) *core.Pod {
		return &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev", ResourceVersion: rv, UID: "external-id", Labels: map[string]string{"source": "provider"}}}
	}
	receive := func(t *testing.T, w watch.Interface, want watch.EventType) watch.Event {
		t.Helper()
		select {
		case event, ok := <-w.ResultChan():
			if ok != (want != "") || event.Type != want {
				t.Fatalf("expected %q, got %+v (open=%t)", want, event, ok)
			}
			return event
		case <-time.After(2 * time.Second):
			t.Fatalf("waiting for %q", want)
			return watch.Event{}
		}
	}
	t.Run("independent-storage-and-events", func(t *testing.T) {
		source := watch.NewRaceFreeFake()
		c, s := open(t, source)
		// The pinned fake forwards only the namespace, even with selectors
		// and a requested starting revision.
		sub := watchPod(t, c, client.InNamespace("dev"), client.MatchingLabels{"source": "different"},
			client.MatchingFields{"metadata.name": "other"}, &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "9", AllowWatchBookmarks: true}})
		if !slices.Equal(s.opens, []trackerWatchOpen{{pods, "dev", 0}}) {
			t.Fatalf("watch opens: %+v", s.opens)
		}
		rows, err := s.ObjectTracker.Watch(pods, "dev")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(rows.Stop)
		ctx := t.Context()
		row := &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: "stored", Namespace: "dev"}}
		if err := c.Create(ctx, row); err != nil {
			t.Fatal(err)
		}
		nextPod(t, rows, watch.Added, "dev", "stored")
		quietWatch(t, sub)

		source.Add(pod("only-on-stream", "r1"))
		first := nextPod(t, sub, watch.Added, "dev", "only-on-stream")
		if first.ResourceVersion != "r1" || first.UID != "external-id" || first.Labels["source"] != "provider" {
			t.Fatalf("provider identity lost: %v", first.ObjectMeta)
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(first), &core.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatalf("watch event persisted: %v", err)
		}
		updated := pod("only-on-stream", "r2")
		updated.Status.Phase = core.PodRunning
		source.Modify(updated)
		source.Delete(pod("only-on-stream", "r3"))
		second := nextPod(t, sub, watch.Modified, "dev", "only-on-stream")
		last := nextPod(t, sub, watch.Deleted, "dev", "only-on-stream")
		if second.ResourceVersion != "r2" || second.Status.Phase != core.PodRunning || last.ResourceVersion != "r3" {
			t.Fatal("synthetic event payloads changed")
		}
		quietWatch(t, rows)
		if err := c.Delete(ctx, row); err != nil {
			t.Fatal(err)
		}
		nextPod(t, rows, watch.Deleted, "dev", "stored")
		quietWatch(t, sub)
	})
	t.Run("routing-open-error-and-independent-stop", func(t *testing.T) {
		first, second, global, nodes := watch.NewRaceFreeFake(), watch.NewRaceFreeFake(), watch.NewRaceFreeFake(), watch.NewRaceFreeFake()
		c, s := open(t, first, second, global, nodes)
		a := watchPod(t, c, client.InNamespace("dev"))
		if w, err := c.Watch(t.Context(), &core.PodList{}, client.InNamespace("denied")); !apierrors.IsForbidden(err) || w != nil {
			t.Fatalf("open failure: %v, %v", w, err)
		}
		b := watchPod(t, c, client.InNamespace("dev"))
		for _, list := range []client.ObjectList{&apps.DeploymentList{}, &core.NodeList{}} {
			w, err := c.Watch(t.Context(), list)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.Stop)
		}
		want := []trackerWatchOpen{{pods, "dev", 0}, {pods, "denied", 0}, {pods, "dev", 0},
			{apps.SchemeGroupVersion.WithResource("deployments"), "", 0}, {core.SchemeGroupVersion.WithResource("nodes"), "", 0}}
		if !slices.Equal(s.opens, want) {
			t.Fatalf("watch opens: %+v want %+v", s.opens, want)
		}
		a.Stop()
		a.Stop()
		receive(t, a, "")
		if !first.IsStopped() || second.IsStopped() || global.IsStopped() || nodes.IsStopped() {
			t.Fatal("Stop did not release exactly one provider")
		}
		second.Add(pod("still-live", "rv"))
		nextPod(t, b, watch.Added, "dev", "still-live")
		quietWatch(t, b)
	})
	t.Run("bookmark-error-and-provider-eof", func(t *testing.T) {
		events := make(chan watch.Event, 2)
		source := watch.NewProxyWatcher(events)
		c, s := open(t, source)
		sub := watchPod(t, c, client.InNamespace("dev"))
		events <- watch.Event{Type: watch.Bookmark, Object: &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "cursor-7"}}}
		events <- watch.Event{Type: watch.Error, Object: &metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonExpired, Code: 410, Message: "cursor expired"}}
		close(events)
		mark, ok := receive(t, sub, watch.Bookmark).Object.(*metav1.PartialObjectMetadata)
		if !ok || mark.ResourceVersion != "cursor-7" {
			t.Fatalf("bookmark: %+v", mark)
		}
		status, ok := receive(t, sub, watch.Error).Object.(*metav1.Status)
		if !ok || status.Code != 410 || status.Reason != metav1.StatusReasonExpired || status.Message != "cursor expired" {
			t.Fatalf("error: %+v", status)
		}
		receive(t, sub, "")
		if len(s.opens) != 1 {
			t.Fatalf("unexpected reopen: %+v", s.opens)
		}
		sub.Stop()
		if !source.Stopping() {
			t.Fatal("cleanup after EOF did not reach provider")
		}
	})
	for _, name := range []string{"blocked-receiver", "blocked-producer"} {
		t.Run(name, func(t *testing.T) {
			events := make(chan watch.Event)
			source := watch.NewProxyWatcher(events)
			c, _ := open(t, source)
			sub := watchPod(t, c, client.InNamespace("dev"))
			// A producer with an unbuffered send and no reader must still
			// observe Stop. Conversely an idle stream must wake a reader.
			var wg sync.WaitGroup
			t.Cleanup(func() { source.Stop(); wg.Wait() })
			ready, done := make(chan struct{}), make(chan struct{})
			wg.Go(func() {
				defer close(done)
				defer close(events)
				if name == "blocked-producer" {
					close(ready)
					select {
					case events <- watch.Event{Type: watch.Added, Object: pod("blocked", "1")}:
					case <-source.StopChan():
					}
				} else {
					<-source.StopChan()
				}
			})
			if name == "blocked-receiver" {
				wg.Go(func() {
					ch := sub.ResultChan()
					close(ready)
					select {
					case ev, ok := <-ch:
						if ok {
							t.Errorf("unexpected event: %+v", ev)
						}
					case <-time.After(2 * time.Second):
						t.Error("receiver did not wake after Stop")
					}
				})
			}
			<-ready
			sub.Stop()
			sub.Stop()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("provider did not stop")
			}
			wg.Wait()
			receive(t, sub, "")
		})
	}
}
