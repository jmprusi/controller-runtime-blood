//go:build offline

package integration

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// The pinned hook is a full replacement point. Exercise the subset exposed
// to operators here: preflight rejection or exactly one delegation, followed
// by per-event filtering or a detached payload view. No event-type rewriting.
func interceptPodWatch(c client.WithWatch, visits *atomic.Int32) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{Watch: func(ctx context.Context, next client.WithWatch, list client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
		options := (&client.ListOptions{}).ApplyOptions(opts)
		if _, ok := list.(*corev1.PodList); !ok || options.Namespace != "dev" {
			return nil, errDeniedWatch
		}
		stream, err := next.Watch(ctx, list, opts...)
		if err != nil {
			return nil, err
		}
		return watch.Filter(stream, func(e watch.Event) (watch.Event, bool) {
			if e.Type == watch.Bookmark || e.Type == watch.Error {
				return e, true
			}
			visits.Add(1)
			item := e.Object.(*corev1.Pod)
			if item.Name == "skip" {
				return e, false
			}
			if item.Spec.NodeName != "" {
				view := item.DeepCopy()
				view.Spec.NodeName = "redacted"
				e.Object = view
			}
			return e, true
		}), nil
	}})
}

var errDeniedWatch = errors.New("watch denied")

func watchHookNext(t *testing.T, stream watch.Interface, want watch.EventType) watch.Event {
	t.Helper()
	select {
	case e, ok := <-stream.ResultChan():
		if !ok || e.Type != want {
			t.Fatalf("expected %s, received %+v open=%v", want, e, ok)
		}
		return e
	case <-time.After(3 * time.Second):
		t.Fatalf("no %s notification", want)
		return watch.Event{}
	}
}

func finishHookWatch(t *testing.T, stream watch.Interface) {
	t.Helper()
	stream.Stop()
	select {
	case e, ok := <-stream.ResultChan():
		if ok {
			t.Fatalf("unexpected extra event: %+v", e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stop failed to close downstream watch")
	}
}

func TestWatchInterceptor(t *testing.T) {
	t.Run("preflight-and-forwarding", func(t *testing.T) {
		var visits atomic.Int32
		var opened int
		rejected := errors.New("upstream watch rejected")
		delegated := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
			Watch: func(ctx context.Context, next client.WithWatch, list client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
				opened++
				options := (&client.ListOptions{}).ApplyOptions(opts)
				if ctx != t.Context() || options.Namespace != "dev" || options.Raw.ResourceVersion != "17" || !options.Raw.AllowWatchBookmarks || options.LabelSelector.String() != "team=blue" {
					t.Fatalf("arguments changed: %+v", options)
				}
				return nil, rejected
			},
		})
		hooked := interceptPodWatch(delegated, &visits)
		if _, err := hooked.Watch(t.Context(), &corev1.PodList{}, client.InNamespace("prod")); !errors.Is(err, errDeniedWatch) || opened != 0 {
			t.Fatalf("expected rejection before delegation: %v, %d", err, opened)
		}
		if _, err := hooked.Watch(t.Context(), &corev1.PodList{}, client.InNamespace("dev"), client.MatchingLabels{"team": "blue"}, &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "17", AllowWatchBookmarks: true}}); !errors.Is(err, rejected) || opened != 1 {
			t.Fatalf("delegation error: %v, %d", err, opened)
		}
	})
	t.Run("detached-filter-and-redaction", func(t *testing.T) {
		var visits atomic.Int32
		c := fake.NewClientBuilder().Build()
		intercepted, err := interceptPodWatch(c, &visits).Watch(t.Context(), &corev1.PodList{}, client.InNamespace("dev"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(intercepted.Stop)
		plain, err := c.Watch(t.Context(), &corev1.PodList{}, client.InNamespace("dev"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(plain.Stop)
		for _, name := range []string{"skip", "a"} {
			p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev", UID: "uid-" + types.UID(name)}, Spec: corev1.PodSpec{NodeName: "private"}}
			if err := c.Create(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			if name == "skip" {
				watchHookNext(t, plain, watch.Added)
				continue
			}
			for _, kind := range []watch.EventType{watch.Added, watch.Modified, watch.Deleted} {
				if kind == watch.Modified {
					p.Labels = map[string]string{"app": "changed"}
					if err := c.Update(t.Context(), p); err != nil {
						t.Fatal(err)
					}
				}
				if kind == watch.Deleted {
					if err := c.Delete(t.Context(), p); err != nil {
						t.Fatal(err)
					}
				}
				observed := watchHookNext(t, intercepted, kind).Object.(*corev1.Pod)
				original := watchHookNext(t, plain, kind).Object.(*corev1.Pod)
				if observed.Spec.NodeName != "redacted" || original.Spec.NodeName != "private" ||
					observed.UID != original.UID || observed.Name != name || observed.ResourceVersion != original.ResourceVersion || observed.Namespace != "dev" {
					t.Fatalf("%+v vs %+v", observed, original)
				}
			}
		}
		if visits.Load() != 4 {
			t.Fatalf("data events: %d", visits.Load())
		}
		finishHookWatch(t, intercepted)
	})
	t.Run("control-events-and-stop", func(t *testing.T) {
		var visits atomic.Int32
		upstream := watch.NewRaceFreeFake()
		c := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{Watch: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) (watch.Interface, error) {
			return upstream, nil
		}})
		stream, err := interceptPodWatch(c, &visits).Watch(t.Context(), &corev1.PodList{}, client.InNamespace("dev"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(stream.Stop)
		bookmark := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "23", Annotations: map[string]string{"k8s.io/initial-events-end": "true"}}}
		upstream.Action(watch.Bookmark, bookmark)
		if got := watchHookNext(t, stream, watch.Bookmark); got.Object != bookmark {
			t.Fatal(got)
		}
		status := &metav1.Status{Code: 410, Reason: metav1.StatusReasonExpired}
		upstream.Error(status)
		if got := watchHookNext(t, stream, watch.Error); got.Object != status || visits.Load() != 0 {
			t.Fatal(got)
		}
		finishHookWatch(t, stream)
		if !upstream.IsStopped() {
			t.Fatal("underlying watch did not stop")
		}
	})
}
