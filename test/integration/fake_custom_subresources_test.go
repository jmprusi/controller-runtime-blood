//go:build offline

package integration

import (
	"errors"
	"slices"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	auth "k8s.io/api/authentication/v1"
	autoscaling "k8s.io/api/autoscaling/v1"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/scheme"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// Record the resource actually sent to storage. Subresources are implemented
// by the fake above the tracker and can take different paths for each verb.
type subresourceTracker struct {
	clienttesting.ObjectTracker
	reject        string
	reads, writes []string
}

func (s *subresourceTracker) record(verb string, gvr schema.GroupVersionResource, ns, name string) error {
	key := gvr.Resource + "/" + ns + "/" + name
	if verb == "get" {
		s.reads = append(s.reads, key)
	} else {
		s.writes = append(s.writes, verb+" "+key)
	}
	if verb == s.reject {
		return apierrors.NewForbidden(gvr.GroupResource(), name, errors.New("tracker denied "+verb))
	}
	return nil
}

func (s *subresourceTracker) Get(gvr schema.GroupVersionResource, ns, name string, opts ...metav1.GetOptions) (runtime.Object, error) {
	if err := s.record("get", gvr, ns, name); err != nil {
		return nil, err
	}
	return s.ObjectTracker.Get(gvr, ns, name, opts...)
}

func (s *subresourceTracker) Update(gvr schema.GroupVersionResource, obj runtime.Object, ns string, opts ...metav1.UpdateOptions) error {
	if err := s.record("update", gvr, ns, obj.(metav1.Object).GetName()); err != nil {
		return err
	}
	return s.ObjectTracker.Update(gvr, obj, ns, opts...)
}

func (s *subresourceTracker) Patch(gvr schema.GroupVersionResource, obj runtime.Object, ns string, opts ...metav1.PatchOptions) error {
	if err := s.record("patch", gvr, ns, obj.(metav1.Object).GetName()); err != nil {
		return err
	}
	return s.ObjectTracker.Patch(gvr, obj, ns, opts...)
}

func (s *subresourceTracker) Delete(gvr schema.GroupVersionResource, ns, name string, opts ...metav1.DeleteOptions) error {
	if err := s.record("delete", gvr, ns, name); err != nil {
		return err
	}
	return s.ObjectTracker.Delete(gvr, ns, name, opts...)
}

func (s *subresourceTracker) checkWrites(t *testing.T, want ...string) {
	t.Helper()
	if !slices.Equal(s.writes, want) {
		t.Fatalf("tracker writes %q want %q", s.writes, want)
	}
	s.writes = nil
}

func TestFakeCustomSubresources(t *testing.T) {
	// Two clients sharing the tracker distinguish real writes from mutation
	// of the caller's object by a fake subresource handler.
	open := func(t *testing.T, seed client.Object, list client.ObjectList) (client.WithWatch, *subresourceTracker, watch.Interface) {
		t.Helper()
		tracker := &subresourceTracker{ObjectTracker: clienttesting.NewObjectTracker(scheme.Scheme, scheme.Codecs.UniversalDecoder())}
		writer := fake.NewClientBuilder().WithObjectTracker(tracker).WithObjects(seed).Build()
		reader := fake.NewClientBuilder().WithObjectTracker(tracker).Build()
		w, err := reader.Watch(t.Context(), list, client.InNamespace("dev"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Stop)
		return writer, tracker, w
	}
	meta := func() metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: "demo", Namespace: "dev", UID: "instance", Labels: map[string]string{"keep": "yes"}}
	}
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, verb := range []string{"update", "patch"} {
		t.Run("scale-"+verb, func(t *testing.T) {
			ctx := t.Context()
			obj := &apps.Deployment{ObjectMeta: meta(), Status: apps.DeploymentStatus{Replicas: 2}}
			c, s, w := open(t, obj, &apps.DeploymentList{})
			sr := c.SubResource("scale")
			scale := &autoscaling.Scale{}
			must(t, sr.Get(ctx, obj, scale))
			if !slices.Equal(s.reads, []string{"deployments/dev/demo"}) || scale.Name != "demo" || scale.Namespace != "dev" ||
				scale.UID != "instance" || scale.ResourceVersion == "" || scale.Spec.Replicas != 1 || scale.Status.Replicas != 2 {
				t.Fatalf("initial scale %v reads %v", scale, s.reads)
			}
			old := obj.DeepCopy()
			missing := obj.DeepCopy()
			missing.Name = "missing"
			if err := sr.Get(ctx, missing, scale); !apierrors.IsNotFound(err) {
				t.Fatalf("missing get: %v", err)
			}
			if err := sr.Get(ctx, obj, &core.Pod{}); !apierrors.IsBadRequest(err) {
				t.Fatalf("wrong get body: %v", err)
			}
			s.reject = "get"
			if err := sr.Get(ctx, obj, scale); !apierrors.IsForbidden(err) {
				t.Fatalf("denied get: %v", err)
			}
			s.reject = ""
			scale.Spec.Replicas = 7
			scale.Status.Replicas = 99
			patch := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"replicas":7},"status":{"replicas":99}}`))
			mutate := func(row *apps.Deployment, dry bool) error {
				if verb == "update" {
					opts := []client.SubResourceUpdateOption{client.WithSubResourceBody(scale)}
					if dry {
						opts = append(opts, client.DryRunAll)
					}
					return sr.Update(ctx, row, opts...)
				}
				if dry {
					return sr.Patch(ctx, row, patch, client.DryRunAll)
				}
				return sr.Patch(ctx, row, patch)
			}
			if err := mutate(missing, false); !apierrors.IsNotFound(err) {
				t.Fatalf("missing write: %v", err)
			}
			if verb == "update" {
				for _, body := range []client.Object{nil, &core.Pod{}} {
					if err := sr.Update(ctx, obj, client.WithSubResourceBody(body)); !apierrors.IsBadRequest(err) {
						t.Fatalf("invalid update: %v", err)
					}
				}
			} else {
				// In the pinned fake, Patch uses the supplied body as the
				// target. An explicit Scale does not mean patch its parent.
				s.reads = nil
				err := sr.Patch(ctx, obj, patch, client.WithSubResourceBody(scale))
				if !apierrors.IsNotFound(err) || !slices.Equal(s.reads, []string{"scales/dev/demo"}) {
					t.Fatalf("Scale target: %v, reads %v", err, s.reads)
				}
				if err := sr.Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte("{"))); err == nil {
					t.Fatal("accepted malformed patch")
				}
			}
			must(t, mutate(obj.DeepCopy(), true))
			s.checkWrites(t)
			s.reject = verb
			if err := mutate(obj.DeepCopy(), false); !apierrors.IsForbidden(err) {
				t.Fatalf("denied write: %v", err)
			}
			s.checkWrites(t, verb+" deployments/dev/demo")
			s.reject = ""
			quietWatch(t, w)
			before := &autoscaling.Scale{}
			must(t, sr.Get(ctx, obj, before))
			if before.ResourceVersion != old.ResourceVersion || before.Spec.Replicas != 1 {
				t.Fatalf("rejected changes persisted: %v", before)
			}
			must(t, mutate(obj, false))
			s.checkWrites(t, verb+" deployments/dev/demo")
			select {
			case ev := <-w.ResultChan():
				got, ok := ev.Object.(*apps.Deployment)
				if !ok || ev.Type != watch.Modified || got.UID != "instance" || got.Spec.Replicas == nil || *got.Spec.Replicas != 7 ||
					got.Status.Replicas != 2 || got.Labels["keep"] != "yes" || got.ResourceVersion == old.ResourceVersion ||
					got.ResourceVersion != obj.ResourceVersion {
					t.Fatalf("parent event %v", ev)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("missing parent update")
			}
			if verb == "update" {
				if err := mutate(old, false); !apierrors.IsConflict(err) {
					t.Fatalf("stale update: %v", err)
				}
			} else {
				stale := client.MergeFromWithOptions(old.DeepCopy(), client.MergeFromWithOptimisticLock{})
				if err := sr.Patch(ctx, old, stale); !apierrors.IsConflict(err) {
					t.Fatalf("stale patch: %v", err)
				}
			}
			s.checkWrites(t)
			quietWatch(t, w)
			must(t, sr.Get(ctx, obj, scale))
			if scale.Spec.Replicas != 7 || scale.Status.Replicas != 2 || scale.ResourceVersion == old.ResourceVersion {
				t.Fatalf("persisted scale: %v", scale)
			}
		})
	}
	for _, name := range []string{"eviction", "eviction-finalizer", "eviction-dry-run"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			pod := &core.Pod{ObjectMeta: meta()}
			verb := "delete"
			if name == "eviction-finalizer" {
				pod.Finalizers = []string{"hold.example/test"}
				verb = "update"
			}
			c, s, w := open(t, pod, &core.PodList{})
			sr := c.SubResource("eviction")
			if err := sr.Create(ctx, pod, &auth.TokenRequest{}); !apierrors.IsBadRequest(err) {
				t.Fatalf("wrong eviction body: %v", err)
			}
			if err := sr.Create(ctx, &core.ServiceAccount{ObjectMeta: meta()}, &policy.Eviction{}); !apierrors.IsNotFound(err) {
				t.Fatalf("wrong parent: %v", err)
			}
			s.checkWrites(t)
			missing := pod.DeepCopy()
			missing.Name = "missing"
			if err := sr.Create(ctx, missing, &policy.Eviction{}); !apierrors.IsNotFound(err) {
				t.Fatalf("missing pod: %v", err)
			}
			s.checkWrites(t, "delete pods/dev/missing")
			s.reject = verb
			if err := sr.Create(ctx, pod, &policy.Eviction{}); !apierrors.IsForbidden(err) {
				t.Fatalf("denied eviction: %v", err)
			}
			s.checkWrites(t, verb+" pods/dev/demo")
			s.reject = ""
			quietWatch(t, w)
			got := &core.Pod{}
			must(t, c.Get(ctx, client.ObjectKeyFromObject(pod), got))
			if got.DeletionTimestamp != nil || got.ResourceVersion != pod.ResourceVersion {
				t.Fatalf("failed eviction affected stored pod: %v", got)
			}
			var options []client.SubResourceCreateOption
			// Pinned fake quirk: eviction calls Delete without forwarding
			// its subresource options. This is not API-server dry-run behavior.
			if name == "eviction-dry-run" {
				options = append(options, client.DryRunAll)
			}
			must(t, sr.Create(ctx, pod, &policy.Eviction{}, options...))
			s.checkWrites(t, verb+" pods/dev/demo")
			err := c.Get(ctx, client.ObjectKeyFromObject(pod), got)
			if verb == "update" {
				ev := nextPod(t, w, watch.Modified, "dev", "demo")
				if err != nil || got.DeletionTimestamp == nil || ev.DeletionTimestamp == nil ||
					got.ResourceVersion != ev.ResourceVersion || !slices.Equal(ev.Finalizers, pod.Finalizers) {
					t.Fatalf("terminating pod %v: %v", ev, err)
				}
			} else {
				ev := nextPod(t, w, watch.Deleted, "dev", "demo")
				if !apierrors.IsNotFound(err) || ev.UID != pod.UID {
					t.Fatalf("expected deleted pod %v: %v", ev, err)
				}
			}
			quietWatch(t, w)
		})
	}
	t.Run("token", func(t *testing.T) {
		ctx := t.Context()
		sa := &core.ServiceAccount{ObjectMeta: meta()}
		c, s, w := open(t, sa, &core.ServiceAccountList{})
		sr := c.SubResource("token")
		if err := sr.Create(ctx, sa, &policy.Eviction{}); !apierrors.IsBadRequest(err) {
			t.Fatalf("wrong token body: %v", err)
		}
		if err := sr.Create(ctx, &core.Pod{ObjectMeta: meta()}, &auth.TokenRequest{}); !apierrors.IsNotFound(err) {
			t.Fatalf("wrong token parent: %v", err)
		}
		if len(s.reads) > 0 {
			t.Fatalf("invalid request reached storage: %v", s.reads)
		}
		missing := sa.DeepCopy()
		missing.Name = "missing"
		if err := sr.Create(ctx, missing, &auth.TokenRequest{}); !apierrors.IsNotFound(err) {
			t.Fatalf("missing account: %v", err)
		}
		s.reject = "get"
		if err := sr.Create(ctx, sa, &auth.TokenRequest{}); !apierrors.IsForbidden(err) {
			t.Fatalf("denied token: %v", err)
		}
		s.reject = ""
		for _, opts := range [][]client.SubResourceCreateOption{nil, {client.DryRunAll}} {
			token := &auth.TokenRequest{Spec: auth.TokenRequestSpec{Audiences: []string{"test"}}}
			must(t, sr.Create(ctx, sa, token, opts...))
			if token.Status.Token != "fake-token" || token.Status.ExpirationTimestamp.Year() != 6041 || !slices.Equal(token.Spec.Audiences, []string{"test"}) {
				t.Fatal("unexpected fake token")
			}
		}
		if !slices.Equal(s.reads, []string{"serviceaccounts/dev/missing", "serviceaccounts/dev/demo", "serviceaccounts/dev/demo", "serviceaccounts/dev/demo"}) {
			t.Fatalf("token reads: %v", s.reads)
		}
		s.checkWrites(t)
		quietWatch(t, w)
	})
}
