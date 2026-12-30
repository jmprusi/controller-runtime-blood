//go:build envtest

package integration

import (
	"context"
	"fmt"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const upstreamFinalizer = "lab.example/greeting"

func upstreamGreeting() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("lab.example/v1")
	obj.SetKind("Greeting")
	return obj
}

// RunUpstreamGreeting runs the same upstream manager both in envtest
// comparisons and in an isolated executable for resource measurements.
// All credentials and namespaces come from the disposable fixture.
func RunUpstreamGreeting(ctx context.Context, cfg *rest.Config, namespaces ...string) error {
	return runUpstreamGreeting(ctx, cfg, manager.Options{}, namespaces...)
}

func runUpstreamGreeting(ctx context.Context, cfg *rest.Config, opts manager.Options, namespaces ...string) error {
	return runUpstreamGreetingWithConfirmation(ctx, cfg, opts, "", namespaces...)
}

func runUpstreamGreetingWithConfirmation(ctx context.Context, cfg *rest.Config, opts manager.Options, confirm string, namespaces ...string) error {
	selected := make(map[string]cache.Config, len(namespaces))
	for _, ns := range namespaces {
		selected[ns] = cache.Config{}
	}
	opts.Cache = cache.Options{DefaultNamespaces: selected}
	if strings.HasPrefix(confirm, "transform-") {
		// ConfigMaps have no status field. Exercise the transform path via
		// upstream's metadata compaction without removing data or identity.
		opts.Cache.ByObject = map[client.Object]cache.ByObject{
			&core.ConfigMap{}: {Transform: cache.TransformStripManagedFields()},
		}
	}
	if opts.Client.Cache == nil {
		opts.Client.Cache = &client.CacheOptions{}
	}
	opts.Client.Cache.Unstructured = true
	if opts.Metrics.BindAddress == "" {
		opts.Metrics = metrics.Options{BindAddress: "0"}
	}
	opts.HealthProbeBindAddress = "0"
	mgr, err := manager.New(cfg, opts)
	if err != nil {
		return err
	}
	return startUpstreamGreeting(ctx, mgr, confirm)
}

func startUpstreamGreeting(ctx context.Context, mgr manager.Manager, confirm string) error {
	// Watch by name, including deletion of a foreign ConfigMap that had
	// blocked creation. Ownership is verified against a live read below.
	// Repeated envtest runs in the same process reuse the controller name.
	repeated := true
	build := builder.ControllerManagedBy(mgr).For(upstreamGreeting())
	if strings.HasPrefix(confirm, "metadata-") {
		build.WatchesMetadata(&core.ConfigMap{}, &handler.EnqueueRequestForObject{})
	} else if !strings.HasPrefix(confirm, "dynamic-") {
		build.Watches(&core.ConfigMap{}, &handler.EnqueueRequestForObject{})
	}
	err := build.WithOptions(controller.Options{MaxConcurrentReconciles: 4, SkipNameValidation: &repeated}).
		Complete(&upstreamReconciler{Client: mgr.GetClient(), live: mgr.GetAPIReader(), confirm: confirm})
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

type upstreamReconciler struct {
	client.Client
	live    client.Reader
	confirm string
}

func upstreamPatch(before client.Object) client.Patch {
	return client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})
}

func (r *upstreamReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var done reconcile.Result
	root := upstreamGreeting()
	if err := r.Get(ctx, req.NamespacedName, root); err != nil {
		return done, client.IgnoreNotFound(err)
	}
	deleting := root.GetDeletionTimestamp() != nil
	if deleting && !controllerutil.ContainsFinalizer(root, upstreamFinalizer) {
		return done, nil
	}
	message, valid, err := unstructured.NestedString(root.Object, "spec", "message")
	if !deleting {
		if !valid || err != nil {
			return done, r.report(ctx, root, false, "InvalidSpec", "Greeting requires spec.message")
		}
		before := root.DeepCopy()
		if controllerutil.AddFinalizer(root, upstreamFinalizer) {
			// The root watch supplies the new revision before child creation.
			return done, client.IgnoreNotFound(r.Patch(ctx, root, upstreamPatch(before)))
		}
	}

	// With no secondary watch declared at startup, the first cache read
	// starts a lazy informer and waits for its initial snapshot. Keep the
	// decision to mutate based on a fresh, uncached object in every mode.
	if !deleting && strings.HasPrefix(r.confirm, "dynamic-") {
		if err := r.Get(ctx, req.NamespacedName, &core.ConfigMap{}); client.IgnoreNotFound(err) != nil {
			return done, err
		}
	}
	child := &core.ConfigMap{}
	err = r.live.Get(ctx, req.NamespacedName, child)
	if err != nil && !apierrors.IsNotFound(err) {
		return done, err
	}
	owner := metav1.GetControllerOf(child)
	// HasOwnerReference compares group, kind and name across API versions.
	// Limit it to the controlling link, and require this instance's UID too.
	owned := false
	if owner != nil && metav1.IsControlledBy(child, root) {
		same, ownerErr := controllerutil.HasOwnerReference([]metav1.OwnerReference{*owner}, root, r.Scheme())
		if ownerErr != nil {
			return done, ownerErr
		}
		owned = same
	}
	if deleting {
		if owned {
			if child.DeletionTimestamp == nil {
				pre := client.Preconditions{UID: &child.UID, ResourceVersion: &child.ResourceVersion}
				if err := r.Delete(ctx, child, pre); client.IgnoreNotFound(err) != nil {
					return done, err
				}
			}
			// A successful delete can still leave the child terminating.
			return reconcile.Result{RequeueAfter: 100 * time.Millisecond}, nil
		}
		before := root.DeepCopy()
		controllerutil.RemoveFinalizer(root, upstreamFinalizer)
		return done, client.IgnoreNotFound(r.Patch(ctx, root, upstreamPatch(before)))
	}

	switch {
	case apierrors.IsNotFound(err):
		child.Name, child.Namespace = req.Name, req.Namespace
		child.Data = map[string]string{"message": message}
		// This service account has no permission to block owner deletion.
		if err := controllerutil.SetControllerReference(root, child, r.Scheme(), controllerutil.WithBlockOwnerDeletion(false)); err != nil {
			return done, err
		}
		if err := r.Create(ctx, child); err != nil {
			return done, err
		}
	case !owned:
		return done, r.report(ctx, root, false, "NameConflict", "ConfigMap is owned by another resource")
	case child.DeletionTimestamp != nil:
		return reconcile.Result{RequeueAfter: 100 * time.Millisecond}, nil
	default:
		if current, ok := child.Data["message"]; !ok || current != message {
			before := child.DeepCopy()
			if child.Data == nil {
				child.Data = make(map[string]string)
			}
			child.Data["message"] = message
			if err := r.Patch(ctx, child, upstreamPatch(before)); err != nil {
				return done, err
			}
		}
	}
	if strings.HasPrefix(r.confirm, "metadata-") {
		// The message comes from the actual typed mutation response or live
		// GET. A metadata-only observation proves it only at this exact RV.
		cached, err := r.cachedChildMetadata(ctx, req)
		if err != nil {
			return done, err
		}
		got, present := child.Data["message"]
		if !present || got != message || child.DeletionTimestamp != nil || !metav1.IsControlledBy(child, root) ||
			cached == nil || cached.UID == "" || cached.UID != child.UID || cached.ResourceVersion == "" ||
			cached.ResourceVersion != child.ResourceVersion || cached.DeletionTimestamp != nil || !metav1.IsControlledBy(cached, root) {
			return reconcile.Result{RequeueAfter: 100 * time.Millisecond}, nil
		}
	} else if r.confirm != "" {
		cached, err := r.cachedChild(ctx, req)
		if err != nil {
			return done, err
		}
		if cached == nil || cached.DeletionTimestamp != nil || !metav1.IsControlledBy(cached, root) {
			return reconcile.Result{RequeueAfter: 100 * time.Millisecond}, nil
		}
		if got, ok := cached.Data["message"]; !ok || got != message {
			return reconcile.Result{RequeueAfter: 100 * time.Millisecond}, nil
		}
	}
	return done, r.report(ctx, root, true, "Reconciled", "ConfigMap is ready")
}

func (r *upstreamReconciler) cachedChildMetadata(ctx context.Context, req reconcile.Request) (*metav1.PartialObjectMetadata, error) {
	if r.confirm == "metadata-get" {
		obj := &metav1.PartialObjectMetadata{}
		obj.SetGroupVersionKind(core.SchemeGroupVersion.WithKind("ConfigMap"))
		if err := r.Get(ctx, req.NamespacedName, obj); err != nil {
			return nil, client.IgnoreNotFound(err)
		}
		return obj, nil
	}
	list := &metav1.PartialObjectMetadataList{}
	list.SetGroupVersionKind(core.SchemeGroupVersion.WithKind("ConfigMapList"))
	if err := r.List(ctx, list, client.InNamespace(req.Namespace)); err != nil {
		return nil, err
	}
	for i := range list.Items {
		if list.Items[i].Name == req.Name {
			return &list.Items[i], nil
		}
	}
	return nil, nil
}

func (r *upstreamReconciler) cachedChild(ctx context.Context, req reconcile.Request) (*core.ConfigMap, error) {
	switch strings.TrimPrefix(strings.TrimPrefix(r.confirm, "transform-"), "dynamic-") {
	case "get":
		obj := &core.ConfigMap{}
		if err := r.Get(ctx, req.NamespacedName, obj); err != nil {
			return nil, client.IgnoreNotFound(err)
		}
		return obj, nil
	case "list":
		var list core.ConfigMapList
		if err := r.List(ctx, &list, client.InNamespace(req.Namespace)); err != nil {
			return nil, err
		}
		for i := range list.Items {
			if list.Items[i].Name == req.Name {
				return &list.Items[i], nil
			}
		}
		return nil, nil
	default:
		return nil, fmt.Errorf("unknown cache confirmation %q", r.confirm)
	}
}

func (r *upstreamReconciler) report(ctx context.Context, root *unstructured.Unstructured, ready bool, reason, message string) error {
	status, _, err := unstructured.NestedMap(root.Object, "status")
	if err != nil {
		return err
	}
	if status == nil {
		status = make(map[string]any)
	}
	rows, _, err := unstructured.NestedSlice(status, "conditions")
	if err != nil {
		return err
	}
	// Only round-trip our condition through the typed Kubernetes helper.
	// Other condition owners keep their timestamps and fields verbatim.
	index := -1
	var ours []metav1.Condition
	for i, row := range rows {
		fields, ok := row.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid condition at index %d", i)
		}
		if fields["type"] == "Ready" {
			if index >= 0 {
				return fmt.Errorf("duplicate Ready condition")
			}
			var current metav1.Condition
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(fields, &current); err != nil {
				return err
			}
			ours, index = append(ours, current), i
		}
	}
	state := metav1.ConditionFalse
	if ready {
		state = metav1.ConditionTrue
	}
	generation := root.GetGeneration()
	changed := meta.SetStatusCondition(&ours, metav1.Condition{
		Type: "Ready", Status: state, ObservedGeneration: generation, Reason: reason, Message: message,
	})
	if !changed && status["ready"] == ready && status["reason"] == reason && status["observedGeneration"] == generation {
		return nil
	}
	if changed {
		fields, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&ours[0])
		if err != nil {
			return err
		}
		if index < 0 {
			rows = append(rows, fields)
		} else {
			row := rows[index].(map[string]any)
			if row["status"] == string(state) {
				fields["lastTransitionTime"] = row["lastTransitionTime"]
			}
			for k, v := range fields {
				row[k] = v
			}
		}
		status["conditions"] = rows
	}
	status["ready"], status["reason"], status["observedGeneration"] = ready, reason, generation
	before := root.DeepCopy()
	root.Object["status"] = status
	return client.IgnoreNotFound(r.Status().Patch(ctx, root, upstreamPatch(before)))
}
