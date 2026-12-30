//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"fmt"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	upstreamRolloutLabel      = "reload.lab.example/enabled"
	upstreamRolloutAnnotation = "reload.lab.example/configmaps"
	configMapReferenceIndex   = "podTemplate.configMaps"
)

type rolloutWorkload struct {
	name string
	root client.Object
	list client.ObjectList
}

// Three independent queues share the manager's ConfigMap metadata cache.
// Only the test's scoped credentials are available, including for writes.
func (c *testCluster) runUpstreamRollout(ctx context.Context) error {
	workloads := []rolloutWorkload{
		{"deployments", &apps.Deployment{}, &apps.DeploymentList{}},
		{"daemonsets", &apps.DaemonSet{}, &apps.DaemonSetList{}},
		{"statefulsets", &apps.StatefulSet{}, &apps.StatefulSetList{}},
	}
	selected := labels.SelectorFromSet(labels.Set{upstreamRolloutLabel: "true"})
	filters := make(map[client.Object]cache.ByObject)
	for _, workload := range workloads {
		filters[workload.root] = cache.ByObject{Label: selected}
	}
	mgr, err := manager.New(c.cfg, manager.Options{
		Cache: cache.Options{
			DefaultNamespaces:           map[string]cache.Config{c.ns: {}},
			ByObject:                    filters,
			ReaderFailOnMissingInformer: true,
		},
		Metrics:                metrics.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
	})
	if err != nil {
		return fmt.Errorf("create rollout manager: %w", err)
	}

	// A mapping callback cannot return an error to controller-runtime. Report
	// failed index lookups to the test instead of silently dropping an event.
	run, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	repeated := true
	for _, workload := range workloads {
		if err := mgr.GetFieldIndexer().IndexField(run, workload.root, configMapReferenceIndex, rolloutReferences); err != nil {
			return fmt.Errorf("index %s ConfigMap references: %w", workload.name, err)
		}
		r := &upstreamRollout{rolloutWorkload: workload, reader: mgr.GetCache(), writer: mgr.GetClient(), stop: stop}
		err := builder.ControllerManagedBy(mgr).
			Named("rollout-"+workload.name).
			For(workload.root).
			WatchesMetadata(&core.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(r.affected)).
			WithOptions(controller.Options{MaxConcurrentReconciles: 2, SkipNameValidation: &repeated}).
			Complete(r)
		if err != nil {
			return fmt.Errorf("build %s controller: %w", workload.name, err)
		}
	}
	err = mgr.Start(run)
	if ctx.Err() == nil && context.Cause(run) != nil {
		return context.Cause(run)
	}
	return err
}

type upstreamRollout struct {
	rolloutWorkload
	reader client.Reader
	writer client.Writer
	stop   context.CancelCauseFunc
}

func (r *upstreamRollout) affected(ctx context.Context, cm client.Object) []reconcile.Request {
	list := r.list.DeepCopyObject().(client.ObjectList)
	err := r.reader.List(ctx, list, client.InNamespace(cm.GetNamespace()), client.MatchingFields{configMapReferenceIndex: cm.GetName()})
	var requests []reconcile.Request
	if err == nil {
		err = meta.EachListItem(list, func(item runtime.Object) error {
			key := client.ObjectKeyFromObject(item.(client.Object))
			requests = append(requests, reconcile.Request{NamespacedName: key})
			return nil
		})
	}
	if err != nil {
		r.stop(fmt.Errorf("map ConfigMap %s to %s: %w", client.ObjectKeyFromObject(cm), r.name, err))
		return nil
	}
	return requests
}

func rolloutPodTemplate(obj client.Object) *core.PodTemplateSpec {
	switch workload := obj.(type) {
	case *apps.Deployment:
		return &workload.Spec.Template
	case *apps.DaemonSet:
		return &workload.Spec.Template
	case *apps.StatefulSet:
		return &workload.Spec.Template
	default:
		panic(fmt.Sprintf("unregistered workload %T", obj))
	}
}

// Use the typed PodSpec for both the reverse index and the current desired
// annotation. A Secret with the same name must not count as a ConfigMap.
func rolloutReferences(obj client.Object) []string {
	pod := &rolloutPodTemplate(obj).Spec
	names := sets.New[string]()
	for _, volume := range pod.Volumes {
		if volume.ConfigMap != nil {
			names.Insert(volume.ConfigMap.Name)
		}
		if volume.Projected != nil {
			for _, source := range volume.Projected.Sources {
				if source.ConfigMap != nil {
					names.Insert(source.ConfigMap.Name)
				}
			}
		}
	}
	for _, containers := range [][]core.Container{pod.Containers, pod.InitContainers} {
		for _, container := range containers {
			for _, env := range container.EnvFrom {
				if env.ConfigMapRef != nil {
					names.Insert(env.ConfigMapRef.Name)
				}
			}
			for _, env := range container.Env {
				if env.ValueFrom != nil && env.ValueFrom.ConfigMapKeyRef != nil {
					names.Insert(env.ValueFrom.ConfigMapKeyRef.Name)
				}
			}
		}
	}
	names.Delete("")
	return sets.List(names)
}

func (r *upstreamRollout) desired(ctx context.Context, ns string, names []string) (string, error) {
	type revision struct {
		UID             string `json:"uid"`
		ResourceVersion string `json:"resourceVersion"`
	}
	values := make(map[string]*revision, len(names))
	for _, name := range names {
		// Read the same informer used by WatchesMetadata. Requesting a full
		// ConfigMap here would require another informer or a forbidden GET.
		cm := &metav1.PartialObjectMetadata{}
		cm.SetGroupVersionKind(core.SchemeGroupVersion.WithKind("ConfigMap"))
		key := client.ObjectKey{Namespace: ns, Name: name}
		err := r.reader.Get(ctx, key, cm)
		switch {
		case apierrors.IsNotFound(err):
			values[name] = nil
		case err != nil:
			return "", fmt.Errorf("read ConfigMap %s metadata: %w", key, err)
		case cm.UID == "" || cm.ResourceVersion == "":
			return "", fmt.Errorf("ConfigMap %s has incomplete metadata", key)
		default:
			values[name] = &revision{string(cm.UID), cm.ResourceVersion}
		}
	}
	// encoding/json emits map keys in sorted order.
	data, err := json.Marshal(values)
	return string(data), err
}

func (r *upstreamRollout) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var done reconcile.Result
	obj := r.root.DeepCopyObject().(client.Object)
	if err := r.reader.Get(ctx, req.NamespacedName, obj); err != nil {
		if !apierrors.IsNotFound(err) {
			r.stop(fmt.Errorf("read %s %s: %w", r.name, req, err))
		}
		return done, client.IgnoreNotFound(err)
	}
	if obj.GetDeletionTimestamp() != nil || obj.GetUID() == "" || obj.GetLabels()[upstreamRolloutLabel] != "true" {
		return done, nil
	}
	names := rolloutReferences(obj)
	template := rolloutPodTemplate(obj)
	current, present := template.Annotations[upstreamRolloutAnnotation]
	before := obj.DeepCopyObject().(client.Object)
	if len(names) == 0 {
		if !present {
			return done, nil
		}
		delete(template.Annotations, upstreamRolloutAnnotation)
	} else {
		want, err := r.desired(ctx, req.Namespace, names)
		if err != nil {
			r.stop(fmt.Errorf("compute %s %s rollout: %w", r.name, req, err))
			return done, err
		}
		if current == want {
			return done, nil
		}
		if template.Annotations == nil {
			template.Annotations = make(map[string]string)
		}
		template.Annotations[upstreamRolloutAnnotation] = want
	}
	err := client.IgnoreNotFound(r.writer.Patch(ctx, obj, upstreamPatch(before)))
	if err != nil && !apierrors.IsConflict(err) {
		r.stop(fmt.Errorf("patch %s %s: %w", r.name, req, err))
	}
	return done, err
}
