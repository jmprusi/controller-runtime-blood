//go:build envtest

package integration

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Install documents exactly as written. Envtest has no kubelet, so launch
// the local executable with the Deployment's arguments and credentials.
func installSample(t *testing.T, admin client.Client, file string) []*unstructured.Unstructured {
	t.Helper()
	f, err := os.Open("../../examples/greeting/" + file)
	checkAPI(t, err)
	defer f.Close()
	decoder := yaml.NewYAMLOrJSONDecoder(f, 4096)
	var objects []*unstructured.Unstructured
	for {
		obj := &unstructured.Unstructured{}
		if err := decoder.Decode(obj); err == io.EOF {
			break
		} else {
			checkAPI(t, err)
		}
		if obj.GetKind() == "" {
			continue
		}
		checkAPI(t, admin.Create(t.Context(), obj, client.FieldValidation("Strict")))
		objects = append(objects, obj)
	}
	return objects
}

func TestKubernetesDeployment(t *testing.T) {
	cfg, _ := startControlPlane(t)
	admin, err := client.New(cfg, client.Options{})
	checkAPI(t, err)
	typed, err := kubernetes.NewForConfig(cfg)
	checkAPI(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const ns = "greeting-lab"
	const name = "greeting-worker"
	installed := installSample(t, admin, "deploy.yaml")
	if len(installed) != 5 {
		t.Fatalf("expected five deployment objects, got %d", len(installed))
	}
	deployment, err := typed.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
	checkAPI(t, err)
	spec := deployment.Spec.Template.Spec
	if *deployment.Spec.Replicas != 2 || spec.ServiceAccountName != name || len(spec.Containers) != 1 || spec.AutomountServiceAccountToken == nil || !*spec.AutomountServiceAccountToken {
		t.Fatal("expected a two replica deployment with the scoped service account")
	}
	c := scopedServiceAccount(t, cfg, typed, ns, spec.ServiceAccountName)
	scoped, err := kubernetes.NewForConfig(c.cfg)
	checkAPI(t, err)
	if _, err := scoped.CoreV1().Secrets(ns).List(ctx, metav1.ListOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("unexpected secret access: %v", err)
	}
	if _, err := scoped.CoordinationV1().Leases(ns).Get(ctx, "unrelated", metav1.GetOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("unexpected access to another Lease: %v", err)
	}
	container := spec.Containers[0]
	if container.Image != "localhost/greeting-operator:lab" || container.ImagePullPolicy != core.PullNever || len(container.Command) != 0 {
		t.Fatalf("unexpected image or entrypoint: %s %s %v", container.Image, container.ImagePullPolicy, container.Command)
	}
	if !slices.Contains(container.Args, "--leader-election-warmup") || !slices.Contains(container.Args, "--leader-election-release-on-cancel") {
		t.Fatal("the replica fixture must exercise warm standby and graceful handoff")
	}
	args := func(uid string) []string {
		t.Helper()
		var pairs []string
		for _, v := range container.Env {
			if v.ValueFrom == nil || v.ValueFrom.FieldRef == nil {
				t.Fatalf("expected fieldRef for %s", v.Name)
			}
			value := map[string]string{"metadata.namespace": ns, "metadata.uid": uid}[v.ValueFrom.FieldRef.FieldPath]
			if value == "" {
				t.Fatalf("unknown downward API field %s", v.ValueFrom.FieldRef.FieldPath)
			}
			pairs = append(pairs, "$("+v.Name+")", value)
		}
		expand := strings.NewReplacer(pairs...)
		var out []string
		for _, a := range container.Args {
			out = append(out, expand.Replace(a))
		}
		return out
	}
	samples := installSample(t, admin, "sample.yaml")
	if len(samples) != 1 {
		t.Fatal("expected exactly one sample Greeting")
	}
	sample := samples[0]
	message, ok, err := unstructured.NestedString(sample.Object, "spec", "message")
	checkAPI(t, err)
	if !ok || message == "" {
		t.Fatal("missing message")
	}
	first, second := "00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"
	start := func(uid string) *operatorRun {
		flags := args(uid)
		return startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.command(ctx, "greeting", flags...) }, nil)
	}
	a, b := start(first), start(second)
	defer a.stop(t)
	defer b.stop(t)
	get := metav1.GetOptions{}
	key := sample.GetName()
	var holder string
	var childUID types.UID
	awaitOperator(t, a, "manifest permissions, initial reconciliation, Lease and Event", func() (bool, string) {
		select {
		case <-b.done:
			t.Fatalf("replica stopped early: %v: %s", b.err, b.out.String())
		default:
		}
		lease, err := typed.CoordinationV1().Leases(ns).Get(ctx, name, get)
		if apierrors.IsNotFound(err) {
			return false, "waiting for leader"
		}
		checkAPI(t, err)
		if lease.Spec.HolderIdentity == nil || (*lease.Spec.HolderIdentity != first && *lease.Spec.HolderIdentity != second) {
			t.Fatalf("invalid holder: %v", lease)
		}
		root, err := c.greetings.Get(ctx, key, get)
		checkAPI(t, err)
		ready, _, _ := unstructured.NestedBool(root.Object, "status", "ready")
		conditions, _, _ := unstructured.NestedSlice(root.Object, "status", "conditions")
		if !ready || len(conditions) == 0 || len(root.GetFinalizers()) != 1 {
			return false, fmt.Sprint(root.Object["status"])
		}
		cm, err := typed.CoreV1().ConfigMaps(ns).Get(ctx, key, get)
		checkAPI(t, err)
		if cm.Data["message"] != message || len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].UID != root.GetUID() {
			t.Fatalf("invalid owned object: %v", cm)
		}
		events, err := typed.EventsV1().Events(ns).List(ctx, metav1.ListOptions{})
		checkAPI(t, err)
		for _, event := range events.Items {
			if event.Regarding.UID == root.GetUID() && event.ReportingInstance == *lease.Spec.HolderIdentity {
				holder, childUID = event.ReportingInstance, cm.UID
				return true, ""
			}
		}
		return false, "waiting for leader Event"
	})
	// Stop the elected replica while its peer is waiting. The manifest's
	// explicit release flag lets the peer take over before lease expiry.
	active, standby, next := a, b, second
	if holder == second {
		active, standby, next = b, a, first
	}
	active.stop(t)
	updated, err := c.greetings.Patch(ctx, key, types.MergePatchType,
		[]byte(`{"spec":{"message":"after handoff"}}`), metav1.PatchOptions{})
	checkAPI(t, err)
	awaitOperator(t, standby, "standby assumes leadership and repairs in place", func() (bool, string) {
		lease, err := typed.CoordinationV1().Leases(ns).Get(ctx, name, get)
		checkAPI(t, err)
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != next ||
			lease.Spec.LeaseTransitions == nil || *lease.Spec.LeaseTransitions != 1 {
			return false, fmt.Sprint(lease.Spec)
		}
		root, err := c.greetings.Get(ctx, key, get)
		checkAPI(t, err)
		gen, _, _ := unstructured.NestedInt64(root.Object, "status", "observedGeneration")
		cm, err := typed.CoreV1().ConfigMaps(ns).Get(ctx, key, get)
		checkAPI(t, err)
		return gen == updated.GetGeneration() && cm.UID == childUID && cm.Data["message"] == "after handoff",
			fmt.Sprintf("observed generation %d, child %s data %v", gen, cm.UID, cm.Data)
	})
	checkAPI(t, c.greetings.Delete(ctx, key, metav1.DeleteOptions{}))
	awaitOperator(t, standby, "delete and finalizer release", func() (bool, string) {
		_, rootErr := c.greetings.Get(ctx, key, get)
		_, childErr := typed.CoreV1().ConfigMaps(ns).Get(ctx, key, get)
		return apierrors.IsNotFound(rootErr) && apierrors.IsNotFound(childErr), fmt.Sprintf("root %v, child %v", rootErr, childErr)
	})
	standby.stop(t)
	finalLease, err := typed.CoordinationV1().Leases(ns).Get(ctx, name, get)
	checkAPI(t, err)
	if finalLease.Spec.HolderIdentity == nil || *finalLease.Spec.HolderIdentity != "" {
		t.Fatal("last leader failed to release the deployment Lease")
	}
}
