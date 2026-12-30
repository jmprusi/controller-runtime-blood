//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Grant the service account read/write access in exactly two namespaces.
func pairedNamespaces(t *testing.T, cfg *rest.Config, suffix string) (*testCluster, *testCluster) {
	t.Helper()
	left := provisionOperator(t, cfg, "alpha"+suffix)
	right := provisionOperator(t, cfg, "beta"+suffix)
	ctx := t.Context()
	create := metav1.CreateOptions{}
	subject := rbac.Subject{Kind: "ServiceAccount", Name: "greeting-worker", Namespace: left.ns}
	access := left.admin.RbacV1()
	_, err := access.RoleBindings(right.ns).Create(ctx, &rbac.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "second-scope", Namespace: right.ns},
		RoleRef:    rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: "greeting-worker"},
		Subjects:   []rbac.Subject{subject},
	}, create)
	checkAPI(t, err)
	reader, err := kubernetes.NewForConfig(left.cfg)
	checkAPI(t, err)
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = reader.CoreV1().ConfigMaps(right.ns).List(ctx, metav1.ListOptions{})
		if !apierrors.IsForbidden(err) || time.Now().After(deadline) {
			checkAPI(t, err)
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	return left, right
}

// A wildcard needs list/watch across namespaces. Keep object-level writes
// restricted to the two namespaces populated by this disposable fixture.
func watchAcrossNamespaces(t *testing.T, cfg *rest.Config) (*testCluster, *testCluster) {
	t.Helper()
	left, right := pairedNamespaces(t, cfg, "")
	ctx := t.Context()
	create := metav1.CreateOptions{}
	subject := rbac.Subject{Kind: "ServiceAccount", Name: "greeting-worker", Namespace: left.ns}
	access := left.admin.RbacV1()
	meta := metav1.ObjectMeta{Name: "watch-greeting"}
	_, err := access.ClusterRoles().Create(ctx, &rbac.ClusterRole{
		ObjectMeta: meta, Rules: []rbac.PolicyRule{
			{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"list", "watch"}},
			{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch"}},
		},
	}, create)
	checkAPI(t, err)
	_, err = access.ClusterRoleBindings().Create(ctx, &rbac.ClusterRoleBinding{
		ObjectMeta: meta, RoleRef: rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "ClusterRole", Name: meta.Name}, Subjects: []rbac.Subject{subject},
	}, create)
	checkAPI(t, err)
	reader, err := kubernetes.NewForConfig(left.cfg)
	checkAPI(t, err)
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = reader.CoreV1().ConfigMaps("").List(ctx, metav1.ListOptions{})
		if !apierrors.IsForbidden(err) || time.Now().After(deadline) {
			checkAPI(t, err)
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if _, err := reader.CoreV1().ConfigMaps("default").Get(ctx, "unrelated", metav1.GetOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("all-namespace list/watch unexpectedly granted single-object reads: %v", err)
	}
	return left, right
}

func TestKubernetesAllNamespaces(t *testing.T) {
	for _, binary := range []string{"reference", "greeting"} {
		t.Run(binary, func(t *testing.T) {
			cfg, _ := startControlPlane(t)
			left, right := watchAcrossNamespaces(t, cfg)
			checkPairedNamespaces(t, binary, "*", left, right)
		})
	}
}

// There is no ClusterRoleBinding. A collection request across all namespaces
// or an attempt to silently widen either the root or the child scope fails.
func TestKubernetesSelectedNamespaces(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			left, right := pairedNamespaces(t, cfg, "-"+binary)
			reader, err := kubernetes.NewForConfig(left.cfg)
			checkAPI(t, err)
			dyn, err := dynamic.NewForConfig(left.cfg)
			checkAPI(t, err)
			roots := dyn.Resource(schema.GroupVersionResource{Group: "lab.example", Version: "v1", Resource: "greetings"})
			for _, ns := range []string{"", "default"} {
				if _, err := reader.CoreV1().ConfigMaps(ns).List(t.Context(), metav1.ListOptions{}); !apierrors.IsForbidden(err) {
					t.Fatalf("unexpected ConfigMap list access in %q: %v", ns, err)
				}
				if _, err := roots.Namespace(ns).List(t.Context(), metav1.ListOptions{}); !apierrors.IsForbidden(err) {
					t.Fatalf("unexpected Greeting list access in %q: %v", ns, err)
				}
			}
			checkPairedNamespaces(t, binary, right.ns+"+"+left.ns, left, right)
		})
	}
}

func checkPairedNamespaces(t *testing.T, binary, scope string, left, right *testCluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	const name = "same-name"
	create := metav1.CreateOptions{}
	get := metav1.GetOptions{}
	configs := right.admin.CoreV1().ConfigMaps(right.ns)
	foreign, err := configs.Create(ctx, &core.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: right.ns}, Data: map[string]string{"message": "foreign"},
	}, create)
	checkAPI(t, err)
	owners := map[string]*unstructured.Unstructured{}
	for _, c := range []*testCluster{left, right} {
		root, err := c.greetings.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "lab.example/v1", "kind": "Greeting",
			"metadata": map[string]any{"name": name, "namespace": c.ns},
			"spec":     map[string]any{"message": c.ns},
		}}, create)
		checkAPI(t, err)
		owners[c.ns] = root
	}
	var upstream func(context.Context) error
	if binary == "upstream" {
		upstream = func(ctx context.Context) error { return left.runUpstreamScoped(ctx, right.ns, left.ns) }
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		args := []string{"kubeconfig", scope, "--watch", "--conditions", "--workers=4", "--retry-base-ms=20"}
		if binary != "greeting" {
			args = append([]string{"operator"}, args...)
		}
		return left.configured(ctx, binary, args...)
	}, upstream)
	defer run.stop(t)
	verify := func(c *testCluster, conflict bool) *core.ConfigMap {
		t.Helper()
		var child *core.ConfigMap
		awaitOperator(t, run, "reconcile "+c.ns, func() (bool, string) {
			root, err := c.greetings.Get(ctx, name, get)
			checkAPI(t, err)
			child, err = c.admin.CoreV1().ConfigMaps(c.ns).Get(ctx, name, get)
			if apierrors.IsNotFound(err) {
				return false, "child not created"
			}
			checkAPI(t, err)
			reason, _, _ := unstructured.NestedString(root.Object, "status", "reason")
			ready, _, _ := unstructured.NestedBool(root.Object, "status", "ready")
			if root.GetUID() != owners[c.ns].GetUID() {
				t.Fatal("root replaced")
			}
			if conflict {
				if child.UID != foreign.UID || child.ResourceVersion != foreign.ResourceVersion || child.Data["message"] != "foreign" {
					t.Fatal("operator changed a foreign ConfigMap")
				}
				return !ready && reason == "NameConflict", fmt.Sprintf("status %v", root.Object["status"])
			}
			return ready && reason == "Reconciled" && metav1.IsControlledBy(child, root) && child.Data["message"] == c.ns,
				fmt.Sprintf("status=%v child=%v", root.Object["status"], child.Data)
		})
		return child
	}
	initial := verify(left, false)
	verify(right, true)
	checkAPI(t, configs.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &foreign.UID}}))
	next := verify(right, false)
	if next.UID == foreign.UID {
		t.Fatal("foreign child was adopted")
	}
	if current := verify(left, false); current.UID != initial.UID || current.ResourceVersion != initial.ResourceVersion {
		t.Fatal("a change in beta mutated the same name in alpha")
	}
	leftUID := owners[left.ns].GetUID()
	checkAPI(t, left.greetings.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &leftUID}}))
	awaitOperator(t, run, "cleanup only alpha", func() (bool, string) {
		_, err := left.greetings.Get(ctx, name, get)
		_, childErr := left.admin.CoreV1().ConfigMaps(left.ns).Get(ctx, name, get)
		return apierrors.IsNotFound(err) && apierrors.IsNotFound(childErr), fmt.Sprintf("root=%v child=%v", err, childErr)
	})
	if current := verify(right, false); current.UID != next.UID || current.ResourceVersion != next.ResourceVersion {
		t.Fatal("alpha cleanup affected beta")
	}
}
