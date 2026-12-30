//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/logr"
	auth "k8s.io/api/authentication/v1"
	authorization "k8s.io/api/authorization/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
)

func init() {
	// Set the global logger before any upstream manager starts. Keep
	// warning and error diagnostics even in a long-running suite.
	handler := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})
	ctrllog.SetLogger(logr.FromSlogHandler(handler))
}

// Always create an isolated control plane, even if the caller has a
// kubeconfig, USE_EXISTING_CLUSTER, or envtest binary overrides configured.
func startControlPlane(t *testing.T) (*rest.Config, envtest.WebhookInstallOptions) {
	t.Helper()
	return startControlPlaneWithFlags(t, nil)
}

func startControlPlaneWithFlags(t *testing.T, flags map[string]string) (*rest.Config, envtest.WebhookInstallOptions) {
	t.Helper()
	cfg, env := startDisposableAPI(t, flags)
	return cfg, env.WebhookInstallOptions
}

func startDisposableAPI(t *testing.T, flags map[string]string) (*rest.Config, *envtest.Environment) {
	t.Helper()
	assets, err := filepath.Abs("../../.tools/envtest-1.37.0")
	if err != nil {
		t.Fatal(err)
	}
	existing := false
	env := &envtest.Environment{
		UseExistingCluster:    &existing,
		WebhookInstallOptions: envtest.WebhookInstallOptions{LocalServingHost: "127.0.0.1"},
		CRDDirectoryPaths:     []string{"../../examples/greeting/greeting.yaml"},
		ErrorIfCRDPathMissing: true,
		ControlPlane: envtest.ControlPlane{
			APIServer:   &envtest.APIServer{Path: filepath.Join(assets, "kube-apiserver")},
			Etcd:        &envtest.Etcd{Path: filepath.Join(assets, "etcd")},
			KubectlPath: filepath.Join(assets, "kubectl"),
		},
	}
	for name, value := range flags {
		env.ControlPlane.GetAPIServer().Configure().Set(name, value)
	}
	cfg, err := env.Start()
	if err != nil {
		_ = env.Stop()
		t.Fatalf("start disposable control plane (run make setup-envtest): %v", err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Errorf("stop control plane: %v", err)
		}
	})
	endpoint, err := url.Parse(cfg.Host)
	if err != nil || endpoint.Scheme != "https" || !net.ParseIP(endpoint.Hostname()).IsLoopback() {
		t.Fatal("envtest did not provide a loopback HTTPS endpoint")
	}
	return cfg, env
}

// WaitForCRDs, when called directly, uses the timeouts exactly as given.
// Allow newly served versions to propagate to the discovery endpoints.
func waitForCRD(t *testing.T, cfg *rest.Config, crd *ext.CustomResourceDefinition) {
	t.Helper()
	opts := envtest.CRDInstallOptions{MaxTime: 10 * time.Second, PollInterval: 50 * time.Millisecond}
	checkAPI(t, envtest.WaitForCRDs(cfg, []*ext.CustomResourceDefinition{crd}, opts))
}

type testCluster struct {
	ns, dir   string
	env       []string
	cfg       *rest.Config // scoped to the operator, never the administrator
	admin     *kubernetes.Clientset
	greetings dynamic.ResourceInterface
}

// Both user certificates and service accounts exercise the same role.
// The ephemeral administrator configuration stays in the test harness.
func greetingPermissions() []rbac.PolicyRule {
	return []rbac.PolicyRule{
		{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"get", "list", "watch", "patch"}},
		{APIGroups: []string{"lab.example"}, Resources: []string{"greetings/status"}, Verbs: []string{"get", "patch"}},
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch", "create", "patch", "delete"}},
	}
}

func provisionOperator(t *testing.T, cfg *rest.Config, ns string, extra ...rbac.PolicyRule) *testCluster {
	t.Helper()
	return provisionScopedOperator(t, cfg, ns, append(greetingPermissions(), extra...))
}

func provisionScopedOperator(t *testing.T, cfg *rest.Config, ns string, rules []rbac.PolicyRule) *testCluster {
	t.Helper()
	c := createScopedOperator(t, cfg, ns, rules)
	c.awaitScopedPermissions(t)
	return c
}

// Callers choose a permission to probe before starting their controller.
func createScopedOperator(t *testing.T, cfg *rest.Config, ns string, rules []rbac.PolicyRule) *testCluster {
	t.Helper()
	ctx := t.Context()
	admin, err := kubernetes.NewForConfig(cfg)
	checkAPI(t, err)
	create := metav1.CreateOptions{}
	_, err = admin.CoreV1().Namespaces().Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, create)
	checkAPI(t, err)
	const name = "greeting-worker"
	meta := metav1.ObjectMeta{Name: name, Namespace: ns}
	_, err = admin.CoreV1().ServiceAccounts(ns).Create(ctx, &core.ServiceAccount{ObjectMeta: meta}, create)
	checkAPI(t, err)
	_, err = admin.RbacV1().Roles(ns).Create(ctx, &rbac.Role{ObjectMeta: meta, Rules: rules}, create)
	checkAPI(t, err)
	_, err = admin.RbacV1().RoleBindings(ns).Create(ctx, &rbac.RoleBinding{
		ObjectMeta: meta, RoleRef: rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: name},
		Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: name, Namespace: ns}},
	}, create)
	checkAPI(t, err)
	return issueScopedServiceAccount(t, cfg, admin, ns, name)
}

// Bind the exact service account created by the test or a deployment
// manifest. Never use administrator credentials in the tested process.
func scopedServiceAccount(t *testing.T, cfg *rest.Config, admin *kubernetes.Clientset, ns, name string) *testCluster {
	t.Helper()
	c := issueScopedServiceAccount(t, cfg, admin, ns, name)
	c.awaitScopedPermissions(t)
	return c
}

func issueScopedServiceAccount(t *testing.T, cfg *rest.Config, admin *kubernetes.Clientset, ns, name string) *testCluster {
	t.Helper()
	ctx := t.Context()
	dyn, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	create := metav1.CreateOptions{}
	expiry := int64(600)
	token, err := admin.CoreV1().ServiceAccounts(ns).CreateToken(ctx, name, &auth.TokenRequest{Spec: auth.TokenRequestSpec{ExpirationSeconds: &expiry}}, create)
	checkAPI(t, err)
	dir := t.TempDir()
	checkAPI(t, os.WriteFile(filepath.Join(dir, "ca.crt"), cfg.CAData, 0600))
	checkAPI(t, os.WriteFile(filepath.Join(dir, "token"), []byte(token.Status.Token), 0600))
	config := fmt.Sprintf(`apiVersion: v1
kind: Config
current-context: local
clusters:
- name: fixture
  cluster:
    server: %q
    certificate-authority: ca.crt
contexts:
- name: local
  context:
    cluster: fixture
    user: operator
users:
- name: operator
  user:
    tokenFile: token
`, cfg.Host)
	checkAPI(t, os.WriteFile(filepath.Join(dir, "operator.yaml"), []byte(config), 0600))
	host, err := url.Parse(cfg.Host)
	checkAPI(t, err)
	c := &testCluster{ns: ns, dir: dir, admin: admin,
		greetings: dyn.Resource(schema.GroupVersionResource{Group: "lab.example", Version: "v1", Resource: "greetings"}).Namespace(ns),
		env:       []string{"PATH=", "KUBERNETES_SERVICE_HOST=" + host.Hostname(), "KUBERNETES_SERVICE_PORT=" + host.Port()}}
	// Allow the RBAC watch to observe the new role binding.
	c.cfg = &rest.Config{Host: cfg.Host, TLSClientConfig: rest.TLSClientConfig{CAData: cfg.CAData}, BearerToken: token.Status.Token}
	return c
}

func (c *testCluster) awaitScopedPermissions(t *testing.T) {
	t.Helper()
	c.awaitConfigMapAccess(t, "watch", "")
}

func (c *testCluster) awaitConfigMapAccess(t *testing.T, verb, name string) {
	t.Helper()
	c.awaitNamespacedAccess(t, "", "configmaps", verb, name)
}

func (c *testCluster) awaitNamespacedAccess(t *testing.T, group, resource, verb, name string) {
	t.Helper()
	ctx := t.Context()
	reader, err := kubernetes.NewForConfig(c.cfg)
	checkAPI(t, err)
	// Some controllers can only get a named object, others can only watch.
	deadline := time.Now().Add(5 * time.Second)
	for {
		review, err := reader.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authorization.SelfSubjectAccessReview{
			Spec: authorization.SelfSubjectAccessReviewSpec{ResourceAttributes: &authorization.ResourceAttributes{
				Namespace: c.ns, Group: group, Resource: resource, Verb: verb, Name: name,
			}},
		}, metav1.CreateOptions{})
		checkAPI(t, err)
		if review.Status.Allowed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s/%s %s permission did not propagate: %+v", group, resource, verb, review.Status)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if _, err := reader.CoreV1().ConfigMaps("default").List(ctx, metav1.ListOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("cross-namespace read should be forbidden, got %v", err)
	}
}

func (c *testCluster) command(ctx context.Context, binary string, args ...string) *exec.Cmd {
	args = append(args, "--service-account-dir="+c.dir)
	cmd := exec.CommandContext(ctx, "../../.build/"+binary, args...)
	cmd.Env = c.env
	return cmd
}

// Exercise the second credential mode with a disposable tokenFile.
// Neither the default home directory nor ambient KUBECONFIG is consulted.
func (c *testCluster) configured(ctx context.Context, binary string, args ...string) *exec.Cmd {
	args = append(args, "--kubeconfig="+filepath.Join(c.dir, "operator.yaml"))
	cmd := exec.CommandContext(ctx, "../../.build/"+binary, args...)
	cmd.Env = []string{"PATH=", "HOME=" + c.dir, "KUBECONFIG=" + filepath.Join(c.dir, "unused")}
	return cmd
}

func (c *testCluster) testClient(t *testing.T, binary string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := c.command(ctx, binary, "client", "in-cluster", "list", "v1", "ConfigMap", "--namespace="+c.ns)
	out, err := cmd.CombinedOutput()
	var response core.ConfigMapList
	if err != nil || json.Unmarshal(out, &response) != nil || response.Kind != "ConfigMapList" {
		t.Fatalf("authenticated list: %v %s", err, out)
	}
	cmd = c.command(ctx, binary, "client", "in-cluster", "list", "v1", "ConfigMap", "--namespace=default")
	if out, err := cmd.CombinedOutput(); err == nil || !bytes.Contains(out, []byte("403")) {
		t.Fatalf("expected a 403 from another namespace, got %v %s", err, out)
	}
	cmd = c.configured(ctx, binary, "client", "kubeconfig", "list", "v1", "ConfigMap", "--namespace="+c.ns, "--context=local")
	out, err = cmd.CombinedOutput()
	response = core.ConfigMapList{}
	if err != nil || json.Unmarshal(out, &response) != nil || response.Kind != "ConfigMapList" {
		t.Fatalf("kubeconfig authenticated list: %v %s", err, out)
	}
	cmd = c.configured(ctx, binary, "client", "kubeconfig", "list", "v1", "ConfigMap", "--namespace=default")
	if out, err := cmd.CombinedOutput(); err == nil || !bytes.Contains(out, []byte("403")) {
		t.Fatalf("kubeconfig should only grant the operator namespace, got %v %s", err, out)
	}
}

func TestKubernetes(t *testing.T) {
	cfg, _ := startControlPlane(t)
	t.Run("upstream", func(t *testing.T) {
		c := provisionOperator(t, cfg, "test-upstream")
		c.testOperator(t, "upstream", c.runUpstream)
	})
	for _, binary := range []string{"reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			c := provisionOperator(t, cfg, "test-"+binary)
			if binary != "greeting" {
				c.testClient(t, binary)
				writes := provisionOperator(t, cfg, "writes-"+binary,
					rbac.PolicyRule{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"deletecollection"}},
					rbac.PolicyRule{APIGroups: []string{"apps"}, Resources: []string{"deployments/scale"}, Verbs: []string{"get", "patch"}},
				)
				writes.testWrites(t, binary)
				t.Run("mixed", func(t *testing.T) {
					provisionOperator(t, cfg, "mixed-"+binary).testMixed(t, binary)
				})
			}
			c.testOperator(t, binary, nil)
		})
	}
}

func (c *testCluster) testOperator(t *testing.T, binary string, upstream func(context.Context) error, flags ...string) {
	t.Helper()
	c.exerciseOperator(t, binary, upstream, "in-cluster", c.command, flags...)
}

func (c *testCluster) exerciseOperator(t *testing.T, binary string, upstream func(context.Context) error, endpoint string,
	command func(context.Context, string, ...string) *exec.Cmd, flags ...string) {
	t.Helper()
	c.exerciseOperatorWithHook(t, binary, upstream, endpoint, command, nil, flags...)
}

func (c *testCluster) exerciseOperatorWithHook(t *testing.T, binary string, upstream func(context.Context) error, endpoint string,
	command func(context.Context, string, ...string) *exec.Cmd, afterInitial func(), flags ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	const (
		name    = "hello"
		key     = "lab.example/greeting"
		protect = "external.example/keep"
		message = "café 🌎\n\"from kubernetes\""
	)
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	get := metav1.GetOptions{}
	root := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "lab.example/v1", "kind": "Greeting",
		"metadata": map[string]any{"name": name, "namespace": c.ns},
		"spec":     map[string]any{"message": message},
	}}
	root.SetFinalizers([]string{protect})
	root, err := c.greetings.Create(ctx, root, metav1.CreateOptions{})
	checkAPI(t, err)
	rootUID := root.GetUID()
	other := map[string]any{
		"type": "External", "status": "Unknown", "reason": "Watching", "message": "Owned by another operator",
		"lastTransitionTime": "2025-01-02T03:04:05Z",
	}
	checkAPI(t, unstructured.SetNestedSlice(root.Object, []any{other}, "status", "conditions"))
	_, err = c.greetings.UpdateStatus(ctx, root, metav1.UpdateOptions{})
	checkAPI(t, err)
	args := []string{endpoint, c.ns, "--watch", "--workers=4", "--retry-base-ms=20", "--max-attempts=6", "--conditions", "--refresh-discovery"}
	args = append(args, flags...)
	if binary != "greeting" {
		args = append([]string{"operator"}, args...)
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return command(ctx, binary, args...) }, upstream)
	defer run.stop(t)
	await := func(phase string, ready func() (bool, string)) {
		t.Helper()
		awaitOperator(t, run, phase, ready)
	}
	var child *core.ConfigMap
	var lastTransition string
	converge := func(phase, want string, gen int64) {
		t.Helper()
		await(phase, func() (bool, string) {
			root, err = c.greetings.Get(ctx, name, get)
			checkAPI(t, err)
			ready, _, _ := unstructured.NestedBool(root.Object, "status", "ready")
			reason, _, _ := unstructured.NestedString(root.Object, "status", "reason")
			observed, _, _ := unstructured.NestedInt64(root.Object, "status", "observedGeneration")
			child, err = configs.Get(ctx, name, get)
			if apierrors.IsNotFound(err) {
				return false, fmt.Sprintf("missing child, status=%v", root.Object["status"])
			}
			checkAPI(t, err)
			ok := root.GetUID() == rootUID && root.GetGeneration() == gen && observed == gen && ready && reason == "Reconciled" &&
				slices.Contains(root.GetFinalizers(), key) && slices.Contains(root.GetFinalizers(), protect) &&
				metav1.IsControlledBy(child, root) && child.Data["message"] == want
			if ok {
				conditions, _, err := unstructured.NestedSlice(root.Object, "status", "conditions")
				checkAPI(t, err)
				if len(conditions) != 2 || !maps.Equal(conditions[0].(map[string]any), other) {
					t.Fatalf("lost external condition: %v", conditions)
				}
				current := conditions[1].(map[string]any)
				stamp, _ := current["lastTransitionTime"].(string)
				if _, err := time.Parse(time.RFC3339Nano, stamp); err != nil ||
					current["type"] != "Ready" || current["status"] != "True" ||
					current["observedGeneration"] != gen || current["reason"] != "Reconciled" ||
					current["message"] != "ConfigMap is ready" || lastTransition != "" && lastTransition != stamp {
					t.Fatalf("invalid Ready condition: %v, previous transition %q", current, lastTransition)
				}
				lastTransition = stamp
			}
			return ok, fmt.Sprintf("root=%v child=%s data=%v", root.Object, child.UID, child.Data)
		})
	}
	converge("initial reconcile", message, 1)
	if afterInitial != nil {
		afterInitial()
	}
	child.Data["message"] = "external drift"
	child.Data["unrelated"] = "preserve"
	_, err = configs.Update(ctx, child, metav1.UpdateOptions{})
	checkAPI(t, err)
	converge("repair child from a watch", message, 1)
	if child.Data["unrelated"] != "preserve" {
		t.Fatal("child repair overwrote unrelated data")
	}
	checkAPI(t, unstructured.SetNestedField(root.Object, "second generation", "spec", "message"))
	_, err = c.greetings.Update(ctx, root, metav1.UpdateOptions{})
	checkAPI(t, err)
	converge("new root generation", "second generation", 2)
	uid := child.UID
	checkAPI(t, configs.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}))
	converge("recreate after deletion", "second generation", 2)
	if child.UID == uid {
		t.Fatal("expected a replacement ConfigMap")
	}
	checkAPI(t, c.greetings.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &rootUID}}))
	await("delete owned child and release our finalizer", func() (bool, string) {
		root, err = c.greetings.Get(ctx, name, get)
		checkAPI(t, err)
		_, err = configs.Get(ctx, name, get)
		return root.GetDeletionTimestamp() != nil && slices.Equal(root.GetFinalizers(), []string{protect}) && apierrors.IsNotFound(err),
			fmt.Sprintf("finalizers=%v child=%v", root.GetFinalizers(), err)
	})
	root.SetFinalizers(nil)
	_, err = c.greetings.Update(ctx, root, metav1.UpdateOptions{})
	checkAPI(t, err)
	await("finish root deletion", func() (bool, string) {
		_, err := c.greetings.Get(ctx, name, get)
		return apierrors.IsNotFound(err), fmt.Sprint(err)
	})
}
