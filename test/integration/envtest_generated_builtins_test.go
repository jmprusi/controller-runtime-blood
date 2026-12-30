//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	appsapply "k8s.io/client-go/applyconfigurations/apps/v1"
	coreapply "k8s.io/client-go/applyconfigurations/core/v1"
	metaapply "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Use the generated Go apply-configuration builders as an independent
// oracle for nested intent, maps, the explicit replica count of zero and
// defaults returned by the API server. No Pod needs to run.
func upstreamGeneratedBuiltins(t *testing.T, ctx context.Context, c *testCluster) {
	t.Helper()
	api, err := client.New(c.cfg, client.Options{})
	checkAPI(t, err)
	owner := client.FieldOwner("model-writer")
	cm := coreapply.ConfigMap("settings", c.ns).WithData(map[string]string{"region": "west", "empty": ""})
	checkAPI(t, api.Apply(ctx, cm, owner))
	labels := map[string]string{"app": "demo"}
	container := coreapply.Container().WithName("operator").WithImage("example.invalid/operator:v1")
	template := coreapply.PodTemplateSpec().WithLabels(labels).WithSpec(coreapply.PodSpec().WithContainers(container))
	spec := appsapply.DeploymentSpec().WithReplicas(0).WithSelector(metaapply.LabelSelector().WithMatchLabels(labels)).WithTemplate(template)
	deployment := appsapply.Deployment("demo", c.ns).WithSpec(spec)
	checkAPI(t, api.Apply(ctx, deployment, owner))
	var list apps.DeploymentList
	checkAPI(t, api.List(ctx, &list, client.InNamespace(c.ns)))
	if len(list.Items) != 1 || list.Items[0].Name != "demo" || list.Items[0].Spec.Replicas == nil || *list.Items[0].Spec.Replicas != 0 ||
		list.Items[0].Spec.Strategy.Type != apps.RollingUpdateDeploymentStrategyType || list.Items[0].Spec.Template.Spec.Containers[0].ImagePullPolicy != core.PullIfNotPresent {
		t.Fatal("missing nested defaults or explicit zero")
	}
}

func servedBindingInput(t *testing.T, cfg *rest.Config, key, dir string) string {
	t.Helper()
	d, err := discovery.NewDiscoveryClientForConfig(cfg)
	checkAPI(t, err)
	paths, err := d.OpenAPIV3().Paths()
	checkAPI(t, err)
	gv := paths[key]
	if gv == nil {
		t.Fatalf("missing OpenAPI v3 document %s", key)
	}
	data, err := gv.Schema("application/json")
	checkAPI(t, err)
	path := filepath.Join(dir, "models.json")
	checkAPI(t, os.WriteFile(path, data, 0600))
	return path
}

func newModelProject(t *testing.T, ctx context.Context, dir string) string {
	t.Helper()
	project := filepath.Join(dir, "operator")
	generate := exec.CommandContext(ctx, "../../scripts/new-operator.sh", project)
	if data, err := generate.CombinedOutput(); err != nil {
		t.Fatalf("export project: %v %s", err, data)
	}
	app := filepath.Join(project, "app")
	src := filepath.Join(app, "src")
	checkAPI(t, os.Rename(src, filepath.Join(dir, "example-source")))
	checkAPI(t, os.Mkdir(src, 0700))
	return app
}

func compileGeneratedBuiltins(t *testing.T, cfg *rest.Config) string {
	t.Helper()
	return compileModelConsumer(t, cfg, "workload", true, []liveModel{
		{"api/v1", "v1,ConfigMap", "configmap"},
		{"apis/apiextensions.k8s.io/v1", "apiextensions.k8s.io/v1,CustomResourceDefinition", "crd"},
		{"apis/apps/v1", "apps/v1,Deployment", "deployment"},
	})
}

type liveModel struct{ path, target, name string }

func compileModelConsumer(t *testing.T, cfg *rest.Config, consumer string, apply bool, models []liveModel) string {
	t.Helper()
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	app := newModelProject(t, ctx, dir)
	src := filepath.Join(app, "src")
	for _, model := range models {
		input := servedBindingInput(t, cfg, model.path, dir)
		args := []string{input, "--package=greeting", "--openapi=" + model.target}
		if apply {
			args = append(args, "--apply-configurations")
		}
		gen := exec.CommandContext(ctx, "../../.build/crdgen", args...)
		gen.Env = []string{"PATH=", "HOME=" + dir}
		data, err := gen.CombinedOutput()
		if err != nil {
			t.Fatalf("generate %s: %v %.600s", model.target, err, data)
		}
		checkAPI(t, os.WriteFile(filepath.Join(src, model.name+".blood"), data, 0600))
	}
	main, err := os.ReadFile("../../cmd/crdgen/testdata/" + consumer + "_program.blood.in")
	checkAPI(t, err)
	checkAPI(t, os.WriteFile(filepath.Join(src, "main.blood"), main, 0600))
	compiler, err := filepath.Abs("../../.tools/blood/blood")
	checkAPI(t, err)
	binary := filepath.Join(dir, consumer)
	build := exec.CommandContext(ctx, compiler, "build", "--db", filepath.Join(dir, "compiler.db"), "-o", binary)
	build.Dir = app
	build.Env = append(os.Environ(), "BLOOD_OFFLINE=1", "BLOOD_NO_VERDICT_CACHE=1")
	if data, err := build.CombinedOutput(); err != nil {
		t.Fatalf("compile generated consumer: %v %s", err, data)
	}
	return binary
}

func TestKubernetesGeneratedBuiltins(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "blood"} {
		t.Run(binary, func(t *testing.T) {
			ns := "model-" + binary
			c := createScopedOperator(t, cfg, ns, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"create", "patch"}},
				{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"list", "create", "patch"}},
			})
			c.awaitNamespacedAccess(t, "apps", "deployments", "list", "")
			runner := ""
			if binary == "blood" {
				runner = compileGeneratedBuiltins(t, cfg)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if binary == "upstream" {
				upstreamGeneratedBuiltins(t, ctx, c)
			} else {
				cmd := exec.CommandContext(ctx, runner, filepath.Join(c.dir, "operator.yaml"), c.ns)
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
				if data, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("run generated consumer: %v %s", err, data)
				}
			}
			conf, err := c.admin.CoreV1().ConfigMaps(c.ns).Get(ctx, "settings", metav1.GetOptions{})
			checkAPI(t, err)
			if v, ok := conf.Data["empty"]; !ok || v != "" || conf.Data["region"] != "west" || len(conf.Data) != 2 {
				t.Fatalf("config data: %v", conf.Data)
			}
			d, err := c.admin.AppsV1().Deployments(c.ns).Get(ctx, "demo", metav1.GetOptions{})
			checkAPI(t, err)
			spec := d.Spec
			if spec.Replicas == nil || *spec.Replicas != 0 || spec.Selector.MatchLabels["app"] != "demo" || spec.Template.Labels["app"] != "demo" ||
				len(spec.Template.Spec.Containers) != 1 || spec.Template.Spec.Containers[0].Name != "operator" || spec.Template.Spec.Containers[0].Image != "example.invalid/operator:v1" {
				t.Fatal("omitted or invalid generated deployment fields")
			}
			for _, obj := range []metav1.Object{d, conf} {
				fields := obj.GetManagedFields()
				if len(fields) != 1 || fields[0].Manager != "model-writer" || fields[0].Operation != metav1.ManagedFieldsOperationApply {
					t.Fatalf("incorrect field ownership on %s", obj.GetName())
				}
			}
		})
	}
}

// Discovery is independent of the generator's route and schema traversal.
// Check every top-level and named JSON object route. Keep
// compiler batches bounded even as the control plane gains more resources.
func TestKubernetesGeneratedInventory(t *testing.T) {
	cfg, _ := startControlPlane(t)
	d, err := discovery.NewDiscoveryClientForConfig(cfg)
	checkAPI(t, err)
	_, lists, err := d.ServerGroupsAndResources()
	checkAPI(t, err)
	paths, err := d.OpenAPIV3().Paths()
	checkAPI(t, err)
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	app := newModelProject(t, ctx, dir)
	src := filepath.Join(app, "src")
	compiler, err := filepath.Abs("../../.tools/blood/blood")
	checkAPI(t, err)
	checkAPI(t, os.WriteFile(filepath.Join(src, "main.blood"), []byte("namespace greeting\npub fn main() -> u8 { 0 }\n"), 0600))
	var batch []string
	var total, actions, subobjects, subactions, batchBytes int
	checkBatch := func() {
		t.Helper()
		if len(batch) == 0 {
			return
		}
		cmd := exec.CommandContext(ctx, compiler, "check", "--db", filepath.Join(dir, "compiler.db"))
		cmd.Dir = app
		cmd.Env = append(os.Environ(), "BLOOD_OFFLINE=1")
		if data, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("validate generated bindings: %v %.3000s", err, data)
		}
		for _, file := range batch {
			checkAPI(t, os.Remove(file))
		}
		batch = nil
		batchBytes = 0
	}
	checked := map[string]bool{}
	for _, list := range lists {
		version := list.GroupVersion
		if strings.HasPrefix(version, "lab.example/") {
			continue
		}
		path := "apis/" + version
		if !strings.Contains(version, "/") {
			path = "api/" + version
		}
		parents := map[string]metav1.APIResource{}
		for _, r := range list.APIResources {
			if !strings.Contains(r.Name, "/") {
				parents[r.Name] = r
			}
		}
		var input string
		for _, r := range list.APIResources {
			plural, sub, child := strings.Cut(r.Name, "/")
			// These have streaming, connection-upgrade or arbitrary HTTP
			// payloads, outside the JSON resource scheme.
			if child && slices.Contains([]string{"log", "proxy", "exec", "attach", "portforward"}, sub) {
				continue
			}
			parent, ok := parents[plural]
			if !ok || parent.Namespaced != r.Namespaced {
				t.Fatalf("inconsistent discovery for %s %s", version, r.Name)
			}
			action := len(r.Verbs) == 1 && r.Verbs[0] == "create"
			if !child && !action && (!slices.Contains(r.Verbs, "get") || !slices.Contains(r.Verbs, "list")) {
				t.Fatalf("uncovered top-level route %s %s with verbs %v", version, r.Name, r.Verbs)
			}
			if input == "" {
				gv := paths[path]
				if gv == nil {
					t.Fatalf("no matching OpenAPI document for %s", version)
				}
				data, err := gv.Schema("application/json")
				checkAPI(t, err)
				input = filepath.Join(dir, "schema.json")
				checkAPI(t, os.WriteFile(input, data, 0600))
			}
			total++
			id := fmt.Sprintf("Model%d", total)
			target := version + "," + parent.Kind
			if child {
				target += "," + sub
			}
			args := []string{input, "--package=greeting", "--openapi=" + target, "--prefix=" + id}
			if !action && (!child || slices.Contains(r.Verbs, "patch")) {
				args = append(args, "--apply-configurations")
			}
			gen := exec.CommandContext(ctx, "../../.build/crdgen", args...)
			gen.Env = []string{"PATH=", "HOME=" + dir}
			data, err := gen.CombinedOutput()
			if err != nil {
				t.Fatalf("generate %s: %v %.600s", target, err, data)
			}
			model := string(data)
			if !strings.Contains(model, fmt.Sprintf("version: %q, kind: %q", version, parent.Kind)) {
				t.Fatalf("%s generated incompatible identity", target)
			}
			if child {
				payloadVersion := version
				if r.Group != "" || r.Version != "" {
					group, ver, has := strings.Cut(version, "/")
					if !has {
						group, ver = "", version
					}
					if r.Group != "" {
						group = r.Group
					}
					if r.Version != "" {
						ver = r.Version
					}
					payloadVersion = ver
					if group != "" {
						payloadVersion = group + "/" + ver
					}
				}
				canApply := slices.Contains(r.Verbs, "patch")
				if strings.Contains(model, "_LIST_KIND") || strings.Contains(model, "impl controller_runtime.ApplyConfiguration for ") ||
					strings.Contains(model, "impl controller_runtime.SubresourceApplyConfiguration<"+id) != canApply {
					t.Fatalf("%s generated incompatible subresource collection or apply methods", target)
				}
				if action {
					subactions++
					if !strings.Contains(model, "controller_runtime.TypedAction<"+id) ||
						!strings.Contains(model, fmt.Sprintf(">(%q, %q, %q, %q, %t)", plural, sub, payloadVersion, r.Kind, r.Namespaced)) {
						t.Fatalf("%s has incompatible action type, name or scope", target)
					}
				} else {
					subobjects++
					if !strings.Contains(model, "controller_runtime.TypedSubresource<"+id) ||
						!strings.Contains(model, fmt.Sprintf("collection: %q, version: %q, kind: %q", plural, payloadVersion, r.Kind)) ||
						!strings.Contains(model, fmt.Sprintf(">(%q, body, %t, verbs)", sub, r.Namespaced)) ||
						!strings.Contains(model, fmt.Sprintf("get: %t, update: %t, patch: %t", slices.Contains(r.Verbs, "get"), slices.Contains(r.Verbs, "update"), slices.Contains(r.Verbs, "patch"))) {
						t.Fatalf("%s generated incompatible subresource type, scope or verbs (%s/%s %v)", target, payloadVersion, r.Kind, r.Verbs)
					}
				}
			} else if action {
				actions++
				if !strings.Contains(model, fmt.Sprintf(">(%q, %t)", r.Name, r.Namespaced)) ||
					!strings.Contains(model, "controller_runtime.TypedAction<"+id) ||
					strings.Contains(model, "_LIST_KIND") || strings.Contains(model, "ApplyConfiguration") {
					t.Fatalf("%s generated incompatible create-only action", target)
				}
			} else {
				if !strings.Contains(model, fmt.Sprintf("namespaced: %t,", r.Namespaced)) ||
					!strings.Contains(model, fmt.Sprintf("_LIST_KIND: str = %q", r.Kind+"List")) || !strings.Contains(model, "impl controller_runtime.ApplyConfiguration for "+id) {
					t.Fatalf("%s generated incompatible identity, scope, list kind or apply type", target)
				}
				hasStatus := slices.ContainsFunc(list.APIResources, func(other metav1.APIResource) bool {
					return other.Name == r.Name+"/status" && slices.Contains(other.Verbs, "patch")
				})
				if strings.Contains(model, "impl controller_runtime.StatusApplyConfiguration") != hasStatus {
					t.Fatalf("%s status apply surface disagrees with discovery", target)
				}
			}
			checked[target] = true
			file := filepath.Join(src, fmt.Sprintf("model_%d.blood", total))
			checkAPI(t, os.WriteFile(file, data, 0600))
			batch = append(batch, file)
			batchBytes += len(data)
			if batchBytes >= 256<<10 {
				checkBatch()
			}
		}
	}
	checkBatch()
	for _, key := range []string{"v1,Pod", "v1,Service", "v1,Node", "apps/v1,Deployment", "batch/v1,Job", "apiextensions.k8s.io/v1,CustomResourceDefinition", "rbac.authorization.k8s.io/v1,Role",
		"v1,Binding", "authentication.k8s.io/v1,TokenReview", "authentication.k8s.io/v1,SelfSubjectReview",
		"authorization.k8s.io/v1,LocalSubjectAccessReview", "authorization.k8s.io/v1,SubjectAccessReview",
		"authorization.k8s.io/v1,SelfSubjectAccessReview", "authorization.k8s.io/v1,SelfSubjectRulesReview",
		"apps/v1,Deployment,scale", "apps/v1,Deployment,status", "v1,Pod,eviction", "v1,Pod,binding", "v1,ServiceAccount,token",
		"v1,Pod,resize", "v1,Pod,ephemeralcontainers", "v1,Namespace,finalize", "certificates.k8s.io/v1,CertificateSigningRequest,approval"} {
		if !checked[key] {
			t.Errorf("missing required discovery fixture %s", key)
		}
	}
	roots := total - subobjects - subactions
	t.Logf("generated and type-checked %d listable bindings and %d create-only actions, covering %d top-level built-in resources", roots-actions, actions, roots)
	t.Logf("generated and type-checked %d revision-bearing and %d create-only bindings, covering %d named JSON subresources", subobjects, subactions, subobjects+subactions)
}
