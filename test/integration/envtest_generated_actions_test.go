//go:build envtest

package integration

import (
	"context"
	"net/http"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	auth "k8s.io/api/authentication/v1"
	access "k8s.io/api/authorization/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// These seven built-ins accept a top-level create, but have no list,
// watch, ordinary GET, or resource version to feed into an update.
func createActionFixture(t *testing.T, cfg *rest.Config, ns string) *testCluster {
	t.Helper()
	c := createScopedOperator(t, cfg, ns, []rbac.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"}},
		{APIGroups: []string{""}, Resources: []string{"bindings"}, Verbs: []string{"create"}},
		{APIGroups: []string{access.GroupName}, Resources: []string{"localsubjectaccessreviews"}, Verbs: []string{"create"}},
	})
	c.bindClusterRules(t, "actions", "greeting-worker",
		rbac.PolicyRule{APIGroups: []string{auth.GroupName}, Resources: []string{"tokenreviews"}, Verbs: []string{"create"}},
		rbac.PolicyRule{APIGroups: []string{access.GroupName}, Resources: []string{"subjectaccessreviews"}, Verbs: []string{"create"}},
	)
	c.awaitConfigMapAccess(t, "get", "")
	for _, r := range []access.ResourceAttributes{
		{Group: auth.GroupName, Resource: "tokenreviews", Verb: "create"},
		{Group: access.GroupName, Resource: "subjectaccessreviews", Verb: "create"},
		{Group: access.GroupName, Resource: "localsubjectaccessreviews", Verb: "create", Namespace: ns},
		{Resource: "bindings", Verb: "create", Namespace: ns},
	} {
		awaitMetricsPermission(t, c.cfg, &r, true)
	}
	_, err := c.admin.CoreV1().Pods(ns).Create(t.Context(), &core.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting"},
		Spec:       core.PodSpec{Containers: []core.Container{{Name: "job", Image: "localhost/job:lab", ImagePullPolicy: core.PullNever}}},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	return c
}

func upstreamGeneratedActions(t *testing.T, ctx context.Context, api client.Client, ns string) {
	t.Helper()
	post := func(obj client.Object) {
		t.Helper()
		checkAPI(t, api.Create(ctx, obj, client.FieldValidation("Strict")))
	}
	who := &auth.SelfSubjectReview{}
	post(who)
	user := "system:serviceaccount:" + ns + ":greeting-worker"
	if who.Status.UserInfo.Username != user {
		t.Fatal("unexpected service account")
	}
	invalid := &auth.TokenReview{Spec: auth.TokenReviewSpec{Token: "not-a-real-credential"}}
	post(invalid)
	if invalid.Status.Authenticated {
		t.Fatal("invalid fixture credential authenticated")
	}
	get := &access.ResourceAttributes{Verb: "get", Namespace: ns, Resource: "configmaps"}
	forbidden := &access.ResourceAttributes{Verb: "delete", Namespace: ns, Resource: "configmaps"}
	own := &access.SelfSubjectAccessReview{Spec: access.SelfSubjectAccessReviewSpec{ResourceAttributes: get}}
	post(own)
	if !own.Status.Allowed {
		t.Fatal("own read permission missing")
	}
	own = &access.SelfSubjectAccessReview{Spec: access.SelfSubjectAccessReviewSpec{ResourceAttributes: forbidden}}
	post(own)
	if own.Status.Allowed {
		t.Fatal("unexpected delete permission")
	}
	check := &access.SubjectAccessReview{Spec: access.SubjectAccessReviewSpec{User: user, ResourceAttributes: get}}
	post(check)
	if !check.Status.Allowed {
		t.Fatal("missing service account read permission")
	}
	local := &access.LocalSubjectAccessReview{ObjectMeta: metav1.ObjectMeta{Namespace: ns}, Spec: access.SubjectAccessReviewSpec{User: user, ResourceAttributes: forbidden}}
	post(local)
	if local.Status.Allowed {
		t.Fatal("unexpected scoped delete permission")
	}
	rules := &access.SelfSubjectRulesReview{Spec: access.SelfSubjectRulesReviewSpec{Namespace: ns}}
	post(rules)
	if !slices.ContainsFunc(rules.Status.ResourceRules, func(r access.ResourceRule) bool {
		return slices.Contains(r.Resources, "configmaps") && slices.Contains(r.Verbs, "get")
	}) {
		t.Fatal("missing scoped rule")
	}
	post(&core.Binding{ObjectMeta: metav1.ObjectMeta{Name: "waiting", Namespace: ns}, Target: core.ObjectReference{Kind: "Node", Name: "fixture-node"}})
}

func TestKubernetesGeneratedActions(t *testing.T) { exerciseGeneratedActions(t, false) }

func exerciseGeneratedActions(t *testing.T, wire bool) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "blood"} {
		t.Run(binary, func(t *testing.T) {
			c := createActionFixture(t, cfg, "actions-"+binary)
			authPath := "/apis/authentication.k8s.io/v1/"
			accessPath := "/apis/authorization.k8s.io/v1/"
			ns := "namespaces/" + c.ns + "/"
			want := map[string]int{
				authPath + "selfsubjectreviews": 1, authPath + "tokenreviews": 1,
				accessPath + "selfsubjectaccessreviews": 2, accessPath + "subjectaccessreviews": 1,
				accessPath + ns + "localsubjectaccessreviews": 1, accessPath + "selfsubjectrulesreviews": 1,
				"/api/v1/" + ns + "bindings": 1,
			}
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if r.Method == "POST" {
					if wire {
						checkActionAccept(t, r)
						checkTopAction(t, r.URL.Path, actionWireDocument(t, r.Header, &r.Body), false)
					}
					if want[op[5:]] == 0 || r.URL.Query().Get("fieldValidation") != "Strict" {
						t.Errorf("unexpected action or options on %s", op)
					}
				} else if r.Method != "GET" {
					t.Errorf("unexpected %s", op)
				}
				return false
			}, func(r *http.Response) {
				if wire && r.Request.Method == "POST" {
					checkTopAction(t, r.Request.URL.Path, actionWireDocument(t, r.Header, &r.Body), true)
				}
			})
			var runner string
			if binary == "blood" {
				var models []liveModel
				for _, model := range []struct{ path, version, kind string }{
					{"api/v1", "v1", "Binding"},
					{"apis/authentication.k8s.io/v1", "authentication.k8s.io/v1", "SelfSubjectReview"},
					{"apis/authentication.k8s.io/v1", "authentication.k8s.io/v1", "TokenReview"},
					{"apis/authorization.k8s.io/v1", "authorization.k8s.io/v1", "LocalSubjectAccessReview"},
					{"apis/authorization.k8s.io/v1", "authorization.k8s.io/v1", "SelfSubjectAccessReview"},
					{"apis/authorization.k8s.io/v1", "authorization.k8s.io/v1", "SelfSubjectRulesReview"},
					{"apis/authorization.k8s.io/v1", "authorization.k8s.io/v1", "SubjectAccessReview"},
				} {
					models = append(models, liveModel{model.path, model.version + "," + model.kind, model.kind})
				}
				runner = compileModelConsumer(t, cfg, "action", false, models)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if binary == "upstream" {
				var api client.Client
				if wire {
					api = protobufUpstream(t, front)
				} else {
					var err error
					api, err = client.New(front, client.Options{})
					checkAPI(t, err)
				}
				upstreamGeneratedActions(t, ctx, api, c.ns)
			} else {
				cmd := exec.CommandContext(ctx, runner, filepath.Join(c.dir, "operator.yaml"), c.ns)
				if wire {
					cmd.Args = append(cmd.Args, "--protobuf")
				}
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
				if data, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("run generated actions: %v %s", err, data)
				}
			}
			for path, n := range want {
				if trace.count("POST "+path) != n || trace.count("ok POST "+path) != n {
					t.Errorf("expected %d successful POST to %s", n, path)
				}
			}
			pod, err := c.admin.CoreV1().Pods(c.ns).Get(ctx, "waiting", metav1.GetOptions{})
			checkAPI(t, err)
			if pod.Spec.NodeName != "fixture-node" {
				t.Fatal("missing binding side effect")
			}
		})
	}
}
