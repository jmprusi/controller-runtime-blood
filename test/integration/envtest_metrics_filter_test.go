//go:build envtest

package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	auth "k8s.io/api/authentication/v1"
	access "k8s.io/api/authorization/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// Every credential used here is issued by an isolated test control plane.
// Poll the actual RBAC decision to avoid passing on binding propagation lag.
func awaitMetricsPermission(t *testing.T, cfg *rest.Config, resource *access.ResourceAttributes, allowed bool) {
	t.Helper()
	awaitMetricsAccess(t, cfg, resource, "/metrics", allowed)
}

func awaitMetricsAccess(t *testing.T, cfg *rest.Config, resource *access.ResourceAttributes, path string, allowed bool) {
	t.Helper()
	c, err := kubernetes.NewForConfig(cfg)
	checkAPI(t, err)
	spec := access.SelfSubjectAccessReviewSpec{ResourceAttributes: resource}
	if resource == nil {
		spec.NonResourceAttributes = &access.NonResourceAttributes{Verb: "get", Path: path}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		r, err := c.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &access.SelfSubjectAccessReview{Spec: spec}, metav1.CreateOptions{})
		checkAPI(t, err)
		if r.Status.EvaluationError == "" && r.Status.Allowed == allowed {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("expected metrics permission allowed=%t", allowed)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (c *testCluster) bindMetricsRole(t *testing.T, service string, rules ...rbac.PolicyRule) string {
	t.Helper()
	return c.bindClusterRules(t, "metrics", service, rules...)
}

func (c *testCluster) bindClusterRules(t *testing.T, purpose, service string, rules ...rbac.PolicyRule) string {
	t.Helper()
	ctx := t.Context()
	api := c.admin.RbacV1()
	name := purpose + "-" + service + "-" + c.ns
	meta := metav1.ObjectMeta{Name: name}
	_, err := api.ClusterRoles().Create(ctx, &rbac.ClusterRole{ObjectMeta: meta, Rules: rules}, metav1.CreateOptions{})
	checkAPI(t, err)
	_, err = api.ClusterRoleBindings().Create(ctx, &rbac.ClusterRoleBinding{
		ObjectMeta: meta, RoleRef: rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "ClusterRole", Name: name},
		Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: service, Namespace: c.ns}},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	return name
}

func (c *testCluster) scraper(t *testing.T, name string) *rest.Config {
	t.Helper()
	ctx := t.Context()
	a := c.admin.CoreV1().ServiceAccounts(c.ns)
	_, err := a.Create(ctx, &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
	checkAPI(t, err)
	expiry := int64(600)
	token, err := a.CreateToken(ctx, name, &auth.TokenRequest{Spec: auth.TokenRequestSpec{ExpirationSeconds: &expiry}}, metav1.CreateOptions{})
	checkAPI(t, err)
	return &rest.Config{Host: c.cfg.Host, TLSClientConfig: rest.TLSClientConfig{CAData: c.cfg.CAData}, BearerToken: token.Status.Token}
}

func allowMetricsReviews(t *testing.T, c *testCluster) {
	t.Helper()
	rules := []rbac.PolicyRule{
		{APIGroups: []string{"authentication.k8s.io"}, Resources: []string{"tokenreviews"}, Verbs: []string{"create"}},
		{APIGroups: []string{"authorization.k8s.io"}, Resources: []string{"subjectaccessreviews"}, Verbs: []string{"create"}},
	}
	c.bindMetricsRole(t, "greeting-worker", rules...)
	for _, r := range rules {
		awaitMetricsPermission(t, c.cfg, &access.ResourceAttributes{Verb: "create", Group: r.APIGroups[0], Resource: r.Resources[0]}, true)
	}
}

func secureMetricsListener(t *testing.T) (string, string, *http.Client) {
	t.Helper()
	address, unused := metricsListener(t)
	unused.CloseIdleConnections()
	ca, issue := rotationIssuer(t)
	leaf := issue(t)
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	checkAPI(t, os.WriteFile(cert, leaf.cert, 0600))
	checkAPI(t, os.WriteFile(key, leaf.key, 0600))
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		t.Fatal("invalid fixture CA")
	}
	cli := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}, Timeout: 4 * time.Second}
	t.Cleanup(cli.CloseIdleConnections)
	return address, dir, cli
}

func TestKubernetesMetricsAuthorization(t *testing.T) {
	cfg, _ := startControlPlane(t)
	const (
		infoPath    = "/debug/info"
		privatePath = "/debug/private"
		sample      = `{"runtime":"controller","status":"ok"}`
	)
	const authenticate = "POST /apis/authentication.k8s.io/v1/tokenreviews"
	const authorize = "POST /apis/authorization.k8s.io/v1/subjectaccessreviews"
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "delegated-"+binary)
			allowMetricsReviews(t, c)
			ok, denied := c.scraper(t, "prometheus"), c.scraper(t, "unprivileged")
			binding := c.bindMetricsRole(t, "prometheus", rbac.PolicyRule{NonResourceURLs: []string{"/metrics"}, Verbs: []string{"get"}})
			awaitMetricsPermission(t, ok, nil, true)
			awaitMetricsPermission(t, denied, nil, false)
			infoUser := c.scraper(t, "info-reader")
			c.bindMetricsRole(t, "info-reader", rbac.PolicyRule{NonResourceURLs: []string{infoPath}, Verbs: []string{"get"}})
			awaitMetricsAccess(t, infoUser, nil, infoPath, true)
			awaitMetricsAccess(t, infoUser, nil, privatePath, false)
			awaitMetricsAccess(t, ok, nil, infoPath, false)
			awaitMetricsPermission(t, infoUser, nil, false)

			// The gateway rejects requests authenticated as anyone other
			// than the operator and records only paths and HTTP methods.
			trace, front := proxyKubeconfigProtocol(t, c, true)
			address, dir, cli := secureMetricsListener(t)
			cert, key := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
			args := []string{"kubeconfig", c.ns, "--kubeconfig-server-options", "--http2", "--watch", "--conditions", "--workers=4",
				"--metrics-bind-address=" + address, "--metrics-tls-cert-file=" + cert, "--metrics-tls-key-file=" + key, "--metrics-auth-filter",
				"--metrics-info-path=" + infoPath, "--metrics-info-path=" + privatePath}
			if binary != "greeting" {
				args = append([]string{"operator"}, args...)
			}
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error {
					serveInfo := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						_, _ = io.WriteString(w, sample)
					})
					opts := manager.Options{Metrics: metrics.Options{
						ExtraHandlers: map[string]http.Handler{infoPath: serveInfo, privatePath: serveInfo},
						BindAddress:   address, SecureServing: true, CertDir: dir, FilterProvider: filters.WithAuthenticationAndAuthorization,
						TLSOpts: []func(*tls.Config){func(c *tls.Config) { c.MinVersion = tls.VersionTLS13; c.NextProtos = []string{"http/1.1"} }},
					}}
					return runUpstreamGreeting(ctx, front, opts, c.ns)
				}
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
			defer run.stop(t)
			safe := func(data []byte) {
				t.Helper()
				for _, credential := range []*rest.Config{ok, denied, infoUser, c.cfg} {
					if bytes.Contains(data, []byte(credential.BearerToken)) {
						t.Fatal("token exposed in response or diagnostic")
					}
				}
			}
			request := func(path string, identity *rest.Config, want int) (bool, string) {
				t.Helper()
				req, err := http.NewRequestWithContext(ctx, "GET", "https://"+address+path+"?collector=controller", nil)
				checkAPI(t, err)
				if identity != nil {
					req.Header.Set("Authorization", "Bearer "+identity.BearerToken)
				}
				resp, err := cli.Do(req)
				if err != nil {
					return false, err.Error()
				}
				defer resp.Body.Close()
				data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
				checkAPI(t, err)
				safe(data)
				if resp.StatusCode != want {
					t.Fatalf("expected HTTP %d on %s, received %d", want, path, resp.StatusCode)
				}
				if path != "/metrics" {
					if want == 200 && (resp.Header.Get("Content-Type") != "application/json" || string(data) != sample) {
						t.Fatalf("unexpected info response from %s", path)
					}
					if want != 200 && bytes.Contains(data, []byte(sample)) {
						t.Fatalf("handler body exposed on %s", path)
					}
				}
				if bytes.Contains(data, []byte("controller_runtime_")) != (want == 200 && path == "/metrics") {
					t.Fatalf("unexpected metrics visibility for HTTP %d", want)
				}
				return true, ""
			}
			scrape := func(identity *rest.Config, want int) (bool, string) { return request("/metrics", identity, want) }
			awaitOperator(t, run, "protected metrics server", func() (bool, string) { return scrape(nil, 401) })
			if trace.count(authenticate)+trace.count(authorize) != 0 {
				t.Fatal("anonymous request caused an API review")
			}
			root := upstreamGreeting()
			root.SetName("observe")
			root.SetNamespace(c.ns)
			root.Object["spec"] = map[string]any{"message": "protected metrics"}
			_, err := c.greetings.Create(ctx, root, metav1.CreateOptions{})
			checkAPI(t, err)
			awaitOperator(t, run, "successful reconcile", func() (bool, string) {
				return trace.count("ok PATCH /apis/lab.example/v1/namespaces/"+c.ns+"/greetings/observe/status") > 0, "waiting for status"
			})
			for i, test := range []struct {
				identity *rest.Config
				code     int
			}{{denied, 403}, {ok, 200}, {ok, 200}} {
				if success, err := scrape(test.identity, test.code); !success {
					t.Fatal(err)
				}
				expect := i + 1
				// Upstream caches both decisions. The native hosts delegate
				// each request, so revocations take effect on the next scrape.
				if binary == "upstream" && i == 2 {
					expect = 2
				}
				if trace.count(authenticate) != expect || trace.count(authorize) != expect {
					t.Fatalf("review count after scrape %d: token=%d subject=%d", i, trace.count(authenticate), trace.count(authorize))
				}
			}
			// The same filter wraps every route. The allowed role changes with
			// the literal request path, independent of query and shared handler.
			for _, check := range []struct {
				path string
				user *rest.Config
				code int
			}{
				{infoPath, nil, 401}, {infoPath, denied, 403}, {infoPath, ok, 403}, {infoPath, infoUser, 200},
				{privatePath, infoUser, 403}, {"/metrics", infoUser, 403}, {infoPath, infoUser, 200},
			} {
				if success, err := request(check.path, check.user, check.code); !success {
					t.Fatal(err)
				}
			}
			checkAPI(t, c.admin.RbacV1().ClusterRoleBindings().Delete(ctx, binding, metav1.DeleteOptions{}))
			awaitMetricsPermission(t, ok, nil, false)
			want := 403
			if binary == "upstream" {
				want = 200
			}
			if success, err := scrape(ok, want); !success {
				t.Fatal(err)
			}
			run.stop(t)
			safe(run.out.Bytes())
		})
	}
}
