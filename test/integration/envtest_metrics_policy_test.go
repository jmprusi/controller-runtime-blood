//go:build envtest

package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// Exercise application decisions before the optional Kubernetes review.
// Deliberately give the local and delegated policies different allow sets.
// These sentinels only test dispatch. The local rule is not an authenticator.
func sampleMetricsPolicy(delegate bool) func(*rest.Config, *http.Client) (metrics.Filter, error) {
	return func(cfg *rest.Config, client *http.Client) (metrics.Filter, error) {
		var review metrics.Filter
		if delegate {
			var err error
			review, err = filters.WithAuthenticationAndAuthorization(cfg, client)
			if err != nil {
				return nil, err
			}
		}
		return func(log logr.Logger, next http.Handler) (http.Handler, error) {
			if review != nil {
				var err error
				next, err = review(log, next)
				if err != nil {
					return nil, err
				}
			}
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				auth := r.Header.Values("Authorization")
				if len(auth) != 1 || !strings.HasPrefix(auth[0], "Bearer ") || len(auth[0]) == len("Bearer ") {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch strings.TrimPrefix(auth[0], "Bearer ") {
				case "policy-deny":
					w.WriteHeader(http.StatusForbidden)
					return
				case "policy-error":
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if r.URL.Path == "/debug/private" {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				next.ServeHTTP(w, r)
			}), nil
		}, nil
	}
}

func TestKubernetesMetricsPolicy(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, mode := range []string{"local", "delegated"} {
		for _, binary := range []string{"upstream", "bloodclient"} {
			t.Run(mode+"/"+binary, func(t *testing.T) {
				delegate := mode == "delegated"
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				c := createScopedOperator(t, cfg, "policy-"+mode+"-"+binary, []rbac.PolicyRule{
					{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch", "get"}},
				})
				c.awaitConfigMapAccess(t, "watch", "")
				if delegate {
					allowMetricsReviews(t, c)
				}
				allowed, denied := c.scraper(t, "prometheus"), c.scraper(t, "other")
				c.bindMetricsRole(t, "prometheus", rbac.PolicyRule{NonResourceURLs: []string{"/metrics", "/debug/info", "/debug/private"}, Verbs: []string{"get"}})
				for _, p := range []string{"/metrics", "/debug/info", "/debug/private"} {
					awaitMetricsAccess(t, allowed, nil, p, true)
				}
				awaitMetricsPermission(t, denied, nil, false)
				trace, front := proxyKubeconfigProtocol(t, c, true)
				address, dir, client := secureMetricsListener(t)
				input, err := json.Marshal(map[string]any{"namespace": c.ns, "address": address, "directory": dir, "delegate": delegate})
				checkAPI(t, err)
				var upstream func(context.Context) error
				if binary == "upstream" {
					handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						_, _ = io.WriteString(w, `{"runtime":"controller","status":"ok"}`)
					})
					opts := metrics.Options{
						BindAddress: address, SecureServing: true, CertDir: dir, FilterProvider: sampleMetricsPolicy(delegate),
						ExtraHandlers: map[string]http.Handler{"/debug/info": handler, "/debug/private": handler},
						TLSOpts:       []func(*tls.Config){func(c *tls.Config) { c.MinVersion = tls.VersionTLS13; c.NextProtos = []string{"http/1.1"} }},
					}
					upstream = func(ctx context.Context) error {
						name := fmt.Sprintf("policy%d", metricsRun.Add(1))
						return (observedRequests{workers: 1}).runWithMetrics(ctx, front, c.ns, name, opts)
					}
				}
				run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
					cmd := c.configured(ctx, binary, "--metrics-policy-run")
					cmd.Stdin = bytes.NewReader(input)
					return cmd
				}, upstream)
				defer run.stop(t)
				safe := func(data []byte) {
					t.Helper()
					for _, token := range []string{c.cfg.BearerToken, allowed.BearerToken, denied.BearerToken, "policy-deny", "policy-error"} {
						if bytes.Contains(data, []byte(token)) {
							t.Fatal("credential leaked in diagnostic or response")
						}
					}
				}
				request := func(path string, code int, headers ...string) (bool, string) {
					t.Helper()
					req, err := http.NewRequestWithContext(ctx, "GET", "https://"+address+path+"?collector=controller", nil)
					checkAPI(t, err)
					for _, value := range headers {
						req.Header.Add("Authorization", value)
					}
					resp, err := client.Do(req)
					if err != nil {
						return false, err.Error()
					}
					defer resp.Body.Close()
					body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
					checkAPI(t, err)
					safe(body)
					if resp.StatusCode != code {
						t.Fatalf("GET %s: expected %d, received %d", path, code, resp.StatusCode)
					}
					metricsBody := bytes.Contains(body, []byte("controller_runtime_"))
					infoBody := bytes.Contains(body, []byte(`"runtime":"controller"`))
					if metricsBody != (code == 200 && path == "/metrics") || infoBody != (code == 200 && path == "/debug/info") {
						t.Fatalf("unexpected handler output for GET %s with status %d", path, code)
					}
					return true, ""
				}
				awaitOperator(t, run, "application metrics policy", func() (bool, string) { return request("/metrics", 401) })
				awaitOperator(t, run, "controller watch", func() (bool, string) {
					return trace.count("WATCH /api/v1/namespaces/"+c.ns+"/configmaps") > 0, "waiting for the ConfigMap watch"
				})
				check := func(path string, code int, headers ...string) {
					t.Helper()
					if ok, why := request(path, code, headers...); !ok {
						t.Fatal(why)
					}
				}
				reviews := func() int {
					return trace.count("POST /apis/authentication.k8s.io/v1/tokenreviews") + trace.count("POST /apis/authorization.k8s.io/v1/subjectaccessreviews")
				}
				ok, other := "Bearer "+allowed.BearerToken, "Bearer "+denied.BearerToken
				check("/debug/info", 401)
				check("/debug/private", 401)
				check("/metrics", 401, "Basic dGVzdA==")
				check("/metrics", 401, ok, other)
				check("/metrics", 403, "Bearer policy-deny")
				check("/debug/info", 500, "Bearer policy-error")
				check("/debug/private", 500, "Bearer policy-error")
				check("/debug/private", 403, ok)
				if reviews() != 0 {
					t.Fatal("a rejected request reached the review service")
				}
				check("/metrics", 200, ok)
				check("/debug/info", 200, ok)
				if delegate {
					check("/metrics", 403, other)
					if trace.count("POST /apis/authentication.k8s.io/v1/tokenreviews") < 2 || trace.count("POST /apis/authorization.k8s.io/v1/subjectaccessreviews") < 3 {
						t.Fatal("application acceptance bypassed Kubernetes review")
					}
				} else {
					check("/metrics", 200, other)
					if reviews() != 0 {
						t.Fatal("application-only policy contacted Kubernetes for a review")
					}
				}
				// Neither denied scrapes nor delegated reviews may replace the
				// independent credential used for normal controller work.
				_, err = c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: "witness"},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
				path := "/api/v1/namespaces/" + c.ns + "/configmaps/witness"
				awaitOperator(t, run, "authorized reconciliation", func() (bool, string) {
					return trace.count("ok GET "+path) > 0, "waiting for a worker GET"
				})
				run.stop(t)
				if trace.count("GET "+path) != 1 {
					t.Fatal("expected exactly one worker GET")
				}
				safe(run.out.Bytes())
			})
		}
	}
}
