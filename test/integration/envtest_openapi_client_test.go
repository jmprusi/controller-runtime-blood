//go:build envtest

package integration

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/discovery"
)

// The reference for the schema is the hash-addressed document selected by
// client-go. The CLI has the precise group/version and skips the index.
// The service account has discovery access but no resource permissions.
func TestKubernetesOpenAPIClient(t *testing.T) {
	cfg, _ := startControlPlane(t)
	c := createScopedOperator(t, cfg, "binding-input", nil)
	client, err := discovery.NewDiscoveryClientForConfig(c.cfg)
	checkAPI(t, err)
	index, err := client.OpenAPIV3().Paths()
	checkAPI(t, err)
	for _, model := range []struct{ path, version, kind string }{
		{"api/v1", "v1", "ConfigMap"},
		{"apis/apps/v1", "apps/v1", "Deployment"},
		{"apis/apiextensions.k8s.io/v1", "apiextensions.k8s.io/v1", "CustomResourceDefinition"},
	} {
		gv := index[model.path]
		if gv == nil {
			t.Fatalf("no schema for %s", model.path)
		}
		want, err := gv.Schema("application/json")
		checkAPI(t, err)
		for _, binary := range []string{"reference", controllerLab} {
			t.Run(model.kind+"/"+binary, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				op := "GET /openapi/v3/" + model.path
				account := createScopedOperator(t, cfg, "schema-"+strings.ToLower(model.kind)+"-"+binary, nil)
				trace, _ := proxyKubeconfigIntercept(t, account, true, func(r *http.Request, action string) bool {
					if action != op || r.URL.RawQuery != "" || r.Header.Get("Accept") != "application/json" {
						t.Errorf("unexpected operation or schema format on %s", action)
					}
					return false
				})
				cmd := account.configured(ctx, binary, "client", "kubeconfig", "openapi", model.version, "--http2", "--kubeconfig-server-options")
				raw, err := cmd.Output()
				if err != nil {
					t.Fatalf("fetch %s: %v", model.version, err)
				}
				if !bytes.Equal(raw, want) {
					t.Fatalf("different %s document: got %d bytes, client-go %d", model.version, len(raw), len(want))
				}
				if trace.count(op) != 1 || trace.count("ok "+op) != 1 {
					t.Fatalf("expected one successful %s", op)
				}
				path := filepath.Join(t.TempDir(), "schema.json")
				checkAPI(t, os.WriteFile(path, raw, 0600))
				gen := exec.CommandContext(ctx, "../../.build/crdgen", path, "--package=workloads", "--openapi="+model.version+","+model.kind, "--apply-configurations")
				gen.Env = []string{"PATH=", "HOME=" + t.TempDir()}
				data, err := gen.CombinedOutput()
				if err != nil || !bytes.Contains(data, []byte("struct "+model.kind+"V1Apply ")) {
					t.Fatalf("cannot generate %s: %v %.250s", model.kind, err, data)
				}
			})
		}
	}
}
