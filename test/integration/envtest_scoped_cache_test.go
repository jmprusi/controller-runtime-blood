//go:build envtest

package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Get and the index are independent observations. This test makes no writes
// until the initial queries return, then waits for exactly one transition.
func checkAttachedCache(ctx context.Context, reader client.Reader, key client.ObjectKey, after bool) error {
	message, role := "before", "worker"
	if after {
		message, role = "after", "leader"
	}
	for {
		var row core.ConfigMap
		if err := reader.Get(ctx, key, &row); err != nil {
			return err
		}
		if after && row.Data["message"] == "before" {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Millisecond):
				continue
			}
		}
		if row.Data["message"] != message || row.Data["role"] != role {
			return fmt.Errorf("incorrect attached row for %s", key)
		}
		for _, value := range []string{"worker", "leader"} {
			var rows core.ConfigMapList
			if err := reader.List(ctx, &rows, client.InNamespace(key.Namespace), client.MatchingFields{"data.role": value}, client.MatchingLabels{"team": "blue"}); err != nil {
				return err
			}
			if value != role && len(rows.Items) != 0 {
				return fmt.Errorf("stale index for %q", value)
			}
			if value == role && (len(rows.Items) != 1 || client.ObjectKeyFromObject(&rows.Items[0]) != key || rows.Items[0].ResourceVersion != row.ResourceVersion) {
				return fmt.Errorf("unexpected index for %q", value)
			}
		}
		return nil
	}
}

func upstreamScopedCache(t *testing.T, ctx context.Context, home, peer *rest.Config, key client.ObjectKey, change func()) {
	t.Helper()
	remote, join := cachedConfigMaps(t, ctx, peer, key.Namespace)
	defer join()
	checkAPI(t, runWithAttachment(ctx, home, key, func(ctx context.Context, _ client.Reader) error {
		return checkAttachedCache(ctx, remote, key, false)
	}))
	change()
	checkAPI(t, checkAttachedCache(ctx, remote, key, true))
}

func bloodScopedCache(t *testing.T, ctx context.Context, home, remote *testCluster, change func()) {
	t.Helper()
	input, err := json.Marshal(map[string]string{"namespace": home.ns, "name": "demo", "replica": filepath.Join(remote.dir, "operator.yaml")})
	checkAPI(t, err)
	cmd := home.configured(ctx, "bloodclient", "--attached-cache")
	cmd.Stdin = bytes.NewReader(input)
	out, err := cmd.StdoutPipe()
	checkAPI(t, err)
	checkAPI(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	lines := bufio.NewScanner(out)
	if !lines.Scan() || lines.Text() != "stopped" {
		t.Fatal("worker checks or manager shutdown failed")
	}
	change()
	if !lines.Scan() || lines.Text() != "ok" || lines.Scan() {
		t.Fatal("external cache did not observe the change after manager shutdown")
	}
	checkAPI(t, lines.Err())
	checkAPI(t, cmd.Wait())
}

// The remote credential can list and watch only. The manager has no control
// over that cache's lifetime. Issue an update *after* its workers have joined.
func TestKubernetesScopedCache(t *testing.T) {
	first, _ := startControlPlane(t)
	second, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			ns := "borrowed-" + binary
			key := client.ObjectKey{Namespace: ns, Name: "demo"}
			operator := func(cfg *rest.Config, verbs ...string) *testCluster {
				t.Helper()
				c := createScopedOperator(t, cfg, ns, []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: verbs}})
				for _, verb := range verbs {
					c.awaitConfigMapAccess(t, verb, "")
				}
				return c
			}
			home := operator(first, "list")
			peer := operator(second, "list", "watch")
			create := func(c *testCluster, name, team, message string) {
				t.Helper()
				_, err := c.admin.CoreV1().ConfigMaps(ns).Create(ctx, &core.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"team": team}},
					Data:       map[string]string{"message": message, "role": "worker"},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			create(home, key.Name, "blue", "home")
			create(peer, key.Name, "blue", "before")
			create(peer, "decoy", "red", "ignore")
			base := "/api/v1/namespaces/" + ns + "/configmaps"
			audit := func(watch bool) func(*http.Request, string) bool {
				return func(r *http.Request, op string) bool {
					switch op {
					case "GET /api", "GET /apis", "GET /api/v1":
						return false
					case "GET " + base, "WATCH " + base:
						q := r.URL.Query()
						if (op == "GET "+base || watch) && q.Get("fieldSelector") == "" && q.Get("labelSelector") == "" {
							return false
						}
					}
					t.Errorf("unexpected API operation %s", op)
					return true
				}
			}
			localTrace, localAPI := proxyKubeconfigIntercept(t, home, true, audit(false))
			peerTrace, peerAPI := proxyKubeconfigIntercept(t, peer, true, audit(true))
			change := func() {
				t.Helper()
				if localTrace.count("GET "+base) != 2 || peerTrace.count("GET "+base) != 1 {
					t.Fatal("expected a single remote snapshot and two home readers before shutdown")
				}
				_, err := peer.admin.CoreV1().ConfigMaps(ns).Patch(ctx, key.Name, types.MergePatchType, []byte(`{"data":{"role":"leader","message":"after"}}`), metav1.PatchOptions{})
				checkAPI(t, err)
			}
			if binary == "upstream" {
				upstreamScopedCache(t, ctx, localAPI, peerAPI, key, change)
			} else {
				bloodScopedCache(t, ctx, home, peer, change)
			}
			if peerTrace.count("GET "+base) != 1 || peerTrace.count("WATCH "+base) != 1 || localTrace.count("GET "+base) != 2 {
				t.Fatal("expected two home readers and one independent LIST and watch")
			}
		})
	}
}
