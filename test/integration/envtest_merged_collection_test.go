//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
)

// The context, endpoint and service account originate in three different
// directories. The last file intentionally redefines both the user and
// current-context. Neither its credential nor any ambient file may be used.
func splitKubeconfig(t *testing.T, c *testCluster) []string {
	t.Helper()
	root := t.TempDir()
	write := func(dir, name, contents string) string {
		t.Helper()
		path := filepath.Join(root, dir, name)
		checkAPI(t, os.MkdirAll(filepath.Dir(path), 0700))
		checkAPI(t, os.WriteFile(path, []byte(contents), 0600))
		return path
	}
	const header = "apiVersion: v1\nkind: Config\n"
	contextFile := write("selection", "context.yaml", header+`current-context: test
contexts:
- name: test
  context: {cluster: fixture, user: worker}
`)
	_ = write("server", "cluster.pem", string(c.cfg.CAData))
	cluster := write("server", "endpoint.yaml", header+fmt.Sprintf(`clusters:
- name: fixture
  cluster: {server: %q, certificate-authority: cluster.pem}
`, c.cfg.Host))
	_ = write("auth", "projected", c.cfg.BearerToken)
	identity := write("auth", "identity.yaml", header+`users:
- name: worker
  user: {tokenFile: projected}
`)
	shadow := write("last", "unused.yaml", header+`current-context: wrong
users:
- name: worker
  user: {tokenFile: must-not-open}
`)
	return []string{contextFile, cluster, identity, shadow}
}

func TestKubernetesMergedCollection(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			left, right := pairedNamespaces(t, cfg, "-list-"+binary)
			grantNodeWatch(t, left)
			files := splitKubeconfig(t, left)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			for _, cluster := range []*testCluster{left, right} {
				_, err := cluster.admin.CoreV1().ConfigMaps(cluster.ns).Create(ctx, &core.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: "count", Labels: map[string]string{filterEnabled: "true"}, Annotations: map[string]string{filterMessage: "unsynced"}},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			nodes := left.admin.CoreV1().Nodes()
			create := func(id, scope, mode string) *core.Node {
				node, err := nodes.Create(ctx, &core.Node{ObjectMeta: metav1.ObjectMeta{Name: id + "-" + left.ns, Labels: map[string]string{"fixture": scope, "mode": mode}}}, metav1.CreateOptions{})
				checkAPI(t, err)
				return node
			}
			create("ignored", "other", "active")
			paused := create("paused", left.ns, "inactive")
			var up func(context.Context) error
			if binary == "upstream" {
				rules := clientcmd.ClientConfigLoadingRules{Precedence: files}
				merged, err := rules.Load()
				checkAPI(t, err)
				left.cfg, err = clientcmd.NewNonInteractiveClientConfig(*merged, merged.CurrentContext, &clientcmd.ConfigOverrides{}, &rules).ClientConfig()
				checkAPI(t, err)
				up = func(ctx context.Context) error { return upstreamClusterWatch(ctx, left, right, true) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := exec.CommandContext(ctx, "../../.build/"+binary, "manager", "kubeconfig",
					"--kubeconfig-list="+strings.Join(files, ":"), "--watch", "--cache", "--share-informers", "--watch-list",
					"--controller=messages,v1,ConfigMap,"+left.ns+"+"+right.ns+",message",
					"--watch-cluster-collection-count=messages,v1,Node", "--metadata-only=messages,v1,Node",
					"--watch-label-selector=messages,v1,Node,fixture="+left.ns, "--cache-selector=messages,mode=active")
				cmd.Env = []string{"PATH=", "HOME=" + left.dir, "KUBECONFIG=" + filepath.Join(left.dir, "unused")}
				return cmd
			}, up)
			defer run.stop(t)
			wait := func(step, count string) {
				t.Helper()
				awaitOperator(t, run, step, func() (bool, string) {
					for _, c := range []*testCluster{left, right} {
						obj, err := c.admin.CoreV1().ConfigMaps(c.ns).Get(ctx, "count", metav1.GetOptions{})
						checkAPI(t, err)
						if actual := obj.Annotations[filterMessage]; actual != count {
							return false, fmt.Sprintf("namespace %s: got %q, want %q", c.ns, actual, count)
						}
					}
					return true, ""
				})
			}
			wait("synced empty selection", "0")
			active := create("added", left.ns, "active")
			wait("add to cluster feed", "1")
			paused.Labels["mode"] = "active"
			updated, err := nodes.Update(ctx, paused, metav1.UpdateOptions{})
			checkAPI(t, err)
			wait("enter local selector", "2")
			updated.Labels["fixture"] = "other"
			_, err = nodes.Update(ctx, updated, metav1.UpdateOptions{})
			checkAPI(t, err)
			wait("leave server selection", "1")
			checkAPI(t, nodes.Delete(ctx, active.Name, metav1.DeleteOptions{}))
			wait("last match removed", "0")
		})
	}
}
