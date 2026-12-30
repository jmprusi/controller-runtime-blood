//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	auth "k8s.io/api/authentication/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	kubeconfig "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// Only local, freshly generated certificates may be written here. File mode
// deliberately uses paths relative to the selected config, outside the cwd.
func writeCertificateConfig(t *testing.T, cfg *rest.Config, path string, files bool) {
	t.Helper()
	host, err := url.Parse(cfg.Host)
	if err != nil || len(cfg.CAData) == 0 || len(cfg.CertData) == 0 || len(cfg.KeyData) == 0 ||
		host.Scheme != "https" || !net.ParseIP(host.Hostname()).IsLoopback() || host.Port() == "" || host.User != nil || cfg.BearerToken != "" {
		t.Fatal("expected a disposable loopback control plane and an ephemeral certificate")
	}
	cluster := &kubeconfig.Cluster{Server: cfg.Host}
	user := &kubeconfig.AuthInfo{}
	if files {
		cluster.CertificateAuthority = "ca.crt"
		user.ClientCertificate = "user.crt"
		user.ClientKey = "user.key"
		for name, data := range map[string][]byte{"ca.crt": cfg.CAData, "user.crt": cfg.CertData, "user.key": cfg.KeyData} {
			checkAPI(t, os.WriteFile(filepath.Join(filepath.Dir(path), name), data, 0600))
		}
	} else {
		cluster.CertificateAuthorityData = cfg.CAData
		user.ClientCertificateData = cfg.CertData
		user.ClientKeyData = cfg.KeyData
	}
	spec := kubeconfig.NewConfig()
	spec.Clusters["test"] = cluster
	spec.AuthInfos["test"] = user
	spec.Contexts["test"] = &kubeconfig.Context{Cluster: "test", AuthInfo: "test"}
	spec.CurrentContext = "test"
	checkAPI(t, clientcmd.WriteToFile(*spec, path))
}

// Give each process a user and group of its own. Only the group can perform
// the operator's writes. There is no service account token in this fixture.
func certificateOperator(t *testing.T, cfg *rest.Config, env *envtest.Environment, ns string, rules []rbac.PolicyRule) *testCluster {
	t.Helper()
	ctx := t.Context()
	admin, err := kubernetes.NewForConfig(cfg)
	checkAPI(t, err)
	dyn, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	user, err := env.AddUser(envtest.User{Name: ns, Groups: []string{"team-" + ns}}, nil)
	checkAPI(t, err)
	_, err = admin.CoreV1().Namespaces().Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	checkAPI(t, err)
	role, err := admin.RbacV1().Roles(ns).Create(ctx, &rbac.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "operator"}, Rules: rules,
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	_, err = admin.RbacV1().RoleBindings(ns).Create(ctx, &rbac.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: role.Name},
		RoleRef:    rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: role.Name},
		Subjects:   []rbac.Subject{{APIGroup: rbac.GroupName, Kind: "Group", Name: "team-" + ns}},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	c := &testCluster{admin: admin, dir: t.TempDir(), ns: ns, cfg: user.Config(),
		greetings: dyn.Resource(schema.GroupVersionResource{Group: "lab.example", Version: "v1", Resource: "greetings"}).Namespace(ns)}
	c.awaitScopedPermissions(t)
	return c
}

func (c *testCluster) assertCertificatePrincipal(t *testing.T, binary string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var review auth.SelfSubjectReview
	if binary == "upstream" {
		client, err := kubernetes.NewForConfig(c.cfg)
		checkAPI(t, err)
		who, err := client.AuthenticationV1().SelfSubjectReviews().Create(ctx, &review, metav1.CreateOptions{})
		checkAPI(t, err)
		review = *who
	} else {
		cmd := c.configured(ctx, binary, "client", "kubeconfig", "create", "authentication.k8s.io/v1", "SelfSubjectReview", "--http2")
		cmd.Stdin = strings.NewReader(`{"apiVersion":"authentication.k8s.io/v1","kind":"SelfSubjectReview"}`)
		out, err := cmd.Output()
		if err != nil || json.Unmarshal(out, &review) != nil {
			t.Fatalf("request for client certificate identity failed: %v", err)
		}
		cmd = c.configured(ctx, binary, "client", "kubeconfig", "list", "v1", "ConfigMap", "--namespace=default", "--status-json")
		var diag bytes.Buffer
		cmd.Stderr = &diag
		out, err = cmd.Output()
		var status metav1.Status
		if err == nil || len(out) != 0 || json.Unmarshal(diag.Bytes(), &status) != nil || status.Code != 403 || !strings.Contains(status.Message, c.ns) {
			t.Fatal("expected a forbidden cross-namespace request attributed to the certificate user")
		}
	}
	info := review.Status.UserInfo
	if info.Username != c.ns || !slices.Contains(info.Groups, "team-"+c.ns) || slices.Contains(info.Groups, "system:masters") {
		t.Fatalf("unexpected API subject %q with groups %v", info.Username, info.Groups)
	}
}

func TestKubernetesClientCertificate(t *testing.T) {
	cfg, env := startDisposableAPI(t, nil)
	const lock = "cert-controller"
	rules := append(greetingPermissions(),
		rbac.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"create", "get", "patch", "update"}},
		rbac.PolicyRule{APIGroups: []string{"", "events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch", "update"}},
	)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			c := certificateOperator(t, cfg, env, "x509-"+binary, rules)
			endpoint, disconnect := interruptibleAPI(t, c.cfg.Host)
			c.cfg = rest.CopyConfig(c.cfg)
			c.cfg.Host = endpoint
			path := filepath.Join(c.dir, "operator.yaml")
			var upstream func(context.Context) error
			if binary == "upstream" {
				c.assertCertificatePrincipal(t, binary)
				upstream = func(ctx context.Context) error {
					return runUpstreamGreeting(ctx, c.cfg, manager.Options{
						LeaderElection: true, LeaderElectionID: lock, LeaderElectionNamespace: c.ns, LeaderElectionReleaseOnCancel: true,
					}, c.ns)
				}
			} else {
				if binary != "greeting" {
					writeCertificateConfig(t, c.cfg, path, false)
					c.assertCertificatePrincipal(t, binary)
				}
				writeCertificateConfig(t, c.cfg, path, true)
				if binary != "greeting" {
					c.assertCertificatePrincipal(t, binary)
				}
			}
			interrupt := func() {
				// Loading an identity once makes it independent of later file
				// changes, including while reconnecting and releasing the lock.
				if binary != "upstream" {
					for _, file := range []string{"user.crt", "user.key"} {
						checkAPI(t, os.Rename(filepath.Join(c.dir, file), filepath.Join(c.dir, file+".offline")))
					}
				}
				if disconnect() == 0 {
					t.Fatal("expected live TLS watch connections")
				}
			}
			c.exerciseOperatorWithHook(t, binary, upstream, "kubeconfig", c.configured, interrupt, "--http2",
				"--leader-elect", "--leader-election-id="+lock, "--leader-election-namespace="+c.ns,
				"--leader-election-identity="+binary, "--leader-election-release-on-cancel")
			// A graceful stop must retain the identity for the final Lease
			// write, even though worker clients and informers have stopped.
			lease, err := c.admin.CoordinationV1().Leases(c.ns).Get(t.Context(), lock, metav1.GetOptions{})
			checkAPI(t, err)
			state := lease.Spec
			if state.HolderIdentity == nil || *state.HolderIdentity != "" || state.LeaseDurationSeconds == nil ||
				*state.LeaseDurationSeconds != 1 || state.LeaseTransitions == nil || *state.LeaseTransitions != 0 {
				t.Fatalf("certificate-authenticated Lease not released: %+v", state)
			}
			// client-go publishes a final Event asynchronously after the
			// manager returns. Keep the TLS relay alive for that last write.
			if binary == "upstream" {
				awaitLeaderStoppedEvent(t, c, lock)
			}
		})
	}
}

func awaitLeaderStoppedEvent(t *testing.T, c *testCluster, lock string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		events, err := c.admin.CoreV1().Events(c.ns).List(ctx, metav1.ListOptions{})
		checkAPI(t, err)
		for _, event := range events.Items {
			if event.InvolvedObject.Name == lock && event.Reason == "LeaderElection" && strings.HasSuffix(event.Message, " stopped leading") {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("upstream client did not finish its final election Event")
		case <-time.After(25 * time.Millisecond):
		}
	}
}
