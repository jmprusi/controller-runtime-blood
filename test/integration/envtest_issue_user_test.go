//go:build envtest

package integration

import (
	"bytes"
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	auth "k8s.io/api/authentication/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestKubernetesEnvtestIssueUser(t *testing.T) {
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "absent"))
	cfg, env := startDisposableAPI(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// Keep snapshots of the credentials already in use. A second issuance
	// must leave both earlier identities usable on the same live server.
	host, ca := cfg.Host, bytes.Clone(cfg.CAData)
	var issued []struct{ cert, key []byte }
	client := func(c *rest.Config) *kubernetes.Clientset {
		t.Helper()
		if c == nil || c.Host != host || c.Insecure || len(ca) == 0 || !bytes.Equal(c.CAData, ca) ||
			len(c.CertData) == 0 || len(c.KeyData) == 0 || c.BearerToken != "" || c.BearerTokenFile != "" {
			t.Fatal("expected a certificate client on the original verified endpoint")
		}
		for _, prior := range issued {
			if bytes.Equal(c.CertData, prior.cert) || bytes.Equal(c.KeyData, prior.key) {
				t.Fatal("issued client reused existing credentials")
			}
		}
		issued = append(issued, struct{ cert, key []byte }{bytes.Clone(c.CertData), bytes.Clone(c.KeyData)})
		k, err := kubernetes.NewForConfig(c)
		if err != nil {
			t.Fatal("cannot construct local certificate client")
		}
		return k
	}
	identity := func(k *kubernetes.Clientset, name string, groups ...string) {
		t.Helper()
		got, err := k.AuthenticationV1().SelfSubjectReviews().Create(ctx, &auth.SelfSubjectReview{}, metav1.CreateOptions{})
		checkAPI(t, err)
		info := got.Status.UserInfo
		want := append(groups, "system:authenticated")
		slices.Sort(want)
		slices.Sort(info.Groups)
		if info.Username != name || !slices.Equal(info.Groups, want) {
			t.Fatalf("unexpected authenticated user or groups for %s", name)
		}
	}
	const ns = "default"
	admin := client(cfg)
	identity(admin, "admin", "system:masters")
	create := func(name string) *core.ConfigMap {
		t.Helper()
		obj, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, &core.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: name},
		}, metav1.CreateOptions{})
		checkAPI(t, err)
		if obj.UID == "" {
			t.Fatal("test object has no UID")
		}
		return obj
	}
	sentinel, private := create("sentinel"), create("private")
	get := func(ctx context.Context, k *kubernetes.Clientset, obj *core.ConfigMap) error {
		t.Helper()
		row, err := k.CoreV1().ConfigMaps(ns).Get(ctx, obj.Name, metav1.GetOptions{})
		if err == nil && row.UID != obj.UID {
			t.Fatalf("original %s was replaced", obj.Name)
		}
		return err
	}
	forbidden := func(k *kubernetes.Clientset, obj *core.ConfigMap) {
		t.Helper()
		if !apierrors.IsForbidden(get(ctx, k, obj)) {
			t.Fatalf("expected forbidden GET for %s", obj.Name)
		}
	}

	analystUser, err := env.AddUser(envtest.User{Name: "analyst", Groups: []string{"team-blue", "observers"}}, nil)
	checkAPI(t, err)
	analyst := client(analystUser.Config())
	identity(analyst, "analyst", "team-blue", "observers")
	forbidden(analyst, sentinel)
	role, err := admin.RbacV1().Roles(ns).Create(ctx, &rbac.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "read-sentinel"},
		Rules: []rbac.PolicyRule{{
			APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"},
			ResourceNames: []string{sentinel.Name},
		}},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	_, err = admin.RbacV1().RoleBindings(ns).Create(ctx, &rbac.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: role.Name},
		RoleRef:    rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: role.Name},
		Subjects:   []rbac.Subject{{APIGroup: rbac.GroupName, Kind: "Group", Name: "team-blue"}},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	checkAPI(t, wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		err := get(ctx, analyst, sentinel)
		if apierrors.IsForbidden(err) {
			return false, nil
		}
		return err == nil, err
	}))

	// Issue another user only after the grant is effective. Sharing the
	// observers group must not confer the team-blue permission.
	other, err := env.AddUser(envtest.User{Name: "outsider", Groups: []string{"observers"}}, nil)
	checkAPI(t, err)
	outsider := client(other.Config())
	identity(outsider, "outsider", "observers")
	forbidden(outsider, sentinel)
	identity(analyst, "analyst", "team-blue", "observers")
	checkAPI(t, get(ctx, analyst, sentinel))
	forbidden(analyst, private)
	identity(admin, "admin", "system:masters")
	checkAPI(t, get(ctx, admin, sentinel))
	checkAPI(t, get(ctx, admin, private))
	for i, c := range []*rest.Config{cfg, analystUser.Config()} {
		if c.Host != host || !bytes.Equal(c.CAData, ca) || !bytes.Equal(c.CertData, issued[i].cert) || !bytes.Equal(c.KeyData, issued[i].key) {
			t.Fatal("late user issuance mutated prior connection settings")
		}
	}
}
