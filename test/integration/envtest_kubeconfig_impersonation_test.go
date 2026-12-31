//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	auth "k8s.io/api/authentication/v1"
	access "k8s.io/api/authorization/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

// The original identity can only list ConfigMaps. A separate reader group
// can only GET one named ConfigMap. A fallback to the original identity would
// therefore make the forbidden request succeed or the allowed read fail.
func TestKubernetesKubeconfigImpersonation(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			ns := "identity-" + binary
			c := createScopedOperator(t, cfg, ns, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list"}},
			})
			c.awaitConfigMapAccess(t, "list", "")
			const name = "settings"
			row, err := c.admin.CoreV1().ConfigMaps(ns).Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: name}, Data: map[string]string{"value": "scoped"},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			username, uid := "reader-"+ns, "fixture-uid-"+ns
			group, other := "readers-"+ns, "reviewers-"+ns
			role, err := c.admin.RbacV1().Roles(ns).Create(ctx, &rbac.Role{
				ObjectMeta: metav1.ObjectMeta{Name: "one-configmap"},
				Rules:      []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{name}, Verbs: []string{"get"}}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			_, err = c.admin.RbacV1().RoleBindings(ns).Create(ctx, &rbac.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: role.Name},
				RoleRef:    rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: role.Name},
				Subjects:   []rbac.Subject{{APIGroup: rbac.GroupName, Kind: "Group", Name: group}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			grant := func(group, resource string, names ...string) rbac.PolicyRule {
				return rbac.PolicyRule{APIGroups: []string{group}, Resources: []string{resource}, ResourceNames: names, Verbs: []string{"impersonate"}}
			}
			const authGroup = "authentication.k8s.io"
			c.bindClusterRules(t, "identity", "greeting-worker",
				grant("", "users", username), grant("", "groups", group, other),
				grant(authGroup, "uids", uid), grant(authGroup, "userextras/scope", "view", "read"))
			awaitMetricsPermission(t, c.cfg, &access.ResourceAttributes{Verb: "impersonate", Resource: "users", Name: username}, true)

			// Start with an unprivileged service account's isolated kubeconfig.
			// The same selected user entry is consumed by all three clients.
			path := filepath.Join(c.dir, "operator.yaml")
			original, err := os.ReadFile(path)
			checkAPI(t, err)
			identity := fmt.Sprintf("    as: %s\n    as-uid: %s\n    as-groups: [%s, %s]\n    as-user-extra:\n      scope: [view, read]\n", username, uid, group, other)
			checkAPI(t, os.WriteFile(path, append(original, identity...), 0600))
			selected, err := clientcmd.BuildConfigFromFlags("", path)
			checkAPI(t, err)
			awaitMetricsPermission(t, selected, &access.ResourceAttributes{Namespace: ns, Verb: "get", Resource: "configmaps", Name: name}, true)
			var who auth.SelfSubjectReview
			var got core.ConfigMap
			if binary == "upstream" {
				api, err := kubernetes.NewForConfig(selected)
				checkAPI(t, err)
				principal, err := api.AuthenticationV1().SelfSubjectReviews().Create(ctx, &who, metav1.CreateOptions{})
				checkAPI(t, err)
				who = *principal
				result, err := api.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				got = *result
				if _, err := api.CoreV1().ConfigMaps(ns).List(ctx, metav1.ListOptions{}); !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), username) {
					t.Fatal("expected a forbidden LIST as the selected reader")
				}
			} else {
				const flag = "--kubeconfig-impersonation"
				cmd := c.configured(ctx, binary, "client", "kubeconfig", "create", "authentication.k8s.io/v1", "SelfSubjectReview", "--http2", flag)
				cmd.Stdin = strings.NewReader(`{"apiVersion":"authentication.k8s.io/v1","kind":"SelfSubjectReview"}`)
				output, err := cmd.Output()
				if err != nil || json.Unmarshal(output, &who) != nil {
					t.Fatalf("identity review failed (exit %v, output bytes %d)", err, len(output))
				}
				output, err = c.configured(ctx, binary, "client", "kubeconfig", "get", "v1", "ConfigMap", "--namespace="+ns, "--name="+name, flag).Output()
				if err != nil || json.Unmarshal(output, &got) != nil {
					t.Fatalf("named read failed (exit %v, output bytes %d)", err, len(output))
				}
				cmd = c.configured(ctx, binary, "client", "kubeconfig", "list", "v1", "ConfigMap", "--namespace="+ns, "--status-json", "--http2", flag)
				var diag bytes.Buffer
				cmd.Stderr = &diag
				output, err = cmd.Output()
				var status metav1.Status
				if err == nil || len(output) != 0 || json.Unmarshal(diag.Bytes(), &status) != nil || status.Code != 403 || !strings.Contains(status.Message, username) {
					t.Fatal("expected a forbidden LIST as the selected reader")
				}
			}
			if got.UID != row.UID || got.Data["value"] != "scoped" {
				t.Fatal("unexpected object from the reader group")
			}
			u := who.Status.UserInfo
			if u.Username != username || u.UID != uid || !slices.Contains(u.Groups, group) || !slices.Contains(u.Groups, other) ||
				!slices.Equal(u.Extra["scope"], auth.ExtraValue{"view", "read"}) {
				t.Fatal("API returned a different identity, groups or extra fields")
			}
			for _, g := range u.Groups {
				if g != group && g != other && g != "system:authenticated" {
					t.Fatal("an unexpected group was present after impersonation")
				}
			}
		})
	}
}
