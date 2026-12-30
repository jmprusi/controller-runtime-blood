//go:build envtest || bloodenvtest

package integration

import (
	"context"
	"fmt"
	"slices"
	"time"

	auth "k8s.io/api/authentication/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Both supervisors run this unchanged contract on a fresh API. Verify the
// authenticated principal, its effective groups and actual authorization.
func verifyFixtureUsers(ctx context.Context, adminConfig, writerConfig, readerConfig *rest.Config) error {
	admin, err := kubernetes.NewForConfig(adminConfig)
	if err != nil {
		return err
	}
	writer, err := kubernetes.NewForConfig(writerConfig)
	if err != nil {
		return err
	}
	reader, err := kubernetes.NewForConfig(readerConfig)
	if err != nil {
		return err
	}
	for _, tc := range []struct {
		client   *kubernetes.Clientset
		username string
		groups   []string
	}{
		{writer, "writer", []string{"operators", "system:authenticated", "team-a"}},
		{reader, "reader", []string{"system:authenticated"}},
	} {
		review, err := tc.client.AuthenticationV1().SelfSubjectReviews().Create(ctx, &auth.SelfSubjectReview{}, metav1.CreateOptions{})
		if err != nil {
			return fmt.Errorf("review %s: %w", tc.username, err)
		}
		user := review.Status.UserInfo
		slices.Sort(user.Groups)
		if user.Username != tc.username || !slices.Equal(user.Groups, tc.groups) {
			return fmt.Errorf("unexpected identity for %s: %s %v", tc.username, user.Username, user.Groups)
		}
	}
	const ns = "fixture-rbac"
	if _, err := admin.CoreV1().Namespaces().Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
		return err
	}
	write := func(ctx context.Context, c *kubernetes.Clientset, name string) error {
		_, err := c.CoreV1().ConfigMaps(ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
		return err
	}
	if err := write(ctx, writer, "before"); !apierrors.IsForbidden(err) {
		return fmt.Errorf("writer before grant, want Forbidden, got %v", err)
	}
	role, err := admin.RbacV1().Roles(ns).Create(ctx, &rbac.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "create-config"},
		Rules:      []rbac.PolicyRule{{Verbs: []string{"create"}, APIGroups: []string{""}, Resources: []string{"configmaps"}}},
	}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	_, err = admin.RbacV1().RoleBindings(ns).Create(ctx, &rbac.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: role.Name},
		Subjects:   []rbac.Subject{{APIGroup: rbac.GroupName, Kind: "Group", Name: "team-a"}},
		RoleRef:    rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: role.Name},
	}, metav1.CreateOptions{})
	if err != nil {
		return err
	}
	err = wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
		err := write(ctx, writer, "granted")
		if apierrors.IsForbidden(err) {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil {
		return fmt.Errorf("writer after grant: %w", err)
	}
	if err := write(ctx, reader, "denied"); !apierrors.IsForbidden(err) {
		return fmt.Errorf("reader after grant, want Forbidden, got %v", err)
	}
	if _, err := writer.CoreV1().ConfigMaps(ns).Get(ctx, "granted", metav1.GetOptions{}); !apierrors.IsForbidden(err) {
		return fmt.Errorf("writer read, want Forbidden, got %v", err)
	}
	return nil
}
