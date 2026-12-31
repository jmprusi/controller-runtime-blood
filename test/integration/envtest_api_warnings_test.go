//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Unknown fields give us a real Warning header without an admission fixture.
// A strict override must fail, an ignored one must succeed silently and the
// default mode must still be in effect on the last request.
type validationWarnings struct {
	Warnings       []string `json:"warnings"`
	StrictRejected bool     `json:"strict_rejected"`
	OtherWarnings  int      `json:"other_warnings"`
}

func upstreamValidationWarnings(t *testing.T, ctx context.Context, cfg *rest.Config, ns string) validationWarnings {
	t.Helper()
	sink := &admissionWarnings{}
	cfg = rest.CopyConfig(cfg)
	cfg.WarningHandlerWithContext = sink
	api, err := client.New(cfg, client.Options{FieldValidation: "Warn"})
	checkAPI(t, err)
	patch := func(mode string) error {
		obj := &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: ns}}
		opts := []client.PatchOption{client.DryRunAll}
		if mode != "" {
			opts = append(opts, client.FieldValidation(mode))
		}
		err := api.Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte(`{"data":{"state":"preview"},"unexpectedField":"fixture"}`)), opts...)
		if err == nil && obj.Data["state"] != "preview" {
			t.Fatal("missing dry-run result")
		}
		return err
	}
	checkAPI(t, patch(""))
	first := sink.take()
	// The API reports a merge patch with an unknown field as 422 Invalid.
	// Do not accept an unrelated failure such as a transport or RBAC error.
	strict, isStatus := patch("Strict").(*apierrors.StatusError)
	rejected := isStatus && strict.ErrStatus.Code == 422 && apierrors.IsInvalid(strict)
	checkAPI(t, patch("Ignore"))
	extra := len(sink.take())
	checkAPI(t, patch(""))
	return validationWarnings{Warnings: append(first, sink.take()...), StrictRejected: rejected, OtherWarnings: extra}
}

func TestKubernetesAPIWarnings(t *testing.T) {
	cfg, _ := startControlPlane(t)
	// Both the queued consumer and the synchronous handler must have
	// observed each warning by the time its dry-run call returns.
	for _, consumer := range []struct{ name, flag string }{
		{"upstream", ""},
		{"bloodclient", "--validation-warnings"},
		{"callback", "--validation-callback"},
	} {
		t.Run(consumer.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "warnings-"+consumer.name, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"}},
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{"demo"}, Verbs: []string{"patch"}},
			})
			maps := c.admin.CoreV1().ConfigMaps(c.ns)
			original, err := maps.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "demo"}, Data: map[string]string{"state": "original"}}, metav1.CreateOptions{})
			checkAPI(t, err)
			trace, front := proxyKubeconfigProtocol(t, c, true)
			var seen validationWarnings
			if consumer.flag == "" {
				seen = upstreamValidationWarnings(t, ctx, front, c.ns)
			} else {
				cmd := c.configured(ctx, "bloodclient", consumer.flag)
				cmd.Stdin = strings.NewReader(c.ns)
				var stderr bytes.Buffer
				cmd.Stderr = &stderr
				result, err := cmd.Output()
				if err != nil || stderr.Len() != 0 {
					t.Fatalf("warning consumer failed or logged diagnostics (exit %v, %d stderr bytes)", err, stderr.Len())
				}
				checkAPI(t, json.Unmarshal(result, &seen))
			}
			const want = `unknown field "unexpectedField"`
			if !seen.StrictRejected || seen.OtherWarnings != 0 || len(seen.Warnings) != 2 || seen.Warnings[0] != want || seen.Warnings[1] != want {
				t.Fatalf("unexpected validation results: strict rejected=%t, notices=%d, extra=%d", seen.StrictRejected, len(seen.Warnings), seen.OtherWarnings)
			}
			path := "/api/v1/namespaces/" + c.ns + "/configmaps/demo"
			if trace.count("PATCH "+path) != 4 || trace.count("GET "+path) != 0 {
				t.Fatal("expected exactly four patches and no object reads")
			}
			saved, err := maps.Get(ctx, "demo", metav1.GetOptions{})
			checkAPI(t, err)
			if saved.ResourceVersion != original.ResourceVersion || saved.Data["state"] != "original" {
				t.Fatal("dry-run changes persisted")
			}
		})
	}
}
