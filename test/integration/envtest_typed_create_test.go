//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The tested identity can only create. Reads in assertions use the separate
// harness identity. Admission results must come from the POST response.
func TestKubernetesTypedCreate(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			c := createScopedOperator(t, cfg, "new-"+binary, []rbac.PolicyRule{{
				APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"create"},
			}})
			c.awaitConfigMapAccess(t, "create", "")
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			const manager = "assignment-controller"
			const validation = "Strict"
			const input = `{"metadata":{"labels":{"source":"external"},"annotations":{"dispatched-by":"worker"}},"data":{"message":"café 🌎"}}`
			var fields core.ConfigMap
			checkAPI(t, json.Unmarshal([]byte(input), &fields))
			var api client.Client
			if binary == "upstream" {
				var err error
				api, err = client.New(c.cfg, client.Options{})
				checkAPI(t, err)
			}
			create := func(name, prefix string, dry bool) *core.ConfigMap {
				t.Helper()
				if binary == "upstream" {
					obj := fields.DeepCopy()
					obj.Namespace, obj.Name, obj.GenerateName = c.ns, name, prefix
					opts := &client.CreateOptions{FieldManager: manager, FieldValidation: validation}
					if dry {
						opts.DryRun = []string{metav1.DryRunAll}
					}
					err := api.Create(ctx, obj, opts)
					if apierrors.IsAlreadyExists(err) {
						return nil
					}
					checkAPI(t, err)
					return obj
				}
				command := c.configured(ctx, binary, "--typed-create")
				body, err := json.Marshal(map[string]any{
					"ns": c.ns, "name": name, "generate": prefix, "desired": input,
					"manager": manager, "validation": validation, "dry": dry,
				})
				checkAPI(t, err)
				command.Stdin = bytes.NewReader(body)
				out, err := command.CombinedOutput()
				if err != nil {
					t.Fatalf("typed create: %v %s", err, out)
				}
				if string(out) == "conflict" {
					return nil
				}
				var pair struct{ Observed, Value string }
				if err = json.Unmarshal(out, &pair); err != nil {
					t.Fatalf("result %s: %v", out, err)
				}
				var raw, typed core.ConfigMap
				checkAPI(t, json.Unmarshal([]byte(pair.Observed), &raw))
				checkAPI(t, json.Unmarshal([]byte(pair.Value), &typed))
				if raw.APIVersion != "v1" || raw.Kind != "ConfigMap" ||
					raw.Name != typed.Name || raw.GenerateName != typed.GenerateName || raw.Namespace != typed.Namespace ||
					raw.UID != typed.UID || raw.ResourceVersion != typed.ResourceVersion ||
					!maps.Equal(raw.Data, typed.Data) || !maps.Equal(raw.Labels, typed.Labels) || !maps.Equal(raw.Annotations, typed.Annotations) ||
					len(typed.ManagedFields) != 0 || !typed.CreationTimestamp.IsZero() {
					t.Fatalf("unexpected typed projection %s\nraw %s", pair.Value, pair.Observed)
				}
				return &raw
			}
			cms := c.admin.CoreV1().ConfigMaps(c.ns)
			seen := map[string]bool{}
			for _, tc := range []struct {
				name, prefix string
				dry          bool
			}{
				{"named", "", true}, {"", "batch-", true}, {"named", "", false}, {"", "batch-", false}, {"", "batch-", false},
			} {
				got := create(tc.name, tc.prefix, tc.dry)
				if got == nil || got.Namespace != c.ns || got.UID == "" || got.CreationTimestamp.IsZero() ||
					got.GenerateName != tc.prefix || (tc.name != "" && got.Name != tc.name) ||
					(tc.prefix != "" && (!strings.HasPrefix(got.Name, tc.prefix) || got.Name == tc.prefix)) ||
					!maps.Equal(got.Data, fields.Data) || !maps.Equal(got.Labels, fields.Labels) || !maps.Equal(got.Annotations, fields.Annotations) ||
					len(got.ManagedFields) != 1 || got.ManagedFields[0].Manager != manager {
					t.Fatalf("unexpected response for %+v: %+v", tc, got)
				}
				stored, err := cms.Get(ctx, got.Name, metav1.GetOptions{})
				if tc.dry {
					if !apierrors.IsNotFound(err) || got.ResourceVersion != "" {
						t.Fatalf("dry run persisted %s (revision %q): %v", got.Name, got.ResourceVersion, err)
					}
					continue
				}
				checkAPI(t, err)
				if seen[got.Name] || stored.UID != got.UID || stored.ResourceVersion != got.ResourceVersion || !maps.Equal(stored.Data, got.Data) {
					t.Fatalf("unexpected persisted identity or data for %s", got.Name)
				}
				seen[got.Name] = true
			}
			if got := create("named", "", false); got != nil {
				t.Fatal("duplicate named create did not report conflict")
			}
			list, err := cms.List(ctx, metav1.ListOptions{LabelSelector: "source=external"})
			checkAPI(t, err)
			if len(list.Items) != 3 {
				t.Fatalf("expected exactly three objects, found %d", len(list.Items))
			}
		})
	}
}
