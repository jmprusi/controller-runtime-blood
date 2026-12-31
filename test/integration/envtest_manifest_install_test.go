//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/discovery"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// Exercise the pinned upstream installer with the same file layout, GVKs
// and version transition as the standalone Blood envtest client.
func TestKubernetesEnvtestManifestInstall(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "manifests")
	checkAPI(t, os.MkdirAll(filepath.Join(dir, "nested"), 0700))
	write := func(name, contents string) string {
		t.Helper()
		path := filepath.Join(root, name)
		checkAPI(t, os.WriteFile(path, []byte(contents), 0600))
		return path
	}
	const note = `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: notes.lab.example
  labels:
    fixture: first
spec:
  group: lab.example
  names:
    kind: Note
    plural: notes
  scope: Namespaced
  versions:
  - name: v1
    served: true
    storage: true
    schema:
      openAPIV3Schema:
        type: object
`
	write("manifests/10-initial.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: skip\n---\n"+note)
	write("manifests/20-winner.yml", strings.Replace(note, "first", "last", 1))
	write("manifests/30-extra.json", `{"apiVersion":"apiextensions.k8s.io/v1","kind":"CustomResourceDefinition","metadata":{"name":"tags.lab.example"},"spec":{"group":"lab.example","names":{"kind":"Tag","plural":"tags"},"scope":"Namespaced","versions":[{"name":"v1","served":true,"storage":true,"schema":{"openAPIV3Schema":{"type":"object"}}}]}}`)
	write("manifests/nested/ignored.yaml", "invalid: [")
	write("manifests/ignored.txt", "invalid: [")
	missing := filepath.Join(root, "missing")
	bad := write("broken.yaml", "invalid: [")
	for _, path := range []string{missing, bad} {
		opts := envtest.CRDInstallOptions{Paths: []string{path}, ErrorIfPathMissing: true}
		if err := envtest.ReadCRDFiles(&opts); err == nil {
			t.Fatalf("expected a read error for %s", path)
		}
	}
	opts := envtest.CRDInstallOptions{Paths: []string{missing, dir}}
	checkAPI(t, envtest.ReadCRDFiles(&opts))
	find := func(defs []*ext.CustomResourceDefinition, name string) *ext.CustomResourceDefinition {
		t.Helper()
		for _, def := range defs {
			if def.Name == name {
				return def
			}
		}
		t.Fatalf("missing CRD %s", name)
		return nil
	}
	const name = "notes.lab.example"
	if len(opts.CRDs) != 2 || find(opts.CRDs, name).Labels["fixture"] != "last" {
		t.Fatal("expected exactly two CRDs with the last Note manifest winning")
	}
	update := find(opts.CRDs, name).DeepCopy()
	beta := update.Spec.Versions[0]
	beta.Name, beta.Storage = "v1beta1", false
	update.Spec.Versions = append(update.Spec.Versions, beta)
	raw, err := json.Marshal(update)
	checkAPI(t, err)
	upgrade := write("upgrade.json", string(raw))

	cfg, _ := startDisposableAPI(t, nil)
	client, err := discovery.NewDiscoveryClientForConfig(cfg)
	checkAPI(t, err)
	discovered := func(gv, name string) {
		t.Helper()
		list, err := client.ServerResourcesForGroupVersion(gv)
		checkAPI(t, err)
		for _, resource := range list.APIResources {
			if resource.Name == name && resource.Namespaced {
				return
			}
		}
		t.Fatalf("%s missing from %s after successful install", name, gv)
	}
	created, err := envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: opts.Paths})
	checkAPI(t, err)
	initial := find(created, name)
	if len(created) != 2 || initial.UID == "" || initial.Labels["fixture"] != "last" || len(initial.Spec.Versions) != 1 {
		t.Fatal("unexpected initial installation")
	}
	discovered("lab.example/v1", "tags")
	discovered("lab.example/v1", "notes")
	changed, err := envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: []string{upgrade}, ErrorIfPathMissing: true})
	checkAPI(t, err)
	if len(changed) != 1 || changed[0].UID != initial.UID || changed[0].ResourceVersion == initial.ResourceVersion {
		t.Fatal("expected update in place with a new resource version")
	}
	discovered("lab.example/v1", "notes")
	discovered("lab.example/v1beta1", "notes")

	// Supply a new in-memory CRD before a file defining an existing
	// resource. Both must become discoverable in a single install.
	inline := find(opts.CRDs, "tags.lab.example").DeepCopy()
	inline.Name = "meters.lab.example"
	inline.Spec.Names.Kind, inline.Spec.Names.Plural = "Meter", "meters"
	mixed, err := envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{
		CRDs:  []*ext.CustomResourceDefinition{inline},
		Paths: []string{filepath.Join(dir, "30-extra.json")}, ErrorIfPathMissing: true,
	})
	checkAPI(t, err)
	if len(mixed) != 2 || mixed[0].Name != "meters.lab.example" || mixed[0].UID == "" ||
		mixed[1].Name != "tags.lab.example" || mixed[1].UID != find(created, "tags.lab.example").UID {
		t.Fatal("expected an inline creation followed by an in-place update from disk")
	}
	discovered("lab.example/v1", "meters")
	discovered("lab.example/v1", "tags")
	checkAPI(t, envtest.UninstallCRDs(cfg, envtest.CRDInstallOptions{CRDs: mixed[:1]}))

	// Delete only the selected definition. A second call after the object
	// has gone must succeed without touching the other installation.
	remove := envtest.CRDInstallOptions{CRDs: changed}
	checkAPI(t, envtest.UninstallCRDs(cfg, remove))
	extensions, err := extclient.NewForConfig(cfg)
	checkAPI(t, err)
	defs := extensions.ApiextensionsV1().CustomResourceDefinitions()
	checkAPI(t, wait.PollUntilContextTimeout(t.Context(), 50*time.Millisecond, 10*time.Second, true, func(ctx context.Context) (bool, error) {
		_, err := defs.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}))
	checkAPI(t, envtest.UninstallCRDs(cfg, remove))
	tag, err := defs.Get(t.Context(), "tags.lab.example", metav1.GetOptions{})
	checkAPI(t, err)
	if tag.UID != find(created, tag.Name).UID || tag.DeletionTimestamp != nil {
		t.Fatal("uninstall affected an unrelated CRD")
	}
}
