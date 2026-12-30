package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/client-go/tools/clientcmd"
)

func writeKubeSource(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte("apiVersion: v1\nkind: Config\n"+body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestKubeconfigListUpstream(t *testing.T) {
	paths := []string{
		writeKubeSource(t, `current-context: ""
contexts:
- name: picked
  context: {cluster: primary, user: rotating}
users: null
`),
		writeKubeSource(t, `current-context: picked
clusters:
- name: primary
  cluster: {server: "https://local.test", certificate-authority: certs/ca.pem}
`),
		writeKubeSource(t, `current-context: alternate
users:
- name: rotating
  user: {tokenFile: ./tokens/token}
`),
		writeKubeSource(t, `contexts:
- name: picked
  context: {cluster: secondary, user: embedded}
- name: alternate
  context: {cluster: secondary, user: embedded}
clusters:
- name: primary
  cluster: {server: "https://ignored.test", certificate-authority-data: Y2E=}
- name: secondary
  cluster: {server: "https://secondary.test", certificate-authority-data: Y2E=}
users:
- name: rotating
  user: {token: ignored}
- name: embedded
  user: {token: alternate-token}
`),
	}
	// No defaults or migration rules: only the supplied temporary fixtures.
	rules := clientcmd.ClientConfigLoadingRules{Precedence: paths}
	upstream, err := rules.Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "alternate"} {
		got, err := connectionFor("kubeconfig", "", "", Kubeconfig{Paths: paths, Context: name})
		if err != nil {
			t.Fatal(err)
		}
		if name == "" {
			name = upstream.CurrentContext
		}
		ctx := upstream.Contexts[name]
		cluster, user := upstream.Clusters[ctx.Cluster], upstream.AuthInfos[ctx.AuthInfo]
		if got.endpoint != cluster.Server || got.caFile != cluster.CertificateAuthority || string(got.caData) != string(cluster.CertificateAuthorityData) ||
			got.token != user.Token || got.tokenFile != user.TokenFile {
			t.Fatalf("selection for %s differs from pinned client-go", name)
		}
	}
}

func TestKubeconfigListUnsafeOrIncomplete(t *testing.T) {
	base := writeKubeSource(t, `current-context: chosen
contexts: [{name: chosen, context: {cluster: local, user: bearer}}]
clusters: [{name: local, cluster: {server: "https://local.test", certificate-authority: ca.pem}}]
users: [{name: bearer, user: {token: test-only}}]
`)
	for _, partial := range []string{
		"contexts: [{name: chosen, context: {cluster: local}}]",
		`clusters: [{name: local, cluster: {server: "https://local.test"}}]`,
		"users: [{name: bearer, user: {}}]",
		"users: [{name: bearer, user: {exec: {command: ignored}}}]",
		"current-context: missing",
	} {
		first := writeKubeSource(t, partial)
		if _, err := connectionFor("kubeconfig", "", "", Kubeconfig{Paths: []string{first, base}}); err != errKubeconfig {
			t.Error("allowed fallback to a shadowed entry")
		}
		if _, err := connectionFor("kubeconfig", "", "", Kubeconfig{Paths: []string{base, first}}); err != nil {
			t.Error("ignored lower-priority entry affected selection")
		}
	}
	for _, raw := range []string{
		"current-context: true", "users: {}", "clusters: [bad]", "contexts: [{name: ignored, context: invalid}]",
		"users: [{name: bearer, user: {}}, {name: bearer, user: {}}]",
		"other: &bad fake\ncopy: *bad", "users: []\nusers: []",
	} {
		path := writeKubeSource(t, raw)
		if _, err := connectionFor("kubeconfig", "", "", Kubeconfig{Paths: []string{base, path}}); err != errKubeconfig {
			t.Errorf("accepted malformed lower-priority file: %q", raw)
		}
	}
	maxPaths := strings.Split(strings.Repeat(base+":", 15)+base, ":")
	if _, err := connectionFor("kubeconfig", "", "", Kubeconfig{Paths: maxPaths}); err != nil {
		t.Fatal(err)
	}
	for _, selector := range []Kubeconfig{
		{Path: base, Paths: []string{base}}, {Paths: []string{base, ""}}, {Paths: append(maxPaths, base)},
		{Paths: []string{base, filepath.Join(t.TempDir(), "missing")}},
	} {
		if _, err := connectionFor("kubeconfig", "", "", selector); err == nil {
			t.Error("invalid selector succeeded")
		}
	}
}
