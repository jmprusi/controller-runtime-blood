package main

import (
	"strings"
	"testing"
)

const configFixture = `apiVersion: v1
kind: Config
clusters:
- name: local
  cluster:
    server: https://[::1]:8443
    insecure-skip-tls-verify: false
    certificate-authority: certs/ca.pem
- name: embedded
  cluster:
    server: https://example.test
    certificate-authority-data: Y2E=
contexts:
- name: one
  context: {cluster: local, user: rotating, namespace: ignored}
- name: two
  context: {cluster: embedded, user: inline}
current-context: one
users:
- name: rotating
  user: {tokenFile: ./token}
- name: inline
  user: {token: fixture-opaque}
- name: unused
  user: {exec: {command: ignored}}
`

func TestKubeconfigSelection(t *testing.T) {
	k := Kubeconfig{Path: "fixture/config"}
	cfg, err := k.parse([]byte(configFixture))
	if err != nil || cfg.endpoint != "https://[::1]:8443" || cfg.caFile != "fixture/certs/ca.pem" || cfg.tokenFile != "fixture/token" || cfg.token != "" {
		t.Fatal("failed to select relative credentials")
	}
	cfg, err = k.parse([]byte(strings.Replace(configFixture, "https://[::1]:8443", "https://[::1]:8443/", 1)))
	if err != nil || cfg.endpoint != "https://[::1]:8443" {
		t.Fatal("a root slash should normalize to the HTTPS origin")
	}
	k.Context = "two"
	cfg, err = k.parse([]byte(configFixture))
	if err != nil || cfg.endpoint != "https://example.test" || string(cfg.caData) != "ca" || cfg.tokenFile != "" || cfg.token != "fixture-opaque" {
		t.Fatal("failed to select embedded credentials")
	}
}

func TestKubeconfigUnsafeOrAmbiguous(t *testing.T) {
	k := Kubeconfig{Path: "fixture/config"}
	for _, tc := range [][2]string{
		{"tokenFile: ./token", "tokenFile: ./token, as: other"},
		{"tokenFile: ./token", "token: true"},
		{"tokenFile: ./token", "token: null"},
		{"tokenFile: ./token", "token: '123 456'"},
		{"tokenFile: ./token", "token: '" + strings.Repeat("x", 65537) + "'"},
		{"tokenFile: ./token", "token: !!str fake"},
		{"current-context: one", "current-context: &active one\nother: *active"},
		{"current-context: one", "current-context: one\ncurrent-context: two"},
		{"insecure-skip-tls-verify: false", "insecure-skip-tls-verify: 'false'"},
		{"insecure-skip-tls-verify: false", "proxy-url: https://proxy.invalid"},
		{"https://[::1]:8443", "https://[127.0.0.1]"},
		{"https://[::1]:8443", "https://::1"},
		{"https://[::1]:8443", "https://127.0x1"},
		{"https://[::1]:8443", "https://host:0"},
		{"https://[::1]:8443", "https://host/path"},
		{"https://[::1]:8443", "https://host//"},
		{"kind: Config", "kind: Config\nextra: " + strings.Repeat("[", 70) + strings.Repeat("]", 70)},
	} {
		raw := strings.Replace(configFixture, tc[0], tc[1], 1)
		if _, err := k.parse([]byte(raw)); err != errKubeconfig {
			t.Errorf("did not reject unsafe configuration change to %q with a redacted error", tc[0])
		}
	}
}
