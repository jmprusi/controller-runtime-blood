//go:build envtest

package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	auth "k8s.io/api/authentication/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func certificateID(t *testing.T, data []byte) string {
	t.Helper()
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		t.Fatal("missing temporary certificate")
	}
	return fmt.Sprintf("X509SHA256=%x", sha256.Sum256(block.Bytes))
}

// A successful reconnect alone would also pass with the original certificate.
// Ask the API server which credential authenticated each actual write. Record
// only metadata for these test users and the two relevant resources.
func TestKubernetesClientCertificateReload(t *testing.T) {
	compareClientCertificateReload(t, false)
}

func compareClientCertificateReload(t *testing.T, proactive bool) {
	t.Helper()
	audit := t.TempDir()
	policy := filepath.Join(audit, "policy.yaml")
	log := filepath.Join(audit, "metadata.jsonl")
	checkAPI(t, os.WriteFile(policy, []byte(`apiVersion: audit.k8s.io/v1
kind: Policy
omitStages: ["RequestReceived"]
rules:
- level: Metadata
  users: ["renew-upstream", "renew-reference", "renew-`+controllerLab+`", "renew-greeting"]
  resources:
  - group: ""
    resources: ["configmaps"]
  - group: lab.example
    resources: ["greetings","greetings/status"]
- level: None
`), 0600))
	cfg, env := startDisposableAPI(t, map[string]string{
		"audit-policy-file": policy, "audit-log-path": log, "audit-log-mode": "blocking", "audit-log-format": "json",
	})
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			c := certificateOperator(t, cfg, env, "renew-"+binary, greetingPermissions())
			renewed, err := env.AddUser(envtest.User{Name: c.ns, Groups: []string{"team-" + c.ns}}, nil)
			checkAPI(t, err)
			next := renewed.Config()
			initialID := certificateID(t, c.cfg.CertData)
			renewedID := certificateID(t, next.CertData)
			if initialID == renewedID || bytes.Equal(c.cfg.KeyData, next.KeyData) {
				t.Fatal("expected a fresh certificate and private key")
			}
			endpoint, disconnect := interruptibleAPI(t, c.cfg.Host)
			c.cfg = rest.CopyConfig(c.cfg)
			c.cfg.Host = endpoint
			path := filepath.Join(c.dir, "operator.yaml")
			writeCertificateConfig(t, c.cfg, path, true)
			publishWebhookSecret(t, c.dir, "initial", c.cfg.CertData, c.cfg.KeyData)
			for _, ext := range []string{"crt", "key"} {
				newLink := filepath.Join(c.dir, ".link")
				checkAPI(t, os.Symlink("..data/tls."+ext, newLink))
				checkAPI(t, os.Rename(newLink, filepath.Join(c.dir, "user."+ext)))
			}
			var upstream func(context.Context) error
			command := c.configured
			if binary == "upstream" && !proactive {
				live := rest.CopyConfig(c.cfg)
				live.CertData, live.KeyData = nil, nil
				live.CertFile, live.KeyFile = filepath.Join(c.dir, "user.crt"), filepath.Join(c.dir, "user.key")
				upstream = func(ctx context.Context) error { return RunUpstreamGreeting(ctx, live, c.ns) }
			}
			flags := []string{"--http2", "--reload-client-certificate"}
			if proactive {
				flags = append(flags, "--client-certificate-refresh-ms=100")
				if binary == "upstream" {
					command = refreshManagerProcess(t, c)
				}
			}
			rotate := func() {
				if proactive {
					waitForClientRotation(t, c, log, initialID, renewedID, next)
					return
				}
				publishWebhookSecret(t, c.dir, "renewed", next.CertData, next.KeyData)
				if binary == "upstream" {
					// client-go v0.37.4 caches loaded file pairs for one second.
					time.Sleep(1100 * time.Millisecond)
				}
				if disconnect() == 0 {
					t.Fatal("expected an authenticated watch to disconnect")
				}
			}
			c.exerciseOperatorWithHook(t, binary, upstream, "kubeconfig", command, rotate, flags...)
			observed := clientCertificateAudit(t, log, c.ns, initialID, renewedID)
			for _, op := range []string{"initial create configmaps", "renewed create configmaps", "renewed delete configmaps", "renewed watch configmaps", "renewed watch greetings"} {
				if observed[op] == 0 {
					t.Errorf("no %s in %v", op, observed)
				}
			}
			if observed["initial delete configmaps"] != 0 {
				t.Error("original credential used after renewal")
			}
			if observed["renewed patch greetings/status"] == 0 && observed["renewed update greetings/status"] == 0 {
				t.Errorf("no status write with the replacement credential in %v", observed)
			}
		})
	}
}

func clientCertificateAudit(t *testing.T, log, username, initialID, renewedID string) map[string]int {
	t.Helper()
	data, err := os.ReadFile(log)
	checkAPI(t, err)
	observed := map[string]int{}
	for line := range bytes.Lines(data) {
		var e struct {
			User           auth.UserInfo
			Stage, Verb    string
			ObjectRef      struct{ Resource, Namespace, Subresource string }
			ResponseStatus struct{ Code int }
		}
		// A concurrent final watch completion may still be in progress.
		if !bytes.HasSuffix(line, []byte("\n")) {
			continue
		}
		checkAPI(t, json.Unmarshal(line, &e))
		if e.User.Username != username || e.ObjectRef.Namespace != username {
			continue
		}
		ids := e.User.Extra["authentication.kubernetes.io/credential-id"]
		if len(ids) != 1 || !slices.Contains(e.User.Groups, "team-"+username) {
			t.Fatal("missing user group or unique credential identifier in audit record")
		}
		revision := "initial"
		if ids[0] == renewedID {
			revision = "renewed"
		} else if ids[0] != initialID {
			t.Fatal("unexpected client certificate")
		}
		obj := e.ObjectRef.Resource
		if e.ObjectRef.Subresource != "" {
			obj += "/" + e.ObjectRef.Subresource
		}
		if e.Stage == "ResponseStarted" && e.Verb == "watch" || e.Stage == "ResponseComplete" && e.ResponseStatus.Code >= 200 && e.ResponseStatus.Code < 300 {
			observed[revision+" "+e.Verb+" "+obj]++
		}
	}

	return observed
}
