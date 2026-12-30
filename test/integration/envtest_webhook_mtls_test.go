//go:build envtest

package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/clientcmd"
	kubeconfig "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// Give the disposable apiserver a client certificate for exactly one
// Service. The operator, webhook Pods and deployment manifests never need
// access to that key. The server CA is a separate, independently issued CA.
func admissionCredential(t *testing.T, caller rotationLeaf) string {
	t.Helper()
	dir := t.TempDir()
	file := filepath.Join(dir, "client.yaml")
	config := kubeconfig.NewConfig()
	config.AuthInfos[labService] = &kubeconfig.AuthInfo{ClientCertificateData: caller.cert, ClientKeyData: caller.key}
	checkAPI(t, clientcmd.WriteToFile(*config, file))
	path := filepath.Join(dir, "admission.yaml")
	data := fmt.Sprintf(`apiVersion: apiserver.config.k8s.io/v1
kind: AdmissionConfiguration
plugins:
- name: MutatingAdmissionWebhook
  configuration:
    apiVersion: apiserver.config.k8s.io/v1
    kind: WebhookAdmissionConfiguration
    kubeConfigFile: %[1]q
- name: ValidatingAdmissionWebhook
  configuration:
    apiVersion: apiserver.config.k8s.io/v1
    kind: WebhookAdmissionConfiguration
    kubeConfigFile: %[1]q
`, file)
	checkAPI(t, os.WriteFile(path, []byte(data), 0600))
	return path
}

func upstreamAdmissionServer(dir string, port int) webhook.Server {
	server := webhook.NewServer(webhook.Options{
		Host: "127.0.0.1", Port: port, CertDir: dir, ClientCAName: "client-ca.crt",
		TLSOpts: []func(*tls.Config){func(c *tls.Config) { c.MinVersion = tls.VersionTLS13; c.NextProtos = []string{"http/1.1"} }},
	})
	server.Register("/healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	server.Register("/mutate-greetings", &admission.Webhook{Handler: admission.HandlerFunc(func(_ context.Context, req admission.Request) admission.Response {
		var obj unstructured.Unstructured
		if err := json.Unmarshal(req.Object.Raw, &obj); err != nil {
			return admission.Errored(400, err)
		}
		if _, found, err := unstructured.NestedString(obj.Object, "spec", "message"); err != nil {
			return admission.Errored(400, err)
		} else if found {
			return admission.Allowed("")
		}
		if err := unstructured.SetNestedField(obj.Object, "Hello", "spec", "message"); err != nil {
			return admission.Errored(400, err)
		}
		updated, err := json.Marshal(obj.Object)
		if err != nil {
			return admission.Errored(500, err)
		}
		return admission.PatchResponseFromRaw(req.Object.Raw, updated)
	})})
	server.Register("/validate-greetings", &admission.Webhook{Handler: admission.HandlerFunc(func(_ context.Context, req admission.Request) admission.Response {
		var obj unstructured.Unstructured
		if err := json.Unmarshal(req.Object.Raw, &obj); err != nil {
			return admission.Errored(400, err)
		}
		value, _, _ := unstructured.NestedString(obj.Object, "spec", "message")
		if strings.TrimSpace(value) == "" || len([]rune(value)) > 80 {
			response := admission.Denied("invalid spec.message")
			response.Result.Code = http.StatusUnprocessableEntity
			response.Result.Reason = metav1.StatusReasonInvalid
			return response
		}
		return admission.Allowed("")
	})})
	return server
}

func checkWebhookPeer(t *testing.T, run *operatorRun, address string, serverCA []byte, caller rotationLeaf) {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(serverCA) {
		t.Fatal("missing server CA")
	}
	tlsCfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13, ServerName: labService}
	cert, err := tls.X509KeyPair(caller.cert, caller.key)
	checkAPI(t, err)
	health := func(cfg *tls.Config) (bool, string) {
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}, Timeout: time.Second}
		defer client.CloseIdleConnections()
		r, err := client.Get("https://" + address + "/healthz")
		if err != nil {
			return false, err.Error()
		}
		r.Body.Close()
		return r.StatusCode == http.StatusOK, r.Status
	}
	trusted := tlsCfg.Clone()
	trusted.Certificates = []tls.Certificate{cert}
	awaitOperator(t, run, "mutually authenticated health", func() (bool, string) { return health(trusted) })
	// The certificate is valid at the same time and has the same subject
	// and clientAuth usage, but comes from an unrelated authority.
	_, issue := issueTLSFixture(t, x509.ExtKeyUsageClientAuth)
	other := issue(t)
	untrusted, err := tls.X509KeyPair(other.cert, other.key)
	checkAPI(t, err)
	wrong := tlsCfg.Clone()
	wrong.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &untrusted, nil }
	for _, test := range []*tls.Config{tlsCfg, wrong} {
		cli := &http.Client{Transport: &http.Transport{TLSClientConfig: test, DisableKeepAlives: true}, Timeout: 2 * time.Second}
		reply, err := cli.Get("https://" + address + "/healthz")
		cli.CloseIdleConnections()
		if err == nil {
			reply.Body.Close()
			t.Fatalf("untrusted caller received HTTP %d", reply.StatusCode)
		}
		if e, ok := err.(net.Error); ok && e.Timeout() {
			t.Fatal("untrusted handshake timed out")
		}
	}
	if ok, desc := health(trusted); !ok {
		t.Fatalf("healthy caller failed after client rejections: %s", desc)
	}
}

func TestKubernetesWebhookClientAuthentication(t *testing.T) {
	project := webhookLabProject(t)
	issued := filepath.Join(project, "webhooks/server/issued")
	serverCA := issueLabIdentity(t, issued)
	clientCA, issue := issueTLSFixture(t, x509.ExtKeyUsageClientAuth)
	caller := issue(t)
	overlay := filepath.Join(project, "webhooks-mtls")
	anchors := filepath.Join(overlay, "client-auth", "client-ca.crt")
	checkAPI(t, os.WriteFile(anchors, clientCA, 0600))
	checkAPI(t, os.WriteFile(filepath.Join(issued, "client-ca.crt"), clientCA, 0600))
	base := renderWebhooks(t, filepath.Join(overlay, "server"))
	full := renderWebhooks(t, overlay)
	if len(base) != 4 || len(full) != 6 {
		t.Fatal("expected server, client CA and two admission resources")
	}
	for _, kind := range []string{"ConfigMap", "Deployment", "Secret", "Service"} {
		if base[kind] == nil || !reflect.DeepEqual(base[kind], full[kind]) {
			t.Fatalf("inconsistent %s between the two install phases", kind)
		}
	}
	var route atomic.Pointer[webhookRoute]
	cfg, _ := startControlPlaneWithFlags(t, map[string]string{
		"egress-selector-config-file":   serviceEgress(t, &route),
		"admission-control-config-file": admissionCredential(t, caller),
	})
	c := provisionOperator(t, cfg, "greeting-lab")
	cli := newLabKubectl(t, cfg)
	cli.run(t, "apply", "-k", filepath.Join(overlay, "server"))
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	svc, err := c.admin.CoreV1().Services(c.ns).Get(ctx, "greeting-webhook", metav1.GetOptions{})
	checkAPI(t, err)
	dep, err := c.admin.AppsV1().Deployments(c.ns).Get(ctx, "greeting-webhook", metav1.GetOptions{})
	checkAPI(t, err)
	spec := dep.Spec.Template.Spec
	if spec.AutomountServiceAccountToken == nil || *spec.AutomountServiceAccountToken || len(spec.Volumes) != 2 ||
		spec.Volumes[1].ConfigMap == nil || spec.Volumes[1].ConfigMap.Name != base["ConfigMap"].GetName() ||
		len(spec.Containers) != 1 || len(spec.Containers[0].VolumeMounts) != 2 || !spec.Containers[0].VolumeMounts[1].ReadOnly ||
		spec.Containers[0].VolumeMounts[1].Name != spec.Volumes[1].Name {
		t.Fatal("expected a tokenless webhook with read-only caller trust")
	}
	cm, err := c.admin.CoreV1().ConfigMaps(c.ns).Get(ctx, spec.Volumes[1].ConfigMap.Name, metav1.GetOptions{})
	checkAPI(t, err)
	if len(cm.Data) != 1 || !bytes.Equal([]byte(cm.Data["client-ca.crt"]), clientCA) || len(cm.BinaryData) > 0 {
		t.Fatal("the ConfigMap must contain only the dedicated client CA")
	}
	installed := false
	var upstreamSamples map[string]admissionPoint
	for _, mode := range append([]webhookMode{{binary: "upstream"}, {"greeting", false}}, webhookModes...) {
		t.Run(mode.label(), func(t *testing.T) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			checkAPI(t, err)
			port := listener.Addr().(*net.TCPAddr).Port
			address := listener.Addr().String()
			checkAPI(t, listener.Close())
			var upstream func(context.Context) error
			var metricsAddress string
			var metricsClient *http.Client
			if mode.together || mode.binary == "upstream" {
				metricsAddress, metricsClient = metricsListener(t)
				defer metricsClient.CloseIdleConnections()
			}
			if mode.binary == "upstream" {
				m, err := manager.New(cfg, manager.Options{
					Metrics: metrics.Options{BindAddress: metricsAddress}, HealthProbeBindAddress: "0",
					WebhookServer: upstreamAdmissionServer(issued, port),
				})
				checkAPI(t, err)
				m.GetWebhookServer()
				upstream = m.Start
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				container := spec.Containers[0]
				subst := strings.NewReplacer("$(POD_IP):9443", address,
					container.VolumeMounts[0].MountPath+"/", issued+"/",
					container.VolumeMounts[1].MountPath+"/", filepath.Dir(anchors)+"/")
				args := make([]string, len(container.Args))
				for i, arg := range container.Args {
					args[i] = subst.Replace(arg)
				}
				if len(args) != 8 || args[0] != "webhook" || args[1] != address || args[7] != "--webhook-client-ca-file="+anchors {
					t.Fatal("unexpected authenticated webhook command")
				}
				if mode.together {
					flags := []string{"kubeconfig", c.ns, "--watch", "--conditions", "--workers=2", "--webhook-bind-address=" + address, "--metrics-bind-address=" + metricsAddress}
					if mode.binary != "greeting" {
						flags = append([]string{"operator"}, flags...)
					}
					return c.configured(ctx, mode.binary, append(flags, args[2:]...)...)
				}
				command := exec.CommandContext(ctx, "../../.build/"+mode.binary, args...)
				command.Env = []string{"PATH=", "HOME=" + project}
				return command
			}, upstream)
			defer run.stop(t)
			checkWebhookPeer(t, run, address, serverCA, caller)
			current := &webhookRoute{service: net.JoinHostPort(svc.Spec.ClusterIP, "443"), loopback: address}
			route.Store(current)
			defer route.Store(nil)
			if !installed {
				cli.run(t, "apply", "-k", overlay)
				installed = true
			}
			root := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "lab.example/v1", "kind": "Greeting",
				"metadata": map[string]any{"name": "client-id-" + mode.label(), "namespace": c.ns},
				"spec":     map[string]any{},
			}}
			checkGreetingAdmission(t, ctx, c.greetings, root, "authenticated service admission", true)
			if current.connections.Load() < 2 {
				t.Fatal("expected both admission calls through the Service")
			}
			var before map[string]admissionPoint
			if metricsClient != nil {
				before = observeAdmission(t, run, metricsClient, metricsAddress, nil)
			}
			checkGreetingAdmission(t, ctx, c.greetings, root, "second admission", false)
			if metricsClient != nil {
				samples := observeAdmission(t, run, metricsClient, metricsAddress, before)
				if mode.binary == "upstream" {
					upstreamSamples = samples
				} else if upstreamSamples != nil {
					for path, want := range upstreamSamples {
						if got := samples[path]; !reflect.DeepEqual(got.Bounds, want.Bounds) {
							t.Errorf("%s latency bounds %v, upstream %v", path, got.Bounds, want.Bounds)
						}
					}
				}
			}
		})
	}
}
