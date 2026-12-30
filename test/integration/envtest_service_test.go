//go:build envtest

package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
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

	core "k8s.io/api/core/v1"
	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Envtest has no kubelet, kube-proxy or cluster DNS. Point the API server's
// cluster egress selector at a test-only Unix socket. It carries TLS bytes
// for just this Service to one fixed loopback process. The API server keeps
// its real Service reference, trust bundle, SNI and admission configuration.
type webhookRoute struct {
	service, loopback string
	connections       atomic.Int32
}

func serviceEgress(t *testing.T, dest *atomic.Pointer[webhookRoute]) string {
	t.Helper()
	// Keep the socket path below the platform's Unix address length limit.
	dir, err := os.MkdirTemp("", "svc-")
	checkAPI(t, err)
	t.Cleanup(func() { checkAPI(t, os.RemoveAll(dir)) })
	socket := filepath.Join(dir, "apiserver.sock")
	l, err := net.Listen("unix", socket)
	checkAPI(t, err)
	server := &http.Server{ReadHeaderTimeout: 3 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route := dest.Load()
		if r.Method != http.MethodConnect || route == nil || (r.RequestURI != route.service && r.RequestURI != labService+":443") {
			http.Error(w, "unknown test service", http.StatusForbidden)
			return
		}
		host, _, err := net.SplitHostPort(route.loopback)
		if err != nil || host != "127.0.0.1" {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		upstream, err := net.DialTimeout("tcp4", route.loopback, time.Second)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer upstream.Close()
		source, buf, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer source.Close()
		until := time.Now().Add(6 * time.Second)
		_ = source.SetDeadline(until)
		_ = upstream.SetDeadline(until)
		if _, err := io.WriteString(source, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return
		}
		route.connections.Add(1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = io.Copy(upstream, buf.Reader)
			_ = upstream.Close()
		}()
		_, _ = io.Copy(source, upstream)
		_ = source.Close()
		<-done
	})}
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(l) }()
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}
		if err := <-stopped; err != http.ErrServerClosed {
			t.Error(err)
		}
	})
	cfg := fmt.Sprintf(`apiVersion: apiserver.k8s.io/v1beta1
kind: EgressSelectorConfiguration
egressSelections:
- name: cluster
  connection:
    proxyProtocol: HTTPConnect
    transport:
      uds:
        udsName: %q
- name: controlplane
  connection:
    proxyProtocol: Direct
- name: etcd
  connection:
    proxyProtocol: Direct
`, socket)
	path := filepath.Join(dir, "egress.yaml")
	checkAPI(t, os.WriteFile(path, []byte(cfg), 0600))
	return path
}

func renderWebhooks(t *testing.T, path string) map[string]*unstructured.Unstructured {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "../../.tools/envtest-1.37.0/kubectl", "kustomize", path)
	cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG=" + filepath.Join(path, "unused")}
	out, err := cmd.Output()
	checkAPI(t, err)
	defer clear(out)
	// Never log the rendered documents, which include tls.key.
	objects := map[string]*unstructured.Unstructured{}
	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	for {
		obj := &unstructured.Unstructured{}
		if err := decoder.Decode(obj); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal("failed to decode webhook manifests")
		}
		if obj.GetKind() == "" {
			continue
		}
		if objects[obj.GetKind()] != nil {
			t.Fatalf("duplicate webhook kind %s", obj.GetKind())
		}
		objects[obj.GetKind()] = obj
	}
	return objects
}

// Apply the same manifests with the pinned kubectl binary as in the
// example. Credentials and caches are private to the disposable fixture.
// Do not forward kubectl diagnostics; they can contain rendered Secrets.
type labKubectl struct {
	root, config string
}

func newLabKubectl(t *testing.T, cfg *rest.Config) labKubectl {
	t.Helper()
	temp := t.TempDir()
	k := labKubectl{root: temp, config: filepath.Join(temp, "envtest.yaml")}
	writeCertificateConfig(t, cfg, k.config, false)
	return k
}

func (k labKubectl) run(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "../../.tools/envtest-1.37.0/kubectl", append([]string{"--kubeconfig=" + k.config, "--request-timeout=8s"}, args...)...)
	cmd.Env = []string{"PATH=", "HOME=" + k.root, "KUBECONFIG=" + k.config}
	if err := cmd.Run(); err != nil {
		t.Fatalf("kubectl %v on disposable API: %v", args, err)
	}
}

func webhookLabProject(t *testing.T) string {
	t.Helper()
	project := t.TempDir()
	for _, file := range []string{"kustomization.yaml", "greeting.yaml", "webhooks/kustomization.yaml", "webhooks/admission.yaml",
		"webhooks/versions.yaml", "webhooks/server/kustomization.yaml", "webhooks/server/service.yaml", "webhooks/server/deployment.yaml",
		"webhooks-mtls/kustomization.yaml", "webhooks-mtls/server/kustomization.yaml", "webhooks-mtls/client-auth/kustomization.yaml"} {
		checkAPI(t, os.MkdirAll(filepath.Dir(filepath.Join(project, file)), 0700))
		data, err := os.ReadFile(filepath.Join("../../examples/greeting", file))
		checkAPI(t, err)
		checkAPI(t, os.WriteFile(filepath.Join(project, file), data, 0600))
	}
	return project
}

func TestKubernetesWebhookService(t *testing.T) {
	const ns, name = "greeting-lab", "greeting-webhook"
	project := webhookLabProject(t)
	root := filepath.Join(project, "webhooks")
	serverDir := filepath.Join(root, "server")
	issued := filepath.Join(serverDir, "issued")
	ca := issueLabIdentity(t, issued)
	base := renderWebhooks(t, serverDir)
	all := renderWebhooks(t, root)
	converted := renderWebhooks(t, project)
	if len(base) != 3 || len(all) != 5 || len(converted) != 6 {
		t.Fatal("expected server, admission and conversion installations")
	}
	var route atomic.Pointer[webhookRoute]
	cfg, _ := startControlPlaneWithFlags(t, map[string]string{"egress-selector-config-file": serviceEgress(t, &route)})
	cli := newLabKubectl(t, cfg)
	cli.run(t, "apply", "-f", filepath.Join(project, "greeting.yaml"))
	admin, err := client.New(cfg, client.Options{})
	checkAPI(t, err)
	typed, err := kubernetes.NewForConfig(cfg)
	checkAPI(t, err)
	installSample(t, admin, "deploy.yaml")
	c := scopedServiceAccount(t, cfg, typed, ns, "greeting-worker")
	dyn, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	outside := dyn.Resource(schema.GroupVersionResource{Group: "lab.example", Version: "v1", Resource: "greetings"}).Namespace("default")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for _, kind := range []string{"Secret", "Service", "Deployment"} {
		obj := base[kind]
		if obj == nil || obj.GetNamespace() != ns || !reflect.DeepEqual(obj, all[kind]) || !reflect.DeepEqual(obj, converted[kind]) {
			t.Fatalf("server and full installations must use the same %s", kind)
		}
	}
	cli.run(t, "apply", "-k", serverDir)
	secret, err := typed.CoreV1().Secrets(ns).Get(ctx, base["Secret"].GetName(), metav1.GetOptions{})
	checkAPI(t, err)
	for _, file := range []string{"ca.crt", "tls.crt", "tls.key"} {
		if !bytes.Equal(secret.Data[file], readCertPart(t, issued, file)) {
			t.Fatal("projected certificate data changed")
		}
	}
	service, err := typed.CoreV1().Services(ns).Get(ctx, name, metav1.GetOptions{})
	checkAPI(t, err)
	deployment, err := typed.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
	checkAPI(t, err)
	spec := deployment.Spec.Template.Spec
	if spec.AutomountServiceAccountToken == nil || *spec.AutomountServiceAccountToken || len(spec.Containers) != 1 || len(spec.Volumes) != 1 ||
		spec.Volumes[0].Secret == nil || spec.Volumes[0].Secret.SecretName != secret.Name ||
		!reflect.DeepEqual(service.Spec.Selector, deployment.Spec.Template.Labels) || service.Spec.Type != core.ServiceTypeClusterIP ||
		len(service.Spec.Ports) != 1 || service.Spec.Ports[0].Port != 443 || net.ParseIP(service.Spec.ClusterIP) == nil {
		t.Fatal("invalid Secret, API token policy, or Service selector")
	}
	container := spec.Containers[0]
	if len(container.Ports) != 1 || container.Ports[0].Name != service.Spec.Ports[0].TargetPort.StrVal || container.Ports[0].ContainerPort != 9443 ||
		len(container.Env) != 1 || container.Env[0].ValueFrom == nil || container.Env[0].ValueFrom.FieldRef == nil ||
		container.Env[0].ValueFrom.FieldRef.FieldPath != "status.podIP" || len(container.VolumeMounts) != 1 || !container.VolumeMounts[0].ReadOnly ||
		container.VolumeMounts[0].Name != spec.Volumes[0].Name || container.Image != "localhost/greeting-operator:lab" || container.ImagePullPolicy != core.PullNever {
		t.Fatal("invalid webhook container configuration")
	}
	for i, binary := range []string{"reference", controllerLab, "greeting"} {
		ok := t.Run(binary, func(t *testing.T) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			checkAPI(t, err)
			addr := listener.Addr().String()
			checkAPI(t, listener.Close())
			replace := strings.NewReplacer("$("+container.Env[0].Name+"):9443", addr, container.VolumeMounts[0].MountPath+"/", issued+"/")
			args := make([]string, len(container.Args))
			for j, arg := range container.Args {
				args[j] = replace.Replace(arg)
			}
			if len(args) < 2 || args[0] != "webhook" || args[1] != addr {
				t.Fatal("expected a loopback stand-in for the webhook Pod")
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := exec.CommandContext(ctx, "../../.build/"+binary, args...)
				cmd.Env = []string{"PATH=", "HOME=" + root}
				return cmd
			}, nil)
			defer run.stop(t)
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(ca) {
				t.Fatal("missing test CA")
			}
			direct := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: labService}}, Timeout: time.Second}
			defer direct.CloseIdleConnections()
			awaitOperator(t, run, "Service identity", func() (bool, string) {
				reply, err := direct.Get("https://" + addr + "/healthz")
				if err != nil {
					return false, err.Error()
				}
				reply.Body.Close()
				return reply.StatusCode == 200, reply.Status
			})
			current := &webhookRoute{service: net.JoinHostPort(service.Spec.ClusterIP, "443"), loopback: addr}
			route.Store(current)
			defer route.Store(nil)
			if i == 0 {
				cli.run(t, "apply", "-k", root)
			}
			obj := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "lab.example/v1", "kind": "Greeting",
				"metadata": map[string]any{"name": "example-" + binary, "namespace": ns},
				"spec":     map[string]any{},
			}}
			checkGreetingAdmission(t, ctx, c.greetings, obj, "through Kubernetes Service", i == 0)
			if current.connections.Load() < 2 {
				t.Fatal("API server did not use both Service webhooks")
			}
			created, err := c.greetings.Create(ctx, obj, metav1.CreateOptions{})
			checkAPI(t, err)
			message, _, err := unstructured.NestedString(created.Object, "spec", "message")
			checkAPI(t, err)
			if message != "Hello" {
				t.Fatal("mutating webhook failed to persist the default")
			}
			checkAPI(t, unstructured.SetNestedField(created.Object, "   ", "spec", "message"))
			_, denied := c.greetings.Update(ctx, created, metav1.UpdateOptions{})
			if !apierrors.IsInvalid(denied) || !strings.Contains(denied.Error(), "check-greetings.lab.example") {
				t.Fatalf("invalid update reached storage: %v", denied)
			}
			checkAPI(t, c.greetings.Delete(ctx, created.GetName(), metav1.DeleteOptions{}))
			// A second namespace must see neither defaulting nor validation.
			other := obj.DeepCopy()
			other.SetNamespace("default")
			dry := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}
			if _, err := outside.Create(ctx, other, dry); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "spec.message") {
				t.Fatalf("expected CRD required field error outside the webhook scope: %v", err)
			}
			checkAPI(t, unstructured.SetNestedField(other.Object, "   ", "spec", "message"))
			_, err = outside.Create(ctx, other, dry)
			checkAPI(t, err)
			if binary == "greeting" {
				c.testOperator(t, binary, nil)
				c.testServiceConversion(t, ctx, cfg, dyn, cli, project, ca)
				cli.run(t, "delete", "mutatingwebhookconfiguration", "greeting-lab-defaults")
				cli.run(t, "delete", "validatingwebhookconfiguration", "greeting-lab-checks")
			}
		})
		if !ok {
			return
		}
	}
	cli.run(t, "delete", "-k", serverDir, "--wait=false")
	if _, err := typed.CoreV1().Secrets(ns).Get(ctx, secret.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("did not remove serving credentials")
	}
}

// Upgrade the stock single-version definition, test both conversion
// directions and then restore the original definition while TLS is live.
// There is only one storage version throughout the upgrade and rollback.
func (c *testCluster) testServiceConversion(t *testing.T, ctx context.Context, cfg *rest.Config, dyn dynamic.Interface,
	cli labKubectl, project string, ca []byte) {
	t.Helper()
	extapi, err := extclient.NewForConfig(cfg)
	checkAPI(t, err)
	defs := extapi.ApiextensionsV1().CustomResourceDefinitions()
	const name = "greetings.lab.example"
	cli.run(t, "apply", "-k", project)
	current, err := defs.Get(ctx, name, metav1.GetOptions{})
	checkAPI(t, err)
	spec := current.Spec
	if len(spec.Versions) != 3 || !spec.Versions[0].Storage || spec.Versions[0].Name != "v1" || spec.Conversion == nil ||
		spec.Conversion.Webhook == nil || spec.Conversion.Webhook.ClientConfig == nil ||
		!bytes.Equal(spec.Conversion.Webhook.ClientConfig.CABundle, ca) || spec.Conversion.Webhook.ClientConfig.Service == nil {
		t.Fatal("missing or inconsistent conversion configuration")
	}
	waitForCRD(t, cfg, current)
	worker := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		return c.command(ctx, "greeting", "in-cluster", c.ns, "--watch", "--conditions", "--workers=2")
	}, nil)
	defer worker.stop(t)
	c.testAdmissionAndReconcile(t, ctx, dyn)
	alpha := dyn.Resource(schema.GroupVersionResource{Group: "lab.example", Version: "v1alpha1", Resource: "greetings"}).Namespace(c.ns)
	old, err := alpha.Get(ctx, "process", metav1.GetOptions{})
	checkAPI(t, err)
	msg, _, err := unstructured.NestedString(old.Object, "spec", "greeting")
	checkAPI(t, err)
	ready, _, err := unstructured.NestedBool(old.Object, "status", "ready")
	checkAPI(t, err)
	if msg != "converted in process" || !ready || old.GetUID() == "" {
		t.Fatal("lost beta write or status in alpha response")
	}
	checkAPI(t, unstructured.SetNestedField(old.Object, "   ", "spec", "greeting"))
	_, err = alpha.Update(ctx, old, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
	if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "check-greetings.lab.example") {
		t.Fatalf("validation bypass on alpha: %v", err)
	}
	worker.stop(t)
	current, err = defs.Get(ctx, name, metav1.GetOptions{})
	checkAPI(t, err)
	if !reflect.DeepEqual(current.Status.StoredVersions, []string{"v1"}) {
		t.Fatalf("unexpected stored versions: %v", current.Status.StoredVersions)
	}
	cli.run(t, "apply", "-f", filepath.Join(project, "greeting.yaml"))
	current, err = defs.Get(ctx, name, metav1.GetOptions{})
	checkAPI(t, err)
	if len(current.Spec.Versions) != 1 || current.Spec.Versions[0].Name != "v1" || current.Spec.Conversion == nil ||
		current.Spec.Conversion.Strategy != ext.NoneConverter || current.Spec.Conversion.Webhook != nil {
		t.Fatal("single-version manifest did not remove the conversion webhook")
	}
	waitForCRD(t, cfg, current)
	preserved, err := c.greetings.Get(ctx, "process", metav1.GetOptions{})
	checkAPI(t, err)
	value, _, err := unstructured.NestedString(preserved.Object, "spec", "message")
	checkAPI(t, err)
	if preserved.GetUID() != old.GetUID() || value != msg {
		t.Fatal("lost stored data on rollback")
	}
}
