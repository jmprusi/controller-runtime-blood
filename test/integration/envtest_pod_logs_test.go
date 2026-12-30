//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// Envtest does not have a kubelet. Advertise a TLS fixture on a loopback
// Node and let kube-apiserver perform real auth, container selection and
// log proxying. No image is started and no application token reaches it.
func TestKubernetesPodLogs(t *testing.T) {
	const ns, pod, container = "pod-logs", "worker", "app"
	const head = "first line\n"
	const tail = "second line \x00 \xff café"
	var backend atomic.Int32
	release := make(chan struct{}, 1)
	kubelet := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/containerLogs/"+ns+"/"+pod+"/"+container || r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected kubelet request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		backend.Add(1)
		q := r.URL.Query()
		follow := q.Get("follow") == "true"
		if !follow && (q.Get("limitBytes") != "500" || q.Get("tailLines") != "3" || q.Get("sinceSeconds") != "60" ||
			q.Get("timestamps") != "true" || q.Get("previous") != "true") {
			t.Errorf("missing options at kubelet: %q", q)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, head)
		if follow {
			w.(http.Flusher).Flush()
			select {
			case <-release:
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Second):
				t.Error("log client buffered a live stream until EOF")
				return
			}
		}
		_, _ = io.WriteString(w, tail)
	}))
	defer kubelet.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: kubelet.Certificate().Raw})
	caFile := filepath.Join(t.TempDir(), "kubelet.crt")
	checkAPI(t, os.WriteFile(caFile, ca, 0600))
	cfg, _ := startControlPlaneWithFlags(t, map[string]string{
		"kubelet-certificate-authority":   caFile,
		"kubelet-preferred-address-types": "InternalIP",
	})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	c := provisionScopedOperator(t, cfg, ns, []rbac.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"}},
		{APIGroups: []string{""}, Resources: []string{"pods/log"}, ResourceNames: []string{pod, "waiting"}, Verbs: []string{"get"}},
	})
	admin := c.admin.CoreV1()
	host, port, err := net.SplitHostPort(kubelet.Listener.Addr().String())
	checkAPI(t, err)
	if host != "127.0.0.1" {
		t.Fatal("kubelet fixture must use loopback")
	}
	p, err := strconv.ParseInt(port, 10, 32)
	checkAPI(t, err)
	node, err := admin.Nodes().Create(ctx, &core.Node{ObjectMeta: metav1.ObjectMeta{Name: "log-node"}}, metav1.CreateOptions{})
	checkAPI(t, err)
	node.Status.Addresses = []core.NodeAddress{{Type: core.NodeInternalIP, Address: host}}
	node.Status.DaemonEndpoints.KubeletEndpoint.Port = int32(p)
	_, err = admin.Nodes().UpdateStatus(ctx, node, metav1.UpdateOptions{})
	checkAPI(t, err)
	_, err = admin.Pods(ns).Create(ctx, &core.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: pod},
		Spec: core.PodSpec{NodeName: node.Name, Containers: []core.Container{
			{Name: container, Image: "localhost/fixture:lab", ImagePullPolicy: core.PullNever},
			{Name: "other", Image: "localhost/fixture:lab", ImagePullPolicy: core.PullNever},
		}},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	_, err = admin.Pods(ns).Create(ctx, &core.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting"},
		Spec: core.PodSpec{Containers: []core.Container{
			{Name: container, Image: "localhost/fixture:lab", ImagePullPolicy: core.PullNever},
		}},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	upstream, err := kubernetes.NewForConfig(c.cfg)
	checkAPI(t, err)
	pods := upstream.CoreV1().Pods(ns)
	if _, err := pods.Get(ctx, pod, metav1.GetOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("expected no pod read privilege, got %v", err)
	}
	resources, err := upstream.Discovery().ServerResourcesForGroupVersion("v1")
	checkAPI(t, err)
	idx := slices.IndexFunc(resources.APIResources, func(r metav1.APIResource) bool { return r.Name == "pods/log" })
	if idx < 0 || !resources.APIResources[idx].Namespaced || !slices.Contains(resources.APIResources[idx].Verbs, "get") {
		t.Fatal("missing pods/log GET")
	}
	t.Logf("pod log discovery kind=%s", resources.APIResources[idx].Kind)
	for _, mode := range []string{"upstream", "reference", controllerLab, "reference-h2", controllerLab + "-h2"} {
		if !t.Run(mode, func(t *testing.T) {
			binary, http2 := strings.CutSuffix(mode, "-h2")
			ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
			defer cancel()
			before := backend.Load()
			args := func(name string) []string {
				flags := []string{"client", "in-cluster", "logs", "v1", "Pod", "--namespace=" + ns, "--name=" + name}
				if http2 {
					flags = append(flags, "--http2")
				}
				return append(flags, "--container="+container)
			}
			var data []byte
			var err error
			// A Pod without a node has no log location. The API server
			// acknowledges it with no content, without touching a kubelet.
			if binary == "upstream" {
				data, err = pods.GetLogs("waiting", &core.PodLogOptions{Container: container}).DoRaw(ctx)
			} else {
				data, err = c.command(ctx, binary, args("waiting")...).CombinedOutput()
			}
			if err != nil || len(data) != 0 {
				t.Fatalf("unscheduled Pod: %v %q", err, data)
			}
			if binary == "upstream" {
				empty, err := pods.GetLogs("waiting", &core.PodLogOptions{Container: container, Follow: true}).Stream(ctx)
				checkAPI(t, err)
				data, err = io.ReadAll(empty)
				checkAPI(t, err)
				checkAPI(t, empty.Close())
			} else {
				data, err = c.command(ctx, binary, append(args("waiting"), "--follow")...).CombinedOutput()
			}
			if err != nil || len(data) != 0 {
				t.Fatalf("unscheduled Pod with follow: %v %q", err, data)
			}
			if binary == "upstream" {
				since, lines, limit := int64(60), int64(3), int64(500)
				data, err = pods.GetLogs(pod, &core.PodLogOptions{Container: container, Previous: true, Timestamps: true, SinceSeconds: &since, TailLines: &lines, LimitBytes: &limit}).DoRaw(ctx)
			} else {
				cmd := c.command(ctx, binary, append(args(pod), "--timestamps", "--previous", "--since-seconds=60", "--tail-lines=3", "--limit-bytes=500")...)
				data, err = cmd.CombinedOutput()
			}
			if err != nil || string(data) != head+tail {
				t.Fatalf("snapshot: %v %q", err, data)
			}
			// Do not release the second write until userspace receives the
			// first one. This catches whole-response buffering at any layer.
			var stream io.ReadCloser
			var diagnostic bytes.Buffer
			wait := func() error { return nil }
			if binary == "upstream" {
				stream, err = pods.GetLogs(pod, &core.PodLogOptions{Container: container, Follow: true}).Stream(ctx)
				checkAPI(t, err)
			} else {
				cmd := c.command(ctx, binary, append(args(pod), "--follow")...)
				cmd.Stderr = &diagnostic
				stream, err = cmd.StdoutPipe()
				checkAPI(t, err)
				checkAPI(t, cmd.Start())
				wait = cmd.Wait
			}
			defer stream.Close()
			line := make([]byte, len(head))
			_, err = io.ReadFull(stream, line)
			if err == nil {
				select {
				case release <- struct{}{}:
				case <-ctx.Done():
				}
			}
			rest, readErr := io.ReadAll(stream)
			runErr := wait()
			if err != nil || readErr != nil || runErr != nil || string(line) != head || string(rest) != tail {
				t.Fatalf("follow: %v %v %v %q %q %q", err, readErr, runErr, line, rest, diagnostic.String())
			}
			for _, test := range []struct {
				name, container string
				code            int
			}{{"denied", container, 403}, {pod, "absent", 400}} {
				var status metav1.Status
				if binary == "upstream" {
					_, err := pods.GetLogs(test.name, &core.PodLogOptions{Container: test.container}).DoRaw(ctx)
					apiStatus, ok := err.(apierrors.APIStatus)
					if !ok {
						t.Fatalf("expected status, got %v", err)
					}
					status = apiStatus.Status()
				} else {
					request := args(test.name)
					request[len(request)-1] = "--container=" + test.container
					cmd := c.command(ctx, binary, append(request, "--status-json")...)
					var stderr bytes.Buffer
					cmd.Stderr = &stderr
					data, err := cmd.Output()
					if err == nil || len(data) != 0 || json.Unmarshal(stderr.Bytes(), &status) != nil {
						t.Fatalf("unexpected error stream: %v %q %q", err, data, stderr.String())
					}
				}
				if status.Code != int32(test.code) {
					t.Fatalf("log request for %s/%s returned %d, want %d", test.name, test.container, status.Code, test.code)
				}
			}
			if n := backend.Load() - before; n != 2 {
				t.Fatalf("got %d backend requests, want exactly 2", n)
			}
		}) {
			break
		}
	}
}
