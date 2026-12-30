//go:build envtest

package integration

import (
	"bytes"
	"context"
	"io"
	"maps"
	"mime"
	"net/http"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/apimachinery/pkg/util/framer"
	"k8s.io/apimachinery/pkg/watch"
	clientfeatures "k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

// Replace a single ServiceAccount delete with a protobuf Expired event.
// The reflector must discover the missing seed in a fresh snapshot. Forward
// every other frame byte-for-byte, including the real watch event envelopes.
type expireProtobufDelete struct {
	io.ReadCloser
	pending     bytes.Buffer
	replacement []byte
	expired     *atomic.Bool
	done        bool
}

func (s *expireProtobufDelete) Read(buf []byte) (int, error) {
	if s.pending.Len() == 0 {
		if s.done {
			return 0, io.EOF
		}
		frame := make([]byte, 64<<10)
		n, err := s.ReadCloser.Read(frame)
		if err != nil {
			return 0, err
		}
		frame = frame[:n]
		var event metav1.WatchEvent
		if err := event.Unmarshal(frame); err != nil {
			return 0, err
		}
		if event.Type == string(watch.Deleted) && s.expired.CompareAndSwap(false, true) {
			frame = s.replacement
			s.done = true
		}
		if _, err := framer.NewLengthDelimitedFrameWriter(&s.pending).Write(frame); err != nil {
			return 0, err
		}
	}
	return s.pending.Read(buf)
}

func TestKubernetesProtobufInformer(t *testing.T) {
	cfg, _ := startControlPlane(t)
	status, err := runtime.Encode(protobuf.NewSerializer(scheme.Scheme, scheme.Scheme), &metav1.Status{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
		Status:   metav1.StatusFailure, Reason: metav1.StatusReasonExpired, Code: 410, Message: "fixture expired the resource version",
	})
	checkAPI(t, err)
	replacement, err := (&metav1.WatchEvent{Type: string(watch.Error), Object: runtime.RawExtension{Raw: status}}).Marshal()
	checkAPI(t, err)

	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			t.Run("classic", func(t *testing.T) {
				clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, false)
				runProtobufInformer(t, cfg, host, replacement, false)
			})
			t.Run("watch-list", func(t *testing.T) {
				// WatchListClient is enabled by default in the pinned client.
				clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, true)
				runProtobufInformer(t, cfg, host, replacement, true)
			})
		})
	}
}

func runProtobufInformer(t *testing.T, cfg *rest.Config, host string, replacement []byte, watchList bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ns, flag := "proto-informer-"+host, "--protobuf-listener"
	if watchList {
		ns += "-stream"
		flag = "--protobuf-watch-list-listener"
	}
	c := provisionScopedOperator(t, cfg, ns, []rbac.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
		{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"list", "watch"}},
	})
	accounts := c.admin.CoreV1().ServiceAccounts(c.ns)
	create := func(name, stage, target string) *core.ServiceAccount {
		t.Helper()
		account := &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"stage": stage}}}
		if target != "" {
			account.Annotations = map[string]string{requestTarget: target}
		}
		obj, err := accounts.Create(ctx, account, metav1.CreateOptions{})
		checkAPI(t, err)
		return obj
	}
	seed := create("seed", "alpha", "")
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	selected, err := configs.Create(ctx, &core.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "selected", Labels: map[string]string{"watched": "yes"}},
		Data:       map[string]string{"message": "initial"},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	_, err = configs.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "excluded"}}, metav1.CreateOptions{})
	checkAPI(t, err)

	base := "/api/v1/namespaces/" + c.ns + "/"
	roots, secondary := base+"configmaps", base+"serviceaccounts"
	var expired atomic.Bool
	var lastUpdate atomic.Value
	trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
		if op == "WATCH "+secondary {
			r.Header.Set("Accept-Encoding", "identity")
		}
		return false
	}, func(r *http.Response) {
		req := r.Request
		path, q := req.URL.Path, req.URL.Query()
		media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		accept := strings.ReplaceAll(req.Header.Get("Accept"), " ", "")
		if !strings.HasPrefix(path, base) {
			if req.Method != "GET" || media != runtime.ContentTypeJSON || r.StatusCode != 200 || !strings.HasPrefix(accept, runtime.ContentTypeJSON) {
				t.Errorf("unexpected discovery %s %s: %d %q", req.Method, path, r.StatusCode, media)
			}
			return
		}
		stream := q.Get("watch") == "true" || q.Get("watch") == "1"
		if req.Method != "GET" || err != nil || accept != protobufAccept || media != runtime.ContentTypeProtobuf {
			t.Errorf("unexpected negotiation for %s: %q -> %q", path, accept, media)
		}
		if path == roots || path == secondary {
			selector := ""
			if path == roots {
				selector = "watched=yes"
			}
			if q.Get("labelSelector") != selector || r.StatusCode != 200 ||
				(stream && params["stream"] != "watch") || (!stream && params["stream"] != "") {
				t.Errorf("wrong selector or response format on %s", path)
			}
			if watchList {
				// A live 410 must start another streaming snapshot. The
				// discarded delete must not advance the prior cursor.
				revision := ""
				if path == secondary && expired.Load() {
					revision, _ = lastUpdate.Load().(string)
				}
				t.Logf("%s query %s expected rv=%q", path, q.Encode(), revision)
				if !stream || q.Get("sendInitialEvents") != "true" || q.Get("allowWatchBookmarks") != "true" ||
					q.Get("resourceVersionMatch") != "NotOlderThan" || q.Get("resourceVersion") != revision {
					t.Errorf("unexpected streaming snapshot on %s: %s", path, q.Encode())
				}
			} else if q.Has("sendInitialEvents") || (stream && q.Get("resourceVersion") == "") {
				t.Errorf("wrong snapshot or watch parameters on %s", path)
			}
			if stream && path == secondary && !expired.Load() {
				r.Body = &expireProtobufDelete{ReadCloser: framer.NewLengthDelimitedFrameReader(r.Body), replacement: replacement, expired: &expired}
			}
			return
		}
		code := http.StatusNotFound
		if path == roots+"/selected" {
			code = http.StatusOK
		}
		if !strings.HasPrefix(path, roots+"/") || stream || r.StatusCode != code {
			t.Errorf("unexpected worker request %s: %d", path, r.StatusCode)
		}
	})
	front.ContentType, front.AcceptContentTypes = runtime.ContentTypeProtobuf, protobufAccept
	var upstream func(context.Context) error
	if host == "upstream" {
		upstream = func(ctx context.Context) error { return runUpstreamCacheListener(ctx, front, c.ns) }
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		cmd := c.configured(ctx, host, flag)
		cmd.Stdin = strings.NewReader(c.ns)
		return cmd
	}, upstream)
	defer run.stop(t)
	expect, seen, want := requestChecks(t, run, trace, roots)
	expect("initial-alpha", "ready", "selected")
	selected.Data["message"] = "changed"
	_, err = configs.Update(ctx, selected, metav1.UpdateOptions{})
	checkAPI(t, err)
	expect("selected")
	seed.Labels["stage"] = "beta"
	updated, err := accounts.Update(ctx, seed, metav1.UpdateOptions{})
	checkAPI(t, err)
	lastUpdate.Store(updated.ResourceVersion)
	expect("update-alpha-beta")
	checkAPI(t, accounts.Delete(ctx, "seed", metav1.DeleteOptions{}))
	expect("lost-beta")
	create("after", "after", "")
	expect("add-after", "stopped")
	// Only the mapped request may arrive once the listener detaches.
	create("ignore", "ignored", "proof")
	expect("proof")
	missing := maps.Clone(want)
	delete(missing, "selected")
	awaitMissingMarkerReplies(t, run, trace, roots, missing)
	run.stop(t)
	if !expired.Load() || !maps.Equal(seen(), want) || trace.count("ok GET "+roots+"/selected") != 2 {
		t.Fatal("listener replay, worker completion or removal mismatch")
	}
	for path, n := range map[string]int{roots: 1, secondary: 2} {
		wantLists := n
		if watchList {
			wantLists = 0
		}
		if lists, watches := trace.count("GET "+path), trace.count("WATCH "+path); lists != wantLists || watches != n {
			t.Errorf("%s: got %d lists, %d watches, want %d lists and %d watches", path, lists, watches, wantLists, n)
		}
	}
}
