//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"
)

type managerWarningCodes struct {
	mu    sync.Mutex
	codes []int
}

func (w *managerWarningCodes) HandleWarningHeaderWithContext(_ context.Context, code int, _, _ string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.codes = append(w.codes, code)
}

func loggedWarningCodes(t *testing.T, data []byte) []int {
	t.Helper()
	var codes []int
	for line := range bytes.SplitSeq(bytes.TrimSpace(data), []byte{'\n'}) {
		var record map[string]json.RawMessage
		var code int
		if json.Unmarshal(line, &record) != nil || len(record) != 2 || string(record["event"]) != `"api-warning"` ||
			json.Unmarshal(record["code"], &code) != nil {
			t.Fatal("expected only a warning event name and numeric code")
		}
		codes = append(codes, code)
	}
	return codes
}

// Inject only headers on successful responses from the disposable API. The
// initial LIST, watch handshake and worker's direct read exercise different
// client paths. A second event proves that the GET has completed and that
// the same stream didn't repeat the handshake warnings on each object.
func TestKubernetesManagerAPIWarnings(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "manager-notices-"+binary)
			path := "/api/v1/namespaces/" + c.ns + "/configmaps"
			const name = "settings"
			var watches, reads atomic.Int32
			trace, front := proxyKubeconfigHooks(t, c, true, nil, func(r *http.Response) {
				if r.StatusCode != 200 || r.Request.Method != "GET" {
					return
				}
				switch r.Request.URL.Path {
				case path:
					if watch := r.Request.URL.Query().Get("watch"); watch == "true" || watch == "1" {
						r.Header.Add("Warning", `298 private-agent "private-stream"`)
						watches.Add(1)
					} else {
						r.Header.Add("Warning", `299 private-agent "private-list", 299 private-agent "private-list"`)
					}
				case path + "/" + name:
					if reads.Add(1) == 1 {
						r.Header.Add("Warning", `297 private-agent "private-client"`)
					}
				}
			})
			var sink managerWarningCodes
			var upstream func(context.Context) error
			if binary == "upstream" {
				front.WarningHandlerWithContext = &sink
				upstream = func(ctx context.Context) error {
					return upstreamCacheReaders(ctx, front, cache.Options{
						NewInformer: listFirstInformer, DefaultNamespaces: map[string]cache.Config{c.ns: {}},
					})
				}
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				return c.configured(ctx, binary, "manager", "kubeconfig", "--watch", "--cache", "--share-informers",
					"--kubeconfig-server-options", "--http2", "--log-api-warnings",
					"--controller=maps,v1,ConfigMap,"+c.ns+",requests",
					"--controller=roots,lab.example/v1,Greeting,"+c.ns+",requests")
			}, upstream)
			defer run.stop(t)
			awaitOperator(t, run, "warning-bearing watch", func() (bool, string) {
				return watches.Load() > 0, "missing watch handshake"
			})
			maps := c.admin.CoreV1().ConfigMaps(c.ns)
			_, err := maps.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
			checkAPI(t, err)
			awaitRead := func(n int32) {
				t.Helper()
				awaitOperator(t, run, "reader callback", func() (bool, string) {
					return reads.Load() >= n, fmt.Sprintf("received %d of %d direct reads", reads.Load(), n)
				})
			}
			awaitRead(1)
			_, err = maps.Patch(ctx, name, types.MergePatchType, []byte(`{"data":{"message":"again"}}`), metav1.PatchOptions{})
			checkAPI(t, err)
			awaitRead(2)
			run.stop(t)
			if trace.count("GET "+path) != 1 || watches.Load() != 1 || reads.Load() != 2 {
				t.Fatal("expected one LIST, one watch and two direct GETs")
			}
			got := sink.codes
			if upstream == nil {
				data := run.out.Bytes()
				if bytes.Contains(data, []byte("private-")) || bytes.Contains(data, []byte(c.cfg.BearerToken)) {
					t.Fatal("manager disclosed server-supplied warning data or credentials")
				}
				got = loggedWarningCodes(t, data)
			}
			if !slices.Equal(got, []int{299, 299, 298, 297}) {
				t.Fatalf("unexpected warning codes %v", got)
			}
		})
	}
}
