//go:build resources && (darwin || linux)

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const (
	transformCount = 5000
	transformLimit = 250
	transformPath  = "/api/v1/namespaces/dev/configmaps"
)

type transformStep struct {
	method, path string
	query        url.Values
	reply        []byte
}

// Construct one byte-identical paged snapshot for every run. Each field
// manager owns real ConfigMap keys and a nested set of object metadata.
func transformWorkload(t *testing.T) []transformStep {
	t.Helper()
	encode := func(v any) []byte {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	labels := object{prefix + "enabled": "true"}
	annotations := object{prefix + "message": "current"}
	data := object{"message": "current"}
	var managers []object
	for i, owner := range []string{"argocd-application-controller", "kustomize-controller", "terraform-provider-kubernetes",
		"kubectl-edit", "platform-defaults", "feature-flag-sync", "mirror-controller"} {
		group := fmt.Sprintf("platform.example.io/group-%d", i)
		checksum := fmt.Sprintf("platform.example.io/checksum-%d", i)
		labels[group], annotations[checksum] = "dev", "f9be6717"
		fields := object{}
		for _, suffix := range []string{"enabled", "region", "version", "endpoint"} {
			key := fmt.Sprintf("feature-%d-%s", i, suffix)
			data[key], fields["f:"+key] = "sample", object{}
		}
		managers = append(managers, object{
			"manager": owner, "operation": "Update", "apiVersion": "v1", "time": "2026-01-02T03:04:05Z",
			"fieldsType": "FieldsV1", "fieldsV1": object{"f:data": fields, "f:metadata": object{
				"f:labels": object{"f:" + group: object{}}, "f:annotations": object{"f:" + checksum: object{}},
			}},
		})
	}
	managed := json.RawMessage(encode(managers))
	item := func(i, rv int) object {
		name := fmt.Sprintf("cfg-%04d", i)
		return object{"apiVersion": "v1", "kind": "ConfigMap", "data": data, "metadata": object{
			"name": name, "uid": "uid-" + name, "namespace": "dev", "resourceVersion": strconv.Itoa(rv),
			"labels": labels, "annotations": annotations, "managedFields": managed,
		}}
	}
	steps := []transformStep{{"GET", "/api/v1", url.Values{}, []byte(`{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`)}}
	const selector = prefix + "enabled=true"
	version := strconv.Itoa(transformCount)
	token, listBytes := "", 0
	for start := 0; start < transformCount; start += transformLimit {
		query := url.Values{"labelSelector": {selector}, "limit": {strconv.Itoa(transformLimit)}}
		if token != "" {
			query.Set("continue", token)
		}
		end := min(start+transformLimit, transformCount)
		items := make([]object, 0, end-start)
		for i := start; i < end; i++ {
			items = append(items, item(i, i+1))
		}
		meta := object{"resourceVersion": version}
		if end < transformCount {
			token = "page/" + strconv.Itoa(end)
			meta["continue"] = token
		}
		page := encode(object{"apiVersion": "v1", "kind": "ConfigMapList", "metadata": meta, "items": items})
		listBytes += len(page)
		steps = append(steps, transformStep{"GET", transformPath, query, page})
	}
	t.Logf("objects=%d pages=%d managed_fields_bytes_per_object=%d list_bytes=%d", transformCount, len(steps)-1, len(managed), listBytes)

	// A single change to the first page's first key proves the cache and
	// queue are operational. No initial repair or per-key GET is allowed.
	data["message"] = "changed"
	event := encode(object{"type": "MODIFIED", "object": item(0, transformCount+1)})
	watch := url.Values{"watch": {"true"}, "labelSelector": {selector}, "resourceVersion": {version}, "allowWatchBookmarks": {"true"}}
	annotations[prefix+"message"] = "changed"
	return append(steps, transformStep{"GET", transformPath, watch, append(event, '\n')},
		transformStep{"PATCH", transformPath + "/cfg-0000", url.Values{}, encode(item(0, transformCount+2))})
}

// Build the streaming response from the exact list items, without re-encoding
// them. The bookmark and first live change share the response with the last
// ADDED event, so reconnecting would fail the three-request expectation.
func streamTransformWorkload(t *testing.T, pages []transformStep) []transformStep {
	t.Helper()
	var stream bytes.Buffer
	var items int
	for _, step := range pages[1 : len(pages)-2] {
		var list struct {
			Items []json.RawMessage `json:"items"`
		}
		if err := json.Unmarshal(step.reply, &list); err != nil {
			t.Fatal(err)
		}
		for _, item := range list.Items {
			stream.WriteString(`{"type":"ADDED","object":`)
			stream.Write(item)
			stream.WriteString("}\n")
			items++
		}
	}
	if items != transformCount {
		t.Fatalf("expected %d stream items, got %d", transformCount, items)
	}
	watch := pages[len(pages)-2]
	rv := watch.query.Get("resourceVersion")
	fmt.Fprintf(&stream, `{"type":"BOOKMARK","object":{"apiVersion":"v1","kind":"ConfigMap","metadata":{"resourceVersion":%q,"annotations":{"k8s.io/initial-events-end":"true"}}}}`, rv)
	stream.WriteByte('\n')
	t.Logf("initial_events=%d streaming_bytes=%d", items, stream.Len())
	stream.Write(watch.reply)
	query := url.Values{
		"watch": {"true"}, "labelSelector": {watch.query.Get("labelSelector")},
		"allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"}, "resourceVersionMatch": {"NotOlderThan"},
	}
	return []transformStep{pages[0], {"GET", transformPath, query, stream.Bytes()}, pages[len(pages)-1]}
}

func measureTransform(t *testing.T, binary string, steps []transformStep, strip bool) measurement {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	done := make(chan struct{})
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(calls.Add(1)) - 1
		if i >= len(steps) || r.Method != steps[i].method || r.URL.Path != steps[i].path ||
			!reflect.DeepEqual(r.URL.Query(), steps[i].query) || r.Header.Get("Accept") != "application/json" {
			t.Errorf("unexpected request %d: %s %s", i, r.Method, r.URL)
			w.WriteHeader(400)
			return
		}
		if r.Method == "PATCH" {
			want := object{"metadata": object{"resourceVersion": strconv.Itoa(transformCount + 1), "annotations": object{prefix + "message": "changed"}}}
			var got object
			raw, err := io.ReadAll(r.Body)
			if err != nil || json.Unmarshal(raw, &got) != nil || !reflect.DeepEqual(got, want) ||
				r.Header.Get("Content-Type") != "application/merge-patch+json" {
				t.Errorf("unexpected repair %s: %v", raw, err)
				w.WriteHeader(400)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			w.Write(steps[i].reply)
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(steps[i].reply)))
		w.Write(steps[i].reply)
		if r.Method == "PATCH" {
			w.(http.Flusher).Flush()
			close(done)
		}
	}))
	defer server.Close()
	defer cancel()
	args := []string{"manager", strings.TrimPrefix(server.URL, "http://127.0.0.1:"), "--controller=sync,v1,ConfigMap,dev,message",
		"--watch", "--cache", "--share-informers", "--list-page-size=" + strconv.Itoa(transformLimit)}
	if steps[1].query.Get("sendInitialEvents") == "true" {
		args = append(args, "--watch-list")
	}
	if strip {
		args = append(args, "--strip-managed-fields=sync,v1,ConfigMap")
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = []string{"PATH="}
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	begin := time.Now()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exit := make(chan error, 1)
	go func() { exit <- cmd.Wait() }()
	select {
	case err := <-exit:
		t.Fatalf("%s exited before repair (requests=%d): %v %s", binary, calls.Load(), err, logs.String())
	case <-done:
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			cancel()
			<-exit
			t.Fatal(err)
		}
		if err := <-exit; err != nil {
			t.Fatalf("%s shutdown: %v %s", binary, err, logs.String())
		}
	}
	m := processMeasurement(cmd.ProcessState, time.Since(begin))
	if calls.Load() != int64(len(steps)) {
		t.Fatalf("%s: expected %d requests, got %d", binary, len(steps), calls.Load())
	}
	return m
}

// Measure child-process high-water RSS, CPU and wall time through clean
// shutdown. Rotate cache modes and alternate which binary runs first.
func TestTransformResources(t *testing.T) {
	const trials = 11
	binaries := []string{"../../.build/reference", controllerLabPath}
	if selected := os.Getenv("CONTROLLER"); selected != "" {
		binaries = []string{selected}
	}
	paged := transformWorkload(t)
	streamed := streamTransformWorkload(t, paged)
	runs := make([][4][]measurement, len(binaries))
	for i := 0; i <= trials; i++ {
		for j := 0; j < 4; j++ {
			mode := (i + j) % 4
			steps := paged
			if mode >= 2 {
				steps = streamed
			}
			for k := range binaries {
				index := (i + k) % len(binaries)
				m := measureTransform(t, binaries[index], steps, mode%2 == 1)
				if i != 0 { // Discard one full warm-up for each binary and mode.
					runs[index][mode] = append(runs[index][mode], m)
				}
			}
		}
	}
	for i, binary := range binaries {
		for mode, values := range runs[i] {
			logProcessSamples(t, fmt.Sprintf("stream=%t strip=%t", mode >= 2, mode%2 == 1), binary, values)
			var wall, cpu, rss []float64
			for _, m := range values {
				wall, cpu, rss = append(wall, m.wall), append(cpu, m.cpu), append(rss, m.rss)
			}
			summary := func(v []float64) string {
				slices.Sort(v)
				return fmt.Sprintf("%.2f [p10=%.2f p90=%.2f]", v[trials/2], v[1], v[trials-2])
			}
			t.Logf("%s stream=%t strip=%t n=%d wall_ms=%s cpu_ms=%s peak_MiB=%s", binary, mode >= 2, mode%2 == 1, trials, summary(wall), summary(cpu), summary(rss))
		}
	}
}
