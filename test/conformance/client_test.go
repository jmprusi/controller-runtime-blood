package conformance

import (
	"bufio"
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
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	coreDiscovery = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[
		{"name":"namespaces","kind":"Namespace","namespaced":false},
		{"name":"configmaps","kind":"ConfigMap","namespaced":true}
	]}`
	rbacDiscovery = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"rbac.authorization.k8s.io/v1","resources":[
		{"name":"clusterroles","kind":"ClusterRole","namespaced":false}
	]}`
	// The status entry deliberately precedes its parent. A subresource must
	// never become the root URL, even if it is the only match for a kind.
	groupDiscovery = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"lab.example/v1","resources":[
		{"name":"people/status","kind":"Person","namespaced":true},
		{"name":"people/scale","kind":"Scale","namespaced":true},
		{"name":"people","kind":"Person","namespaced":true}
	]}`
	people = "/apis/lab.example/v1/namespaces/dev/people"
	person = `{"apiVersion":"lab.example/v1","kind":"Person","metadata":{"name":"kai","namespace":"dev"},
		"spec":{"notes":["é\n\"hello\" 🩸",false,null,{"id":9007199254740993}],"ratio":0.125}}`
	stored   = `{"apiVersion":"lab.example/v1","kind":"Person","metadata":{"name":"kai","namespace":"dev","resourceVersion":"73"},"status":{"ready":true}}`
	added    = `{"type":"ADDED","object":` + stored + `}`
	bookmark = `{"type":"BOOKMARK","object":{"apiVersion":"lab.example/v1","kind":"Person","metadata":{"resourceVersion":"74"}}}`
	gone     = `{"type":"ERROR","object":{"apiVersion":"v1","kind":"Status","status":"Failure","code":410,"reason":"Expired"}}`
)

type clientCase struct {
	args, input           string // Expected request body. DELETE generates it from flags.
	method, target, media string // No method means validation must prevent access.
	status                int
	reply, reason         string
}

func clientBinary(t *testing.T) string {
	t.Helper()
	binary := os.Getenv("CONTROLLER")
	if binary == "" {
		binary = filepath.Join(t.TempDir(), "reference")
		if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "../reference").CombinedOutput(); err != nil {
			t.Fatalf("build reference: %v\n%s", err, out)
		}
	}
	t.Setenv("PATH", t.TempDir())
	return binary
}

func TestClient(t *testing.T) {
	binary := clientBinary(t)
	const (
		jsonType   = "application/json"
		merge      = "application/merge-patch+json"
		apply      = "application/apply-patch+yaml"
		item       = people + "/kai"
		status     = item + "/status"
		named      = "lab.example/v1 Person --namespace=dev --name=kai"
		all        = "/apis/lab.example/v1/people"
		roles      = "/apis/rbac.authorization.k8s.io/v1/clusterroles"
		role       = `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRole","metadata":{"name":"system:controller:job-controller"},"rules":[]}`
		ns         = `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"dev"}}`
		collection = `{"apiVersion":"lab.example/v1","kind":"PersonList","metadata":{"continue":"next"},"items":[` + stored + `]}`
	)
	for name, tc := range map[string]clientCase{
		"core-cluster": {"get v1 Namespace --name=dev", "", "GET", "/api/v1/namespaces/dev", "", 200, ns, ""},
		"rbac-get":     {"get rbac.authorization.k8s.io/v1 ClusterRole --name=system:controller:job-controller", "", "GET", roles + "/system:controller:job-controller", "", 200, role, ""},
		"rbac-create":  {"create rbac.authorization.k8s.io/v1 ClusterRole", role, "POST", roles, jsonType, 201, role, ""},
		"core-namespaced": {"get v1 ConfigMap --name=app.env --namespace=dev", "", "GET", "/api/v1/namespaces/dev/configmaps/app.env", "", 200,
			`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"app.env","namespace":"dev"}}`, ""},
		"list-all": {"list lab.example/v1 Person", "", "GET", all, "", 200, collection, ""},
		"list-page": {"list lab.example/v1 Person --namespace=dev --limit=17 --continue=+/=&?# --resource-version=ra+1 --label-selector=a=b,c!=d --field-selector=metadata.name=kai",
			"", "GET", people + "?limit=17&continue=%2B%2F%3D%26%3F%23&resourceVersion=ra%2B1&labelSelector=a=b,c!=d&fieldSelector=metadata.name=kai", "", 200, collection, ""},
		"create":        {"create lab.example/v1 Person --namespace=dev --field-manager=writer", person, "POST", people + "?fieldManager=writer", jsonType, 201, stored, ""},
		"update":        {"update " + named, person, "PUT", item, jsonType, 200, stored, ""},
		"patch":         {"patch " + named, `{"spec":{"stale":null,"flag":false}}`, "PATCH", item, merge, 200, stored, ""},
		"apply":         {"apply " + named + " --field-manager=owner", person, "PATCH", item + "?fieldManager=owner", apply, 201, stored, ""},
		"delete":        {"delete " + named, "", "DELETE", item, "", 200, `{"apiVersion":"v1","kind":"Status","status":"Success"}`, ""},
		"get-status":    {"get " + named + " --subresource=status", "", "GET", status, "", 200, stored, ""},
		"update-status": {"update " + named + " --subresource=status", stored, "PUT", status, jsonType, 200, stored, ""},
		"patch-status":  {"patch " + named + " --subresource=status", `{"status":{"ready":true}}`, "PATCH", status, merge, 200, stored, ""},
		"apply-status":  {"apply " + named + " --force --subresource=status --field-manager=a+b/c", stored, "PATCH", status + "?fieldManager=a%2Bb%2Fc&force=true", apply, 200, stored, ""},
		"watch": {"watch lab.example/v1 Person --namespace=dev --resource-version=v+/=& --label-selector=a=b --field-selector=metadata.name=kai",
			"", "GET", people + "?watch=true&resourceVersion=v%2B%2F%3D%26&labelSelector=a=b&fieldSelector=metadata.name=kai", "", 200, bookmark, ""},
		"watch-expired":  {"watch lab.example/v1 Person", "", "GET", all + "?watch=true", "", 200, gone, "410 Expired"},
		"conflict":       {"patch " + named, "{}", "PATCH", item, merge, 409, `{"kind":"Status","apiVersion":"v1","code":409,"status":"Failure","reason":"Conflict"}`, "409 Conflict"},
		"status-failure": {"get " + named, "", "GET", item, "", 200, `{"kind":"Status","apiVersion":"v1","code":403,"status":"Failure","reason":"Forbidden"}`, "403 Forbidden"},
		"redirect":       {"get " + named, "", "GET", item, "", 307, "", "307"},
	} {
		t.Run(name, func(t *testing.T) { runClient(t, binary, tc) })
	}
	for name, args := range map[string]string{
		"unknown-kind":        "list lab.example/v1 person",
		"subresource-only":    "list lab.example/v1 Scale",
		"undiscovered-status": "get v1 ConfigMap --namespace=dev --name=app --subresource=status",
		"cluster-namespace":   "get v1 Namespace --name=dev --namespace=dev",
		"missing-namespace":   "get lab.example/v1 Person --name=kai",
		"missing-name":        "update lab.example/v1 Person --namespace=dev",
		"named-create":        "create " + named,
		"named-list":          "list " + named,
		"named-watch":         "watch " + named,
		"missing-manager":     "apply " + named,
		"force-merge":         "patch " + named + " --force",
		"limit-watch":         "watch lab.example/v1 Person --limit=5",
		"duplicate-name":      "get " + named + " --name=kai",
		"zero-limit":          "list lab.example/v1 Person --limit=0",
		"unsafe-name":         "get lab.example/v1 Person --namespace=dev --name=../other",
		"encoded-slash":       "get lab.example/v1 Person --namespace=dev --name=kai%2Fstatus",
		"dot-dot":             "get lab.example/v1 Person --namespace=dev --name=..",
		"query-in-name":       "get lab.example/v1 Person --namespace=dev --name=kai?watch=true",
	} {
		t.Run(name, func(t *testing.T) { runClient(t, binary, clientCase{args: args, input: person}) })
	}
	for name, body := range map[string]string{
		"missing-body": "", "syntax": `{"spec":}`, "array": "[]", "trailing": "{} {}",
		"wrong-kind": `{"kind":"Dog"}`, "wrong-version": `{"apiVersion":"v1"}`,
		"wrong-name": `{"metadata":{"name":"other"}}`, "wrong-namespace": `{"metadata":{"namespace":"other"}}`,
		"null-name": `{"metadata":{"name":null}}`, "bad-metadata": `{"metadata":[]}`,
	} {
		t.Run(name, func(t *testing.T) { runClient(t, binary, clientCase{args: "patch " + named, input: body}) })
	}
}

// UseNumber catches rounding of integers in unstructured Kubernetes resources.
func checkClientJSON(t *testing.T, got []byte, want string) {
	t.Helper()
	decode := func(b []byte) any {
		decoder := json.NewDecoder(bytes.NewReader(b))
		decoder.UseNumber()
		var value any
		if !json.Valid(b) || decoder.Decode(&value) != nil {
			t.Errorf("expected one JSON document, got %q", b)
		}
		return value
	}
	if !reflect.DeepEqual(decode(got), decode([]byte(want))) {
		t.Errorf("JSON %s, want %s", got, want)
	}
}

func runClient(t *testing.T, binary string, tc clientCase) {
	t.Helper()
	runClientAt(t, binary, tc, localClientEndpoint(t))
}

func localClientEndpoint(t *testing.T) func(http.Handler) clientEndpoint {
	return func(h http.Handler) clientEndpoint {
		server := httptest.NewServer(h)
		t.Cleanup(server.Close)
		return clientEndpoint{address: strings.TrimPrefix(server.URL, "http://127.0.0.1:")}
	}
}

type clientEndpoint struct {
	address string
	flags   []string
	secret  string
}

func runClientAt(t *testing.T, binary string, tc clientCase, serve func(http.Handler) clientEndpoint) {
	t.Helper()
	args := strings.Fields(tc.args)
	discovery, resources := "/apis/lab.example/v1", groupDiscovery
	switch args[1] {
	case "v1":
		discovery, resources = "/api/v1", coreDiscovery
	case "rbac.authorization.k8s.io/v1":
		discovery, resources = "/apis/rbac.authorization.k8s.io/v1", rbacDiscovery
	}
	runClientDiscovery(t, binary, tc, serve, discovery, resources)
}

func runClientDiscovery(t *testing.T, binary string, tc clientCase, serve func(http.Handler) clientEndpoint, discovery, resources string) {
	t.Helper()
	args := strings.Fields(tc.args)
	stream := args[0] == "watch" && tc.status == 200
	printed := make(chan struct{})
	var requests atomic.Int32
	endpoint := serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		n := requests.Add(1)
		if n == 1 && r.Method == "GET" && r.RequestURI == discovery {
			io.WriteString(w, resources)
			return
		}
		want, err := url.ParseRequestURI(tc.target)
		if n != 2 || err != nil || r.Method != tc.method || r.URL.Path != want.Path || !reflect.DeepEqual(r.URL.Query(), want.Query()) {
			t.Errorf("unexpected request %d: %s %s, expected discovery then %s %s", n, r.Method, r.URL, tc.method, tc.target)
			w.WriteHeader(400)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if tc.media != "" {
			if got := r.Header.Get("Content-Type"); got != tc.media {
				t.Errorf("Content-Type %q, want %q", got, tc.media)
			}
			checkClientJSON(t, body, tc.input)
			if tc.media == "application/json-patch+json" && string(body) != tc.input {
				t.Error("JSON Patch bytes changed in transit")
			}
		} else if len(body) > 0 {
			t.Errorf("unexpected body %s", body)
		}
		if tc.status == 307 {
			w.Header().Set("Location", "/unexpected")
		}
		w.WriteHeader(tc.status)
		if stream {
			fmt.Fprintln(w, added)
			w.(http.Flusher).Flush()
			select {
			case <-printed:
			case <-r.Context().Done():
				t.Error("watch closed before first event printed")
				return
			case <-time.After(4 * time.Second):
				t.Error("watch output buffered until EOF")
				return
			}
		}
		fmt.Fprintln(w, tc.reply)
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	args = append(args, endpoint.flags...)
	cmd := exec.CommandContext(ctx, binary, append([]string{"client", endpoint.address}, args...)...)
	if tc.method != "DELETE" {
		cmd.Stdin = strings.NewReader(tc.input)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(out)
	var first []byte
	if stream {
		first, err = reader.ReadBytes('\n')
		if err != nil {
			t.Errorf("first event: %v", err)
		}
		close(printed)
	}
	rest, err := io.ReadAll(reader)
	if err != nil {
		t.Error(err)
	}
	err = cmd.Wait()
	if secret := []byte(endpoint.secret); len(secret) > 0 && (bytes.Contains(stderr.Bytes(), secret) || bytes.Contains(first, secret) || bytes.Contains(rest, secret)) {
		t.Fatal("client disclosed bearer token")
	}
	if stream {
		checkClientJSON(t, first, added)
	}
	fail := tc.method == "" || tc.reason != ""
	if ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || (err != nil) != fail {
		t.Fatalf("exit %v, want failure %t: %s", err, fail, stderr.String())
	}
	if tc.method != "" && requests.Load() != 2 {
		t.Fatalf("expected discovery and resource request, saw %d: %s", requests.Load(), stderr.String())
	}
	for _, detail := range strings.Fields(tc.reason) {
		if !strings.Contains(stderr.String(), detail) {
			t.Errorf("expected %q in stderr %q", detail, stderr.String())
		}
	}
	if !fail {
		checkClientJSON(t, rest, tc.reply)
		if stream && bytes.Count(rest, []byte("\n")) != 1 {
			t.Errorf("expected one more JSON line, got %q", rest)
		}
	}
}
