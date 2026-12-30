//go:build typedmerge

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// This view deliberately omits the selector, the pod spec outside containers,
// the environment of each container, status details and server metadata.
type deploymentEdit struct {
	Metadata struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		Replicas int64 `json:"replicas"`
		Template *struct {
			Spec struct {
				Containers []struct {
					Name  string `json:"name"`
					Image string `json:"image"`
				} `json:"containers"`
			} `json:"spec"`
		} `json:"template,omitempty"`
	} `json:"spec"`
	Status *struct {
		Ready *int64 `json:"readyReplicas,omitempty"`
	} `json:"status,omitempty"`
}

type editInput struct {
	Observed string `json:"observed"`
	Desired  string `json:"desired"`
	Status   bool   `json:"status"`
}

func editReference(ctx context.Context, endpoint string, in editInput) (string, error) {
	api, err := newAPIClient(endpoint, "", "")
	if err != nil {
		return "", err
	}
	defer api.http.CloseIdleConnections()
	b := Binding{resource: Resource{Version: "apps/v1", Kind: "Deployment", Namespace: "dev"}}
	obj, err := b.decode([]byte(in.Observed), false)
	if err != nil {
		return "rejected", nil
	}
	var desired deploymentEdit
	if err := json.Unmarshal([]byte(in.Desired), &desired); err != nil {
		return "", err
	}
	write := MergeTyped[deploymentEdit]
	if in.Status {
		write = MergeStatusTyped[deploymentEdit]
	}
	written, err := write(ctx, &OperatorClient{api: api}, obj, desired)
	if apierrors.IsConflict(err) {
		return "conflict", nil
	}
	if err != nil {
		return "rejected", nil
	}
	if written {
		return "written", nil
	}
	return "unchanged", nil
}

func editBlood(ctx context.Context, endpoint string, in editInput) (string, error) {
	raw, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--typed-merge", endpoint)
	cmd.Env = []string{"PATH="}
	cmd.Stdin = bytes.NewReader(raw)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

// Same HTTP fixture, expected result and complete patch for both public APIs.
// Rejected inputs and no-ops cannot even perform discovery.
func TestTypedMergeLibrary(t *testing.T) {
	const env = `,"env":[{"name":"MODE","value":"live"}]`
	const base = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"web","namespace":"dev","uid":"original","resourceVersion":"41","labels":{"drop":"old","keep":"me"},"annotations":{"unknown":"intact"}},"spec":{"replicas":2,"unknown":900719925474099312345,"template":{"spec":{"containers":[{"name":"web","image":"web:v1"` + env + `}]}}},"status":{"readyReplicas":1,"unmodeled":true}}`
	const scale = `{"metadata":{"resourceVersion":"41"},"spec":{"replicas":4}}`
	full := strings.Replace(base, env, "", 1)
	set := func(s, from, to string) string { return strings.Replace(s, from, to, 1) }
	removeTemplate := func(raw string) string {
		return raw[:strings.Index(raw, `,"template":`)] + raw[strings.Index(raw, `},"status":`):]
	}
	const ready = `{"metadata":{"resourceVersion":"41"},"status":{"readyReplicas":2}}`
	statusEdit := set(base, `"readyReplicas":1`, `"readyReplicas":2`)
	withoutStatus := base[:strings.Index(base, `,"status":`)] + "}"
	nullStatus := strings.TrimSuffix(withoutStatus, "}") + `,"status":null}`
	for _, driver := range []struct {
		name string
		run  func(context.Context, string, editInput) (string, error)
	}{{"reference", editReference}, {"bloodclient", editBlood}} {
		t.Run(driver.name, func(t *testing.T) {
			for _, tc := range []struct{ name, before, after, result, patch, subresource string }{
				{"unchanged", base, base, "unchanged", "", ""},
				{"only-unmodeled-diff", base, full, "unchanged", "", ""},
				{"scale", base, set(base, `"replicas":2`, `"replicas":4`), "written", scale, ""},
				{"stale", base, set(base, `"replicas":2`, `"replicas":4`), "conflict", scale, ""},
				{"labels", base, set(base, `"drop":"old"`, `"new":"yes"`), "written", `{"metadata":{"resourceVersion":"41","labels":{"drop":null,"new":"yes"}}}`, ""},
				{"complete-array", full, set(full, "web:v1", "web:v2"), "written", `{"metadata":{"resourceVersion":"41"},"spec":{"template":{"spec":{"containers":[{"name":"web","image":"web:v2"}]}}}}`, ""},
				{"complete-removal", full, removeTemplate(full), "written", `{"metadata":{"resourceVersion":"41"},"spec":{"template":null}}`, ""},
				{"partial-array", base, set(base, "web:v1", "web:v2"), "rejected", "", ""},
				{"partial-removal", base, removeTemplate(base), "rejected", "", ""},
				{"status", base, set(base, `"readyReplicas":1`, `"readyReplicas":2`), "rejected", "", ""},
				{"name", base, set(base, `"name":"web"`, `"name":"other"`), "rejected", "", ""},
				{"duplicate", set(base, `"unknown":`, `"replicas":3,"unknown":`), base, "rejected", "", ""},
				{"no-revision", set(base, `"resourceVersion":"41"`, `"resourceVersion":""`), base, "rejected", "", ""},
				{"status-unchanged", base, base, "unchanged", "", "/status"},
				{"status-ready", base, statusEdit, "written", ready, "/status"},
				{"status-conflict", base, statusEdit, "conflict", ready, "/status"},
				{"status-initial", withoutStatus, statusEdit, "written", ready, "/status"},
				{"status-initial-null", nullStatus, statusEdit, "written", ready, "/status"},
				{"status-delete-field", base, set(base, `"readyReplicas":1,`, ""), "written", `{"metadata":{"resourceVersion":"41"},"status":{"readyReplicas":null}}`, "/status"},
				{"status-protect-spec", base, set(statusEdit, `"replicas":2`, `"replicas":4`), "rejected", "", "/status"},
				{"status-protect-labels", base, set(statusEdit, `"drop":"old"`, `"new":"yes"`), "rejected", "", "/status"},
				{"status-protect-whole", base, withoutStatus, "rejected", "", "/status"},
				{"status-protect-identity", base, set(statusEdit, `"name":"web"`, `"name":"other"`), "rejected", "", "/status"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					var mu sync.Mutex
					var calls []string
					patch := "PATCH /apis/apps/v1/namespaces/dev/deployments/web" + tc.subresource
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						mu.Lock()
						defer mu.Unlock()
						op := r.Method + " " + r.URL.RequestURI()
						calls = append(calls, op)
						w.Header().Set("Content-Type", "application/json")
						switch op {
						case "GET /apis/apps/v1":
							io.WriteString(w, `{"groupVersion":"apps/v1","resources":[{"name":"deployments","kind":"Deployment","namespaced":true,"verbs":["patch"]},{"name":"deployments/status","kind":"Deployment","namespaced":true,"verbs":["patch"]}]}`)
						case patch:
							body, err := io.ReadAll(r.Body)
							got, gotErr := childJSON(body)
							want, wantErr := childJSON([]byte(tc.patch))
							if err != nil || gotErr != nil || wantErr != nil || !reflect.DeepEqual(got, want) || r.Header.Get("Content-Type") != "application/merge-patch+json" {
								t.Errorf("unexpected patch %q %s, expected %s", r.Header.Get("Content-Type"), body, tc.patch)
							}
							if tc.result == "conflict" {
								w.WriteHeader(http.StatusConflict)
								io.WriteString(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409}`)
							} else {
								w.WriteHeader(http.StatusNoContent)
							}
						default:
							t.Errorf("unexpected %s", op)
							w.WriteHeader(http.StatusBadRequest)
						}
					}))
					result, err := driver.run(ctx, strings.TrimPrefix(server.URL, "http://127.0.0.1:"), editInput{tc.before, tc.after, tc.subresource == "/status"})
					server.Close()
					var want []string
					if tc.patch != "" {
						want = []string{"GET /apis/apps/v1", patch}
					}
					if err != nil || result != tc.result || !reflect.DeepEqual(calls, want) {
						t.Fatalf("got %q %v err %v, want %q %v", result, calls, err, tc.result, want)
					}
				})
			}
		})
	}
}
