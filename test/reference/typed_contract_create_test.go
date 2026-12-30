//go:build typedcreate

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// The typed view deliberately omits server metadata and extensions. Check
// that the returned observation still contains the entire server response.
type createConfigMap struct {
	Version  string `json:"apiVersion,omitempty"`
	Kind     string `json:"kind,omitempty"`
	Metadata *struct {
		Name        string            `json:"name,omitempty"`
		Generate    string            `json:"generateName,omitempty"`
		Namespace   string            `json:"namespace,omitempty"`
		UID         string            `json:"uid,omitempty"`
		Revision    string            `json:"resourceVersion,omitempty"`
		Labels      map[string]string `json:"labels,omitempty"`
		Annotations map[string]string `json:"annotations,omitempty"`
	} `json:"metadata,omitempty"`
	Data   map[string]string `json:"data,omitempty"`
	Status map[string]string `json:"status,omitempty"`
}

type createIntent struct {
	NS         string `json:"ns"`
	Name       string `json:"name"`
	Generate   string `json:"generate"`
	Desired    string `json:"desired"`
	Manager    string `json:"manager"`
	Validation string `json:"validation"`
	Dry        bool   `json:"dry"`
}

type createdPair struct {
	Observed string `json:"observed"`
	Value    string `json:"value"`
}

func createReference(ctx context.Context, endpoint string, in createIntent) (string, error) {
	api, err := newAPIClient(endpoint, "", "")
	if err != nil {
		return "", err
	}
	defer api.http.CloseIdleConnections()
	var desired createConfigMap
	if err := json.Unmarshal([]byte(in.Desired), &desired); err != nil {
		return "", err
	}
	target := Resource{Version: "v1", Kind: "ConfigMap", Namespace: in.NS}
	opts := CreateOptions{GenerateName: in.Generate, FieldManager: in.Manager, FieldValidation: in.Validation, DryRun: in.Dry}
	result, err := CreateTyped(ctx, &OperatorClient{api: api}, target, in.Name, desired, opts)
	if err != nil {
		var status *APIError
		if errors.As(err, &status) {
			if status.HTTPCode == 409 && status.Code == 409 {
				return "conflict", nil
			}
			if status.HTTPCode == 503 && status.Code == 503 {
				return "unavailable", nil
			}
			return "", err
		}
		return "rejected", nil
	}
	view, err := json.Marshal(result.Value)
	if err != nil {
		return "", err
	}
	out, err := json.Marshal(createdPair{string(result.Observed.Raw), string(view)})
	return string(out), err
}

func createBlood(ctx context.Context, endpoint string, in createIntent) (string, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	binary := os.Getenv("TYPED_CREATE_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	cmd := exec.CommandContext(ctx, binary, "--typed-create", endpoint)
	cmd.Env = []string{"PATH="}
	cmd.Stdin = bytes.NewReader(body)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

// All expected requests and both result projections are independent of the
// driver. Run the reference subtest first before building the Blood client.
func TestTypedCreateLibrary(t *testing.T) {
	const (
		discovery = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true,"verbs":["create"]}]}`
		values    = `"data":{"message":"hello 🌱","empty":""}`
		props     = `"labels":{"test":"yes"},"annotations":{"example.org/note":"a/b"}`
		desired   = `{"metadata":{` + props + `},` + values + `}`
		head      = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"namespace":"dev",`
		named     = head + `"name":"sample",` + props + `},` + values + `}`
		generated = head + `"generateName":"sample-",` + props + `},` + values + `}`
		tail      = `"uid":"server-uid","labels":{"test":"yes","server":"defaulted"}},"data":{"message":"stored","empty":""}}`
		returned  = head + `"name":"sample","resourceVersion":"42",` + tail
		assigned  = head + `"name":"sample-abc12","generateName":"sample-","resourceVersion":"99",` + tail
		extension = `"serverOnly":{"id":9007199254740993123},`
		path      = "/api/v1/namespaces/dev/configmaps"
	)
	type scenario struct {
		name   string
		input  createIntent
		post   string
		query  url.Values
		reply  string
		expect string
	}
	base := createIntent{NS: "dev", Name: "sample", Desired: desired}
	gen := createIntent{NS: "dev", Generate: "sample-", Desired: desired}
	dry := gen
	dry.Manager, dry.Validation, dry.Dry = "create/QA +fixture", "Strict", true
	override := base
	override.Desired = named
	implicit := base
	implicit.Desired = `{` + values + `}`
	explicit := gen
	explicit.Desired = generated
	cases := []scenario{
		{"named", base, named, nil, returned, "created"},
		{"binding-provides-metadata", implicit, head + `"name":"sample"},` + values + `}`, nil, returned, "created"},
		{"matching-identity", override, named, nil, returned, "created"},
		{"generated", gen, generated, nil, assigned, "created"},
		{"matching-prefix", explicit, generated, nil, assigned, "created"},
		{"generated-dry-run", dry, generated, url.Values{"fieldManager": {dry.Manager}, "fieldValidation": {"Strict"}, "dryRun": {"All"}}, strings.Replace(assigned, `"resourceVersion":"99",`, "", 1), "created"},
		{"already-exists", base, named, nil, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"AlreadyExists","code":409}`, "conflict"},
		{"generated-no-replay", gen, generated, nil, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"ServiceUnavailable","code":503}`, "unavailable"},
	}
	for name, invalid := range map[string]createIntent{
		"no-name": {NS: "dev", Desired: desired}, "both": {NS: "dev", Name: "sample", Generate: "sample-", Desired: desired},
		"unsafe-name": {NS: "dev", Name: "a/b", Desired: desired}, "bad-namespace": {NS: "*", Name: "sample", Desired: desired},
		"invalid-prefix": {NS: "dev", Generate: "Bad-", Desired: desired}, "trailing-dot": {NS: "dev", Generate: "a.", Desired: desired},
		"long-prefix":    {NS: "dev", Generate: strings.Repeat("x", 59), Desired: desired},
		"bad-validation": {NS: "dev", Name: "sample", Desired: desired, Validation: "strict"},
		"bad-manager":    {NS: "dev", Name: "sample", Desired: desired, Manager: "invalid\nname"},
	} {
		cases = append(cases, scenario{name: name, input: invalid, expect: "rejected"})
	}
	for name, doc := range map[string]string{
		"namespace": `{"metadata":{"namespace":"other"}}`, "name": `{"metadata":{"name":"other"}}`,
		"kind": `{"kind":"Secret"}`, "version": `{"apiVersion":"v2"}`,
		"uid": `{"metadata":{"uid":"stale"}}`, "revision": `{"metadata":{"resourceVersion":"1"}}`,
		"generate-on-named": `{"metadata":{"generateName":"sample-"}}`,
		"status":            `{"status":{"phase":"created"}}`,
	} {
		in := base
		in.Desired = doc
		cases = append(cases, scenario{name: "reject-" + name, input: in, expect: "rejected"})
	}
	for name, reply := range map[string]string{
		"wrong-namespace":  strings.Replace(returned, `"dev"`, `"prod"`, 1),
		"wrong-kind":       strings.Replace(returned, "ConfigMap", "Secret", 1),
		"wrong-version":    strings.Replace(returned, `"v1"`, `"v2"`, 1),
		"wrong-name":       strings.Replace(returned, "sample", "other", 1),
		"missing-uid":      strings.Replace(returned, `"uid":"server-uid",`, "", 1),
		"missing-revision": strings.Replace(returned, `"resourceVersion":"42",`, "", 1),
		"invalid-view":     strings.Replace(returned, `"stored"`, "123", 1),
	} {
		cases = append(cases, scenario{"response-" + name, base, named, nil, reply, "rejected"})
	}
	for name, reply := range map[string]string{
		"other-generated-prefix": strings.Replace(assigned, "sample-abc12", "other-abc12", 1),
		"missing-suffix":         strings.Replace(assigned, "sample-abc12", "sample-", 1),
		"inconsistent-prefix":    strings.Replace(assigned, `"sample-"`, `"other-"`, 1),
	} {
		cases = append(cases, scenario{"response-" + name, gen, generated, nil, reply, "rejected"})
	}
	for _, driver := range []struct {
		name string
		run  func(context.Context, string, createIntent) (string, error)
	}{{"reference", createReference}, {"bloodclient", createBlood}} {
		t.Run(driver.name, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					sameJSON := func(which, got, want string) {
						t.Helper()
						left, leftErr := childJSON([]byte(got))
						right, rightErr := childJSON([]byte(want))
						if leftErr != nil || rightErr != nil || !reflect.DeepEqual(left, right) {
							t.Errorf("%s got %s, expected %s", which, got, want)
						}
					}
					reply := tc.reply
					if tc.expect == "created" {
						reply = "{" + extension + reply[1:]
					}
					var mu sync.Mutex
					var calls []string
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						mu.Lock()
						defer mu.Unlock()
						op := r.Method + " " + r.URL.Path
						calls = append(calls, op)
						w.Header().Set("Content-Type", "application/json")
						switch op {
						case "GET /api/v1":
							if r.URL.RawQuery != "" {
								t.Errorf("discovery query %s", r.URL)
							}
							io.WriteString(w, discovery)
						case "POST " + path:
							if r.URL.Query().Encode() != tc.query.Encode() || r.Header.Get("Content-Type") != "application/json" {
								t.Errorf("unexpected create options %s %q", r.URL, r.Header.Get("Content-Type"))
							}
							body, err := io.ReadAll(r.Body)
							if err != nil {
								t.Error(err)
							}
							sameJSON("post", string(body), tc.post)
							switch tc.expect {
							case "conflict":
								w.WriteHeader(409)
							case "unavailable":
								w.WriteHeader(503)
							default:
								w.WriteHeader(201)
							}
							io.WriteString(w, reply)
						default:
							w.WriteHeader(400)
						}
					}))
					got, err := driver.run(ctx, strings.TrimPrefix(server.URL, "http://127.0.0.1:"), tc.input)
					server.Close()
					var want []string
					if tc.post != "" {
						want = []string{"GET /api/v1", "POST " + path}
					}
					if err != nil || !reflect.DeepEqual(calls, want) {
						t.Fatalf("calls %v, want %v; err %v", calls, want, err)
					}
					if tc.expect != "created" {
						if got != tc.expect {
							t.Fatalf("got %q, want %q", got, tc.expect)
						}
						return
					}
					var pair createdPair
					if err := json.Unmarshal([]byte(got), &pair); err != nil {
						t.Fatalf("expected observed and typed result: %v %q", err, got)
					}
					sameJSON("observed", pair.Observed, reply)
					sameJSON("typed", pair.Value, tc.reply)
				})
			}
		})
	}
}
