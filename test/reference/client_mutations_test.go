package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

type mutationTransport func(*http.Request) (*http.Response, error)

func (f mutationTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestClientMutationRequests(t *testing.T) {
	const patch = " \n" + `[
 {"op":"test","path":"/metadata/uid","value":"before"},
 {"op":"add","path":"/items/-","value":123456789012345678901234567890},
 {"op":"copy","from":"/items/0","path":"/a~0b~1c"},
 {"op":"move","from":"/items/0","path":"/items/1"},
 {"op":"remove","path":"/items/0"},
 {"op":"replace","path":"","value":null,"extra":false}
]` + "\n"
	const item = "/api/v1/namespaces/dev/pods/demo"
	for _, tc := range []struct{ args, path, media, body string }{
		{"delete", item, "", ""},
		{"delete --precondition-uid=u-1 --precondition-resource-version=rv=1 --grace-period-seconds=0 --propagation-policy=Orphan", item, "application/json", `{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"uid":"u-1","resourceVersion":"rv=1"},"gracePeriodSeconds":0,"propagationPolicy":"Orphan"}`},
		{"delete --propagation-policy=Background", item, "application/json", `{"kind":"DeleteOptions","apiVersion":"v1","propagationPolicy":"Background"}`},
		{"delete --precondition-resource-version=v1", item, "application/json", `{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"resourceVersion":"v1"}}`},
		{"patch --patch-type=json --subresource=status --field-manager=operator", item + "/status?fieldManager=operator", "application/json-patch+json", patch},
		{"patch --patch-type=merge", item, "application/merge-patch+json", `{"metadata":{"resourceVersion":"2"}}`},
	} {
		t.Run(tc.args, func(t *testing.T) {
			args := strings.Fields(tc.args)
			op, err := parseOperation(append([]string{args[0], "v1", "Pod", "--namespace=dev", "--name=demo"}, args[1:]...))
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			api := apiClient{base: "http://fixture", http: &http.Client{Transport: mutationTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					const discovery = `{"groupVersion":"v1","resources":[{"name":"pods","kind":"Pod","namespaced":true},{"name":"pods/status","kind":"Pod","namespaced":true}]}`
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(discovery))}, nil
				}
				if req.Method != strings.ToUpper(op.verb) || req.URL.RequestURI() != tc.path || req.Header.Get("Content-Type") != tc.media {
					t.Fatalf("unexpected request %s %s %s", req.Method, req.URL.RequestURI(), req.Header.Get("Content-Type"))
				}
				body, err := io.ReadAll(req.Body)
				if err != nil {
					t.Fatal(err)
				}
				if op.verb == "delete" && tc.body != "" {
					var got, want map[string]any
					if json.Unmarshal(body, &got) != nil || json.Unmarshal([]byte(tc.body), &want) != nil || !reflect.DeepEqual(got, want) {
						t.Fatalf("unexpected delete options %s", body)
					}
				} else if !bytes.Equal(body, []byte(tc.body)) {
					t.Fatalf("changed request body %q", body)
				}
				return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
			})}}
			var body []byte
			if op.hasBody() {
				body = []byte(tc.body)
			}
			if err := api.execute(t.Context(), op, body, io.Discard); err != nil || calls != 2 {
				t.Fatalf("calls=%d, error=%v", calls, err)
			}
		})
	}
}

func TestClientMutationValidation(t *testing.T) {
	for _, flags := range []string{
		"delete --precondition-uid=", "delete --propagation-policy=background", "delete --grace-period-seconds=-1",
		"delete --grace-period-seconds=+1", "delete --grace-period-seconds=9223372036854775808", "delete --grace-period-seconds=1.5",
		"delete --precondition-uid=a --precondition-uid=b", "patch --precondition-resource-version=v1", "update --patch-type=json",
		"patch --patch-type=JSON", "patch --patch-type=json --patch-type=merge", "get --propagation-policy=Foreground",
	} {
		args := strings.Fields(flags)
		if _, err := parseOperation(append([]string{args[0], "v1", "Pod", "--name=demo"}, args[1:]...)); err == nil {
			t.Errorf("accepted %q", flags)
		}
	}
	if _, err := parseOperation([]string{"delete", "v1", "Pod", "--name=demo", "--precondition-uid=a\nb"}); err == nil {
		t.Fatal("accepted control character")
	}
	if op, err := parseOperation([]string{"delete", "v1", "Pod", "--name=demo", "--grace-period-seconds=9223372036854775807", "--propagation-policy=Foreground"}); err != nil || *op.deleteOptions.GracePeriodSeconds != 9223372036854775807 {
		t.Fatalf("grace maximum: %v", err)
	}
	for _, bad := range []string{
		"", "null", "{}", "[null]", "[1]", "[] []", "[{}]", `[{"op":"add","path":""}]`, `[{"op":"remove","path":null}]`,
		`[{"op":"test","path":"/a"}]`, `[{"op":"replace","path":"bad","value":1}]`, `[{"op":"copy","path":"/x"}]`,
		`[{"op":"move","from":"/parent","path":"/parent/child"}]`, `[{"op":"copy","from":"/a~2b","path":"/b"}]`,
		`[{"op":"remove","path":"/ends~"}]`, `[{"op":"append","path":"/key"}]`, `[{"op":"remove","op":"remove","path":"/x"}]`,
	} {
		if validateJSONPatch([]byte(bad)) == nil {
			t.Errorf("accepted patch %s", bad)
		}
	}
	for _, good := range []string{"[]", `[{"op":"test","path":"","value":null}]`, `[{"op":"move","from":"/a","path":"/abc"}]`} {
		if err := validateJSONPatch([]byte(good)); err != nil {
			t.Errorf("%s: %v", good, err)
		}
	}
}
