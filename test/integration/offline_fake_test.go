//go:build offline

package integration

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// Run one sequence through controller-runtime's fake and the public Blood
// test client. Only GET advances @rv. A write before the next GET therefore
// deliberately reuses the old revision. UID and revision formats are opaque.
type fakeStep struct {
	Verb   string `json:"verb"`
	NS     string `json:"ns"`
	Body   string `json:"body"`
	Status bool   `json:"status"`
	Dry    bool   `json:"dry"`
	Labels string `json:"labels"`
	Fields string `json:"fields"`
}

type fakeResult struct {
	Code int    `json:"code"`
	Raw  string `json:"raw"`
}

func fakeScenario() []fakeStep {
	const first = `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"hello","namespace":"dev","finalizers":["example.org/hold"]},"spec":{"message":"one"}}`
	return []fakeStep{
		{Verb: "get", NS: "dev"},
		{Verb: "create", NS: "dev", Body: first},
		{Verb: "create", NS: "dev", Body: first},
		{Verb: "create", NS: "qa", Body: `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"hello","namespace":"qa"},"spec":{"message":"other"}}`},
		{Verb: "get", NS: "dev"},
		{Verb: "patch", NS: "dev", Status: true, Body: `{"metadata":{"resourceVersion":"@rv"},"status":{"ready":true},"spec":{"message":"ignore"}}`},
		{Verb: "patch", NS: "dev", Body: `{"metadata":{"resourceVersion":"@rv"},"spec":{"message":"stale"}}`},
		{Verb: "delete", NS: "dev"},
		{Verb: "get", NS: "dev"},
		{Verb: "update", NS: "dev", Body: `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"hello","namespace":"dev","resourceVersion":"@rv","finalizers":["example.org/hold"]},"spec":{"message":"two","extra":"unowned"},"status":{"ready":false}}`},
		{Verb: "get", NS: "dev"},
		{Verb: "patch", NS: "dev", Body: `{"metadata":{"resourceVersion":"@rv"},"spec":{"message":"three","extra":null}}`},
		{Verb: "list"},
		{Verb: "list", NS: "dev"},
		{Verb: "get", NS: "dev"},
		{Verb: "delete", NS: "dev"},
		{Verb: "get", NS: "dev"},
		{Verb: "patch", NS: "dev", Body: `{"metadata":{"resourceVersion":"@rv","finalizers":[]}}`},
		{Verb: "get", NS: "dev"},
		{Verb: "list"},
		{Verb: "get", NS: "qa"},
		{Verb: "delete", NS: "qa"},
		{Verb: "list"},
		{Verb: "create", NS: "dev", Body: `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"hello","namespace":"dev","labels":{"tier":"blue","active":"yes"}},"spec":{"message":"a,b=c"}}`},
		{Verb: "create", NS: "qa", Body: `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"hello","namespace":"qa","labels":{"tier":"green"}},"spec":{"message":"other"}}`},
		{Verb: "list", Labels: "tier in (blue,canary),active"},
		{Verb: "list", Labels: "tier!=red,!active"},
		{Verb: "list", Fields: "spec.message=other"},
		{Verb: "list", Fields: "metadata.namespace==dev,spec.message=a\\,b\\=c", Labels: "active=yes"},
		{Verb: "list", Fields: "metadata.namespace=dev", Labels: "tier=green"},
		{Verb: "list", NS: "qa", Fields: "spec.message=a\\,b\\=c"},
		{Verb: "patch", NS: "qa", Body: `{"metadata":{"labels":{"tier":"blue"}},"spec":{"message":"changed"}}`},
		{Verb: "list", Labels: "tier=blue", Fields: "spec.message==changed"},
		{Verb: "list", Fields: "spec.message=other"},
		{Verb: "list", Labels: "tier=blue"},
	}
}

func runUpstreamFake(t *testing.T, steps []fakeStep) []fakeResult {
	t.Helper()
	ctx := t.Context()
	gvk := schema.GroupVersionKind{Group: "lab.example", Version: "v1", Kind: "Greeting"}
	obj := func(ns string) *unstructured.Unstructured {
		item := &unstructured.Unstructured{}
		item.SetGroupVersionKind(gvk)
		item.SetNamespace(ns)
		item.SetName("hello")
		return item
	}
	api := fake.NewClientBuilder().WithStatusSubresource(obj("dev")).WithGlobalResourceVersionCounter().
		WithIndex(obj("dev"), "spec.message", func(o client.Object) []string {
			msg, ok, _ := unstructured.NestedString(o.(*unstructured.Unstructured).Object, "spec", "message")
			if !ok {
				return nil
			}
			return []string{msg}
		}).
		WithIndex(obj("dev"), "metadata.namespace", func(o client.Object) []string { return []string{o.GetNamespace()} }).
		Build()
	out := make([]fakeResult, len(steps))
	rev := ""
	for i, step := range steps {
		o := obj(step.NS)
		var dry []string
		if step.Dry {
			dry = []string{"All"}
		}
		body := []byte(strings.ReplaceAll(step.Body, "@rv", rev))
		var err error
		var value any
		switch step.Verb {
		case "get":
			err = api.Get(ctx, client.ObjectKeyFromObject(o), o)
			if err == nil {
				rev = o.GetResourceVersion()
				value = o
			}
		case "create", "update":
			if err := o.UnmarshalJSON(body); err != nil {
				t.Fatal(err)
			}
			if step.Verb == "create" {
				err = api.Create(ctx, o, &client.CreateOptions{DryRun: dry})
			} else if step.Status {
				err = api.Status().Update(ctx, o, &client.SubResourceUpdateOptions{UpdateOptions: client.UpdateOptions{DryRun: dry}})
			} else {
				err = api.Update(ctx, o, &client.UpdateOptions{DryRun: dry})
			}
		case "patch", "jsonpatch":
			kind := types.MergePatchType
			if step.Verb == "jsonpatch" {
				kind = types.JSONPatchType
			}
			p := client.RawPatch(kind, body)
			if step.Status {
				err = api.Status().Patch(ctx, o, p, &client.SubResourcePatchOptions{PatchOptions: client.PatchOptions{DryRun: dry}})
			} else {
				err = api.Patch(ctx, o, p, &client.PatchOptions{DryRun: dry})
			}
		case "list", "delete-collection":
			list := &unstructured.UnstructuredList{}
			list.SetGroupVersionKind(gvk.GroupVersion().WithKind("GreetingList"))
			listOpts := client.ListOptions{Namespace: step.NS}
			if step.Labels != "" {
				s, err := labels.Parse(step.Labels)
				if err != nil {
					t.Fatal(err)
				}
				listOpts.LabelSelector = s
			}
			if step.Fields != "" {
				s, err := fields.ParseSelector(step.Fields)
				if err != nil {
					t.Fatal(err)
				}
				listOpts.FieldSelector = s
			}
			switch {
			case step.Verb == "list":
				err = api.List(ctx, list, &listOpts)
				value = list
			case step.Fields == "":
				err = api.DeleteAllOf(ctx, o, &client.DeleteAllOfOptions{
					ListOptions: listOpts, DeleteOptions: client.DeleteOptions{DryRun: dry},
				})
			default:
				// v0.25.3 fake.DeleteAllOf ignores field selectors. Use the
				// indexed List oracle plus per-object Delete for these cases
				// only. Deleting the wider label match would lose data.
				err = api.List(ctx, list, &listOpts)
				for j := range list.Items {
					if err != nil {
						break
					}
					err = api.Delete(ctx, &list.Items[j], &client.DeleteOptions{DryRun: dry})
				}
			}
		case "delete":
			err = api.Delete(ctx, o, client.Preconditions{ResourceVersion: &rev}, &client.DeleteOptions{DryRun: dry})
		default:
			t.Fatal("unknown fake step")
		}
		if err != nil {
			// controller-runtime's offline fake returns JSON Patch application
			// errors directly. Normalize only these known failures to the
			// Invalid response from an API transport. Preserve real status
			// errors, in particular resourceVersion conflicts and NotFound.
			if step.Verb == "jsonpatch" && (errors.Is(err, jsonpatch.ErrTestFailed) ||
				errors.Is(err, jsonpatch.ErrMissing) || errors.Is(err, jsonpatch.ErrInvalidIndex)) {
				out[i].Code = 422
				continue
			}
			status, ok := err.(apierrors.APIStatus)
			if !ok {
				t.Fatalf("step %d %s: %v", i, step.Verb, err)
			}
			out[i].Code = int(status.Status().Code)
		} else if value != nil {
			encoded, err := json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			out[i].Raw = string(encoded)
		}
	}
	return out
}

func verifyFake(t *testing.T, steps []fakeStep, got []fakeResult) {
	t.Helper()
	wantCodes := map[int]int{0: 404, 2: 409, 6: 409, 7: 409, 18: 404}
	wantList := map[int][]string{12: {"dev/hello=three", "qa/hello=other"}, 13: {"dev/hello=three"}, 19: {"qa/hello=other"}, 22: {},
		25: {"dev/hello=a,b=c"}, 26: {"qa/hello=other"}, 27: {"qa/hello=other"}, 28: {"dev/hello=a,b=c"}, 29: {}, 30: {},
		32: {"qa/hello=changed"}, 33: {}, 34: {"dev/hello=a,b=c", "qa/hello=changed"},
	}
	wantMessage := map[int]string{4: "one", 8: "one", 10: "two", 14: "three", 16: "three", 20: "other"}
	seen := map[string]bool{}
	if len(got) != len(steps) {
		t.Fatalf("got %d fake replies for %d steps", len(got), len(steps))
	}
	for i, r := range got {
		if r.Code != wantCodes[i] {
			t.Fatalf("step %d %s code=%d want=%d", i, steps[i].Verb, r.Code, wantCodes[i])
		}
		if want, ok := wantList[i]; ok {
			var list unstructured.UnstructuredList
			if err := list.UnmarshalJSON([]byte(r.Raw)); err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, item := range list.Items {
				msg, _, _ := unstructured.NestedString(item.Object, "spec", "message")
				names = append(names, fmt.Sprintf("%s/%s=%s", item.GetNamespace(), item.GetName(), msg))
			}
			slices.Sort(names)
			if !slices.Equal(names, want) {
				t.Fatalf("step %d list=%v want=%v", i, names, want)
			}
		}
		if want, ok := wantMessage[i]; ok {
			var item unstructured.Unstructured
			if err := item.UnmarshalJSON([]byte(r.Raw)); err != nil {
				t.Fatal(err)
			}
			msg, _, _ := unstructured.NestedString(item.Object, "spec", "message")
			extra, hasExtra, _ := unstructured.NestedString(item.Object, "spec", "extra")
			ready, hasReady, _ := unstructured.NestedBool(item.Object, "status", "ready")
			statusExpected := i >= 8 && i <= 16
			rev := item.GetResourceVersion()
			if msg != want || item.GetNamespace() != steps[i].NS || item.GetName() != "hello" ||
				ready != statusExpected || hasReady != statusExpected || (i == 10) != hasExtra || hasExtra && extra != "unowned" ||
				(item.GetDeletionTimestamp() != nil) != (i == 16) || (steps[i].NS == "dev") != slices.Equal(item.GetFinalizers(), []string{"example.org/hold"}) ||
				rev == "" || seen[rev] {
				t.Fatalf("step %d unexpected snapshot: %s", i, r.Raw)
			}
			seen[rev] = true
		}
	}
}

func runBloodFake(t *testing.T, steps []fakeStep) []fakeResult {
	t.Helper()
	encoded, err := json.Marshal(steps)
	if err != nil {
		t.Fatal(err)
	}
	binary := os.Getenv("OFFLINE_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	cmd := exec.CommandContext(t.Context(), binary, "--offline")
	cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
	cmd.Stdin = bytes.NewReader(encoded)
	data, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("offline test client: %v, %s", err, data)
	}
	var got []fakeResult
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func fakePatchScenario() []fakeStep {
	get := fakeStep{Verb: "get", NS: "dev"}
	patch := func(body string) fakeStep { return fakeStep{Verb: "jsonpatch", NS: "dev", Body: body} }
	status := func(body string) fakeStep { step := patch(body); step.Status = true; return step }
	return []fakeStep{
		{Verb: "create", NS: "dev", Body: `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"hello","namespace":"dev","finalizers":["example.org/hold"]},"spec":{"message":"first","attrs":{"old":true},"items":[{"name":"one","large":9007199254740993},{"name":"two"}],"unknown":{"keep":true}}}`},
		get,
		patch(`[
			{"op":"test","path":"/metadata/resourceVersion","value":"@rv"},
			{"op":"add","path":"/metadata/annotations","value":{}},
			{"op":"add","path":"/metadata/annotations/example.org~1a~0b","value":"yes"},
			{"op":"add","path":"/spec/attrs/msg~1k~0","value":"hello"},
			{"op":"remove","path":"/spec/attrs/old"},
			{"op":"replace","path":"/spec/message","value":"second"},
			{"op":"add","path":"/spec/items/1","value":{"name":"inserted"}},
			{"op":"add","path":"/spec/items/-","value":null},
			{"op":"add","path":"/status","value":{"ready":false}}
		]`),
		get,
		status(`[{"op":"add","path":"/status","value":{"ready":false,"history":["first"]}},{"op":"replace","path":"/spec/message","value":"ignore"}]`),
		get,
		status(`[
			{"op":"test","path":"/status/ready","value":false},
			{"op":"replace","path":"/status/ready","value":true},
			{"op":"copy","from":"/spec/message","path":"/status/history/-"},
			{"op":"move","from":"/status/history/1","path":"/status/history/0"}
		]`),
		get,
		patch(`[
			{"op":"test","path":"/spec/items/0","value":{"large":9007199254740993,"name":"one"}},
			{"op":"move","from":"/spec/items/0","path":"/spec/items/2"},
			{"op":"copy","from":"/spec/items/2","path":"/spec/items/-"},
			{"op":"replace","path":"/spec/items/2/name","value":"changed"},
			{"op":"remove","path":"/spec/items/0"},
			{"op":"copy","from":"/spec/attrs","path":"/spec/shadow"},
			{"op":"move","from":"/spec/attrs/msg~1k~0","path":"/spec/attrs/moved"},
			{"op":"replace","path":"/status/ready","value":false}
		]`),
		get,
		patch(`[{"op":"replace","path":"/spec/message","value":"abort"},{"op":"test","path":"/status/ready","value":false}]`),
		get,
		patch(`[{"op":"remove","path":"/spec/items/99"}]`),
		get,
		status(`[{"op":"move","from":"/status/history/0","path":"/status/absent/key"}]`),
		get,
		patch(`[{"op":"add","path":"/spec/missing/key","value":1}]`),
		get,
		patch(`[{"op":"replace","path":"/spec/message","value":"final"}]`),
		patch(`[{"op":"test","path":"/metadata/resourceVersion","value":"@rv"},{"op":"replace","path":"/spec/message","value":"stale"}]`),
		patch(`[{"op":"replace","path":"/metadata/resourceVersion","value":"@rv"},{"op":"replace","path":"/spec/message","value":"stale"}]`),
		get,
		{Verb: "list", NS: "dev", Fields: "spec.message=final"},
		{Verb: "delete", NS: "dev"},
		get,
		patch(`[{"op":"test","path":"/metadata/resourceVersion","value":"@rv"},{"op":"remove","path":"/metadata/finalizers/0"}]`),
		get,
		patch(`[{"op":"add","path":"/metadata/labels","value":{}}]`),
	}
}

func verifyFakePatches(t *testing.T, steps []fakeStep, got []fakeResult) {
	t.Helper()
	if len(got) != len(steps) {
		t.Fatalf("got %d JSON Patch responses, want %d", len(got), len(steps))
	}
	codes := map[int]int{10: 422, 12: 422, 14: 422, 16: 422, 19: 422, 20: 409, 26: 404, 27: 404}
	const initial = `{"message":"first","attrs":{"old":true},"items":[{"name":"one","large":9007199254740993},{"name":"two"}],"unknown":{"keep":true}}`
	const inserted = `{"message":"second","attrs":{"msg/k~":"hello"},"items":[{"name":"one","large":9007199254740993},{"name":"inserted"},{"name":"two"},null],"unknown":{"keep":true}}`
	const moved = `{"message":"second","attrs":{"moved":"hello"},"shadow":{"msg/k~":"hello"},"items":[{"name":"two"},{"name":"changed","large":9007199254740993},null,{"name":"one","large":9007199254740993}],"unknown":{"keep":true}}`
	parse := func(raw string) map[string]any {
		var m map[string]any
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&m); err != nil {
			t.Fatalf("invalid JSON %s: %v", raw, err)
		}
		return m
	}
	var last map[string]any
	var rv string
	for i, r := range got {
		if r.Code != codes[i] {
			t.Fatalf("step %d %s: got code %d, want %d", i, steps[i].Verb, r.Code, codes[i])
		}
		if i == 22 {
			items, ok := parse(r.Raw)["items"].([]any)
			if !ok || len(items) != 1 || !reflect.DeepEqual(items[0], last) {
				t.Fatalf("JSON Patch did not update field index: %s", r.Raw)
			}
		}
		if steps[i].Verb != "get" || r.Code != 0 {
			continue
		}
		item := parse(r.Raw)
		meta, ok := item["metadata"].(map[string]any)
		if !ok {
			t.Fatalf("step %d: missing object metadata: %s", i, r.Raw)
		}
		if i > 9 && i < 18 {
			if !reflect.DeepEqual(last, item) {
				t.Fatalf("step %d: patch failure mutated stored state: %s", i, r.Raw)
			}
			continue
		}
		spec := initial
		if i >= 3 {
			spec = inserted
		}
		if i >= 9 {
			spec = moved
		}
		if i >= 21 {
			spec = strings.Replace(spec, "second", "final", 1)
		}
		var status any
		if i == 5 {
			status = parse(`{"ready":false,"history":["first"]}`)
		}
		if i >= 7 {
			status = parse(`{"ready":true,"history":["second","first"]}`)
		}
		current, _ := meta["resourceVersion"].(string)
		if current == "" || current == rv || meta["name"] != "hello" || meta["namespace"] != "dev" ||
			!reflect.DeepEqual(item["spec"], parse(spec)) || !reflect.DeepEqual(item["status"], status) ||
			(i == 24) != (meta["deletionTimestamp"] != nil) || !reflect.DeepEqual(meta["finalizers"], []any{"example.org/hold"}) ||
			i >= 3 && !reflect.DeepEqual(meta["annotations"], parse(`{"example.org/a~b":"yes"}`)) {
			t.Fatalf("step %d: unexpected JSON Patch snapshot: %s", i, r.Raw)
		}
		last, rv = item, current
	}
}

type fakeRunner func(*testing.T, []fakeStep) []fakeResult

func verifyFakeCollections(t *testing.T, run fakeRunner) int {
	t.Helper()
	create := func(ns, name, tier, msg string, hold bool) fakeStep {
		finalizers := ""
		if hold {
			finalizers = `,"finalizers":["example.org/hold"]`
		}
		return fakeStep{Verb: "create", NS: ns, Body: fmt.Sprintf(
			`{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":%q,"namespace":%q,"labels":{"tier":%q}%s},"spec":{"message":%q}}`,
			name, ns, tier, finalizers, msg)}
	}
	steps := []fakeStep{
		create("dev", "one", "blue", "a,b=c", false),
		create("dev", "two", "blue", "other", false),
		create("dev", "three", "green", "a,b=c", false),
		create("dev", "hello", "red", "hold", true),
		create("qa", "hello", "blue", "a,b=c", false),
	}
	expected := map[int][]string{}
	check := func(want ...string) {
		expected[len(steps)] = want
		steps = append(steps, fakeStep{Verb: "list"})
	}
	check("dev/hello", "dev/one", "dev/three", "dev/two", "qa/hello")
	steps = append(steps, fakeStep{Verb: "delete-collection", NS: "dev", Labels: "tier=blue", Fields: `spec.message=a\,b\=c`})
	check("dev/hello", "dev/three", "dev/two", "qa/hello")
	steps = append(steps, fakeStep{Verb: "delete-collection", NS: "dev", Fields: `spec.message==a\,b\=c,metadata.namespace=dev`})
	check("dev/hello", "dev/two", "qa/hello")
	steps = append(steps, fakeStep{Verb: "delete-collection", NS: "dev", Labels: "tier=absent"})
	check("dev/hello", "dev/two", "qa/hello")
	steps = append(steps, fakeStep{Verb: "delete-collection", NS: "dev", Labels: "tier in (blue,red)"})
	check("dev/hello:terminating", "qa/hello")
	steps = append(steps, fakeStep{Verb: "get", NS: "dev"},
		fakeStep{Verb: "patch", NS: "dev", Body: `{"metadata":{"resourceVersion":"@rv","finalizers":[]}}`})
	check("qa/hello")
	steps = append(steps, fakeStep{Verb: "delete-collection", NS: "qa"})
	check()
	got := run(t, steps)
	if len(got) != len(steps) {
		t.Fatalf("collection: got %d replies for %d steps", len(got), len(steps))
	}
	snapshots := map[string]map[string]any{}
	for i, r := range got {
		if r.Code != 0 {
			t.Fatalf("collection step %d %s: code=%d", i, steps[i].Verb, r.Code)
		}
		want, ok := expected[i]
		if !ok {
			continue
		}
		var list unstructured.UnstructuredList
		if err := list.UnmarshalJSON([]byte(r.Raw)); err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, item := range list.Items {
			name := item.GetNamespace() + "/" + item.GetName()
			if item.GetDeletionTimestamp() != nil {
				before := unstructured.Unstructured{Object: snapshots[name]}
				if before.GetResourceVersion() == "" || before.GetResourceVersion() == item.GetResourceVersion() ||
					!slices.Equal(item.GetFinalizers(), []string{"example.org/hold"}) {
					t.Fatalf("collection step %d: invalid terminating object: %s", i, r.Raw)
				}
				name += ":terminating"
			}
			if previous := snapshots[name]; previous != nil && !reflect.DeepEqual(previous, item.Object) {
				t.Fatalf("collection step %d changed an unselected object: %s", i, r.Raw)
			}
			snapshots[name] = item.Object
			names = append(names, name)
		}
		slices.Sort(names)
		if !slices.Equal(names, want) {
			t.Fatalf("collection step %d: list=%v want=%v", i, names, want)
		}
	}
	return len(steps)
}

// The upstream fake short-circuits DryRunAll before looking up an object
// or applying a patch. Check success and unchanged snapshots, not admission
// validation, conflict detection, or a simulated apiserver response body.
func verifyFakeDryRun(t *testing.T, run fakeRunner) int {
	t.Helper()
	const body = `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"hello","namespace":"dev","labels":{"tier":"blue"},"finalizers":["example.org/hold"]},"spec":{"message":"one"}}`
	const update = `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"hello","namespace":"dev","resourceVersion":"@rv"},"spec":{"message":"two"},"status":{"ready":true}}`
	get := fakeStep{Verb: "get", NS: "dev"}
	steps := []fakeStep{
		{Verb: "create", NS: "dev", Body: body, Dry: true}, get,
		{Verb: "delete", NS: "dev", Dry: true},
		{Verb: "create", NS: "dev", Body: body}, get,
	}
	for _, step := range []fakeStep{
		{Verb: "create", Body: body},
		{Verb: "update", Body: update},
		{Verb: "update", Body: update, Status: true},
		{Verb: "patch", Body: `{"spec":{"message":"two"}}`},
		{Verb: "patch", Body: `{"status":{"ready":true}}`, Status: true},
		{Verb: "jsonpatch", Body: `[{"op":"replace","path":"/spec/message","value":"two"}]`},
		{Verb: "jsonpatch", Body: `[{"op":"add","path":"/status","value":{"ready":true}}]`, Status: true},
		{Verb: "patch", Body: `{"metadata":{"resourceVersion":"stale"}}`},
		{Verb: "delete"},
		{Verb: "delete-collection", Labels: "tier=blue"},
		{Verb: "delete-collection", Fields: "spec.message=one", Labels: "tier=blue"},
	} {
		step.NS, step.Dry = "dev", true
		steps = append(steps, step, get)
	}
	got := run(t, steps)
	if len(got) != len(steps) {
		t.Fatalf("dry run: got %d replies for %d steps", len(got), len(steps))
	}
	for i, r := range got {
		want := 0
		if i == 1 {
			want = 404
		}
		if r.Code != want {
			t.Fatalf("dry run step %d %s: code=%d want=%d", i, steps[i].Verb, r.Code, want)
		}
		if steps[i].Verb == "get" && i >= 4 && (r.Raw == "" || r.Raw != got[4].Raw) {
			t.Fatalf("dry run step %d changed stored object: %s", i, r.Raw)
		}
	}
	return len(steps)
}

func TestOfflineFake(t *testing.T) {
	check := func(t *testing.T, run fakeRunner) {
		steps := fakeScenario()
		verifyFake(t, steps, run(t, steps))
		patches := fakePatchScenario()
		verifyFakePatches(t, patches, run(t, patches))
		collections := verifyFakeCollections(t, run)
		dry := verifyFakeDryRun(t, run)
		t.Logf("%d operations including %d JSON Patch, %d collection and %d dry-run scenario steps", len(steps)+len(patches)+collections+dry, len(patches), collections, dry)
	}
	t.Run("upstream", func(t *testing.T) { check(t, runUpstreamFake) })
	t.Run("blood", func(t *testing.T) { check(t, runBloodFake) })
}
