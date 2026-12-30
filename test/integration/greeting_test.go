//go:build greeting || resources

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	greetingPath = "/apis/lab.example/v1/namespaces/dev/greetings"
	childPath    = "/api/v1/namespaces/dev/configmaps"
	foreignKey   = "another.example/protect"
	ourKey       = "lab.example/greeting"
)

type greetingOwner struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	UID        string `json:"uid"`
	Controller bool   `json:"controller"`
}

type greetingMeta struct {
	Name       string          `json:"name,omitempty"`
	Namespace  string          `json:"namespace,omitempty"`
	UID        string          `json:"uid,omitempty"`
	Version    string          `json:"resourceVersion,omitempty"`
	Generation int             `json:"generation,omitempty"`
	Finalizers []string        `json:"finalizers,omitempty"`
	Owners     []greetingOwner `json:"ownerReferences,omitempty"`
	Deleting   string          `json:"deletionTimestamp,omitempty"`
}

type greetingDoc struct {
	APIVersion    string            `json:"apiVersion"`
	Kind          string            `json:"kind"`
	Meta          greetingMeta      `json:"metadata"`
	Spec          map[string]string `json:"spec,omitempty"`
	Data          map[string]string `json:"data,omitempty"`
	Status        map[string]any    `json:"status,omitempty"`
	Preconditions greetingMeta      `json:"preconditions,omitzero"`
}

// Keep state across fresh processes. Each successful mutation changes the
// revision, and an external writer can race the status update.
type greetingAPI struct {
	mu                       sync.Mutex
	t                        *testing.T
	roots, children          map[string]*greetingDoc
	revision                 int
	conflict                 bool
	writes, lists, conflicts int
	rootReads, childReads    int
}

func (a *greetingAPI) revisionOf(d *greetingDoc) {
	a.revision++
	d.Meta.Version = "opaque-" + strconv.Itoa(a.revision)
}

func (a *greetingAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	write := func(v any) {
		if err := json.NewEncoder(w).Encode(v); err != nil {
			a.t.Errorf("response: %v", err)
		}
	}
	reject := func() {
		a.t.Errorf("unexpected request %s %s", r.Method, r.URL)
		w.WriteHeader(400)
	}
	switch r.Method + " " + r.URL.RequestURI() {
	case "GET /apis/lab.example/v1":
		io.WriteString(w, `{"kind":"APIResourceList","groupVersion":"lab.example/v1","resources":[{"name":"greetings","kind":"Greeting","namespaced":true},{"name":"greetings/status","kind":"Greeting","namespaced":true}]}`)
		return
	case "GET /api/v1":
		io.WriteString(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`)
		return
	case "GET " + greetingPath:
		a.lists++
		items := make([]*greetingDoc, 0, len(a.roots))
		for _, root := range a.roots {
			items = append(items, root)
		}
		write(map[string]any{"apiVersion": "lab.example/v1", "kind": "GreetingList", "metadata": map[string]string{"resourceVersion": strconv.Itoa(a.revision)}, "items": items})
		return
	}
	var body greetingDoc
	if r.Method != "GET" {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			reject()
			return
		}
	}
	if r.Method == "POST" && r.URL.Path == childPath {
		name := body.Meta.Name
		root := a.roots[name]
		if root == nil || !slices.Contains(root.Meta.Finalizers, ourKey) || a.children[name] != nil ||
			body.Kind != "ConfigMap" || body.APIVersion != "v1" || body.Meta.Namespace != "dev" ||
			!slices.Equal(body.Meta.Owners, []greetingOwner{{root.APIVersion, root.Kind, name, root.Meta.UID, true}}) {
			reject()
			return
		}
		body.Meta.UID = "cm-" + name
		a.revisionOf(&body)
		a.children[name] = &body
		a.writes++
		w.WriteHeader(201)
		write(&body)
		return
	}
	resource, name, found := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/namespaces/dev/")
	if !found {
		reject()
		return
	}
	collection, tail, _ := strings.Cut(name, "/")
	key, sub, _ := strings.Cut(tail, "/")
	var doc *greetingDoc
	isRoot := resource == "apis/lab.example/v1" && collection == "greetings"
	if isRoot {
		if r.Method == "GET" {
			a.rootReads++
		}
		doc = a.roots[key]
	} else if resource == "api/v1" && collection == "configmaps" {
		if r.Method == "GET" {
			a.childReads++
		}
		doc = a.children[key]
	} else {
		reject()
		return
	}
	if doc == nil {
		w.WriteHeader(404)
		return
	}
	switch r.Method {
	case "GET":
		write(doc)
		return
	case "DELETE":
		if isRoot || doc.Meta.UID == "foreign" || body.Preconditions.UID != doc.Meta.UID || body.Preconditions.Version != doc.Meta.Version ||
			!slices.Contains(a.roots[key].Meta.Finalizers, ourKey) {
			reject()
			return
		}
		delete(a.children, key)
		a.writes++
		w.WriteHeader(202)
		write(doc)
		return
	case "PATCH":
		if doc.Meta.UID == "foreign" || body.Meta.Version != doc.Meta.Version || r.Header.Get("Content-Type") != "application/merge-patch+json" {
			reject()
			return
		}
		switch {
		case isRoot && sub == "status":
			if a.conflict {
				a.conflict = false
				a.conflicts++
				doc.Status["external"] = "retained"
				a.revisionOf(doc)
				w.WriteHeader(409)
				return
			}
			for k, v := range body.Status {
				doc.Status[k] = v
			}
		case isRoot && sub == "" && slices.Contains(body.Meta.Finalizers, foreignKey):
			if child := a.children[key]; child != nil && child.Meta.UID != "foreign" && !slices.Contains(body.Meta.Finalizers, ourKey) {
				reject()
				return
			}
			doc.Meta.Finalizers = body.Meta.Finalizers
		case !isRoot && sub == "" && len(body.Data) == 1:
			doc.Data["message"] = body.Data["message"]
		default:
			reject()
			return
		}
		a.revisionOf(doc)
		a.writes++
		write(doc)
	default:
		reject()
	}
}

func TestGreetingRestart(t *testing.T) {
	for _, app := range []struct {
		name string
		args []string
	}{{"reference", []string{"operator"}}, {"greeting", nil}, {"greeting-standalone", nil}} {
		t.Run(app.name, func(t *testing.T) {
			const roots = 64
			a := &greetingAPI{t: t, roots: map[string]*greetingDoc{}, children: map[string]*greetingDoc{}, conflict: true}
			for i := range roots {
				name := fmt.Sprintf("g-%02d", i)
				d := &greetingDoc{APIVersion: "lab.example/v1", Kind: "Greeting",
					Meta: greetingMeta{Name: name, Namespace: "dev", UID: "root-" + name, Generation: 1, Finalizers: []string{foreignKey}},
					Spec: map[string]string{"message": "héllo 🌎\n\"" + name}, Status: map[string]any{"external": "untouched"}}
				a.revisionOf(d)
				a.roots[name] = d
			}
			const blocked = "g-00"
			a.children[blocked] = &greetingDoc{APIVersion: "v1", Kind: "ConfigMap", Meta: greetingMeta{Name: blocked, Namespace: "dev", UID: "foreign", Version: "foreign-rv"}, Data: map[string]string{"message": "protected"}}
			s := httptest.NewServer(a)
			defer s.Close()
			run := func(phase string, want int) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				a.mu.Lock()
				a.writes, a.lists = 0, 0
				a.mu.Unlock()
				args := append(slices.Clone(app.args), strings.TrimPrefix(s.URL, "http://127.0.0.1:"), "dev", "--workers=4", "--retry-base-ms=1")
				cmd := exec.CommandContext(ctx, "../../.build/"+app.name, args...)
				cmd.Env = []string{"PATH="}
				out, err := cmd.CombinedOutput()
				a.mu.Lock()
				defer a.mu.Unlock()
				if err != nil || a.lists != 1 || a.writes != want || a.conflicts != 1 {
					t.Fatalf("%s: lists=%d writes=%d (want %d) conflicts=%d: %v %s", phase, a.lists, a.writes, want, a.conflicts, err, out)
				}
			}
			run("provision", 3*roots-1)
			run("settled", 0)
			a.mu.Lock()
			retained := 0
			for name, root := range a.roots {
				ok := name != blocked
				if root.Status["external"] == "retained" {
					retained++
				}
				if root.Status["ready"] != ok || root.Status["observedGeneration"] != float64(1) ||
					!slices.Equal(root.Meta.Finalizers, []string{foreignKey, ourKey}) {
					t.Errorf("bad root %q: %#v", name, root)
				}
				if ok && a.children[name].Data["message"] != root.Spec["message"] {
					t.Errorf("unreconciled %q", name)
				}
			}
			child := a.children["g-01"]
			child.Data["message"] = "drift"
			child.Data["other"] = "keep"
			a.revisionOf(child)
			root := a.roots["g-02"]
			root.Meta.Generation++
			root.Spec["message"] = "edited"
			a.revisionOf(root)
			a.mu.Unlock()
			if retained != 1 {
				t.Fatalf("preserved %d external status edits, want one", retained)
			}
			run("repair and update", 3)
			run("settled again", 0)
			a.mu.Lock()
			if child.Data["message"] != a.roots["g-01"].Spec["message"] || child.Data["other"] != "keep" ||
				a.children["g-02"].Data["message"] != "edited" || root.Status["observedGeneration"] != float64(2) {
				t.Error("repair lost a field or generation")
			}
			for _, d := range a.roots {
				d.Meta.Deleting = "2026-01-02T03:04:05Z"
				a.revisionOf(d)
			}
			a.mu.Unlock()
			run("cleanup", 2*roots-1)
			run("cleanup again", 0)
			a.mu.Lock()
			defer a.mu.Unlock()
			if len(a.children) != 1 || a.children[blocked] == nil || a.children[blocked].Data["message"] != "protected" {
				t.Error("cleanup changed a foreign child or left a managed child behind")
			}
			for name, d := range a.roots {
				if !slices.Equal(d.Meta.Finalizers, []string{foreignKey}) {
					t.Errorf("%s unexpected finalizers %v", name, d.Meta.Finalizers)
				}
			}
		})
	}
}
