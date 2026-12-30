package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientAllPages(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope       = personVersion + " Person --namespace=dev"
		all         = personVersion + " Person"
		firstCursor = "a+/= &?#"
		rv          = "collection+/="
	)
	person := func(name, version string) object {
		p := indexedPerson(name, version, "site")
		p["spec"].(object)["large"] = json.Number("9007199254740993")
		return p
	}
	page := func(cursor string, items ...object) object {
		result := personList(rv, items...)
		result["kind"] = "PersonList"
		result["metadata"] = object{"resourceVersion": rv, "continue": cursor, "remainingItemCount": 0}
		return result
	}
	// The collection cursor carries the snapshot after page one. Never mix
	// resourceVersion with continue, and keep filters and page size intact.
	run := func(t *testing.T, args, path string, pages []object, want []object) {
		t.Helper()
		discovery, resources := "/apis/lab.example/v1", groupDiscovery
		if path == namespaces {
			discovery, resources = "/api/v1", coreDiscovery
		}
		var count atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			i := int(count.Add(1)) - 2
			if i == -1 && r.Method == "GET" && r.RequestURI == discovery {
				io.WriteString(w, resources)
				return
			}
			if i < 0 || i >= len(pages) || r.Method != "GET" || r.URL.Path != path {
				t.Errorf("unexpected API request %s %s", r.Method, r.URL)
				w.WriteHeader(400)
				return
			}
			query := url.Values{"limit": {"2"}, "labelSelector": {"app!=ignored,tier!=old"}, "fieldSelector": {"metadata.name!=ignored"}}
			if i == 0 {
				query.Set("resourceVersion", "rv+/=")
			} else {
				query.Set("continue", pages[i-1]["metadata"].(object)["continue"].(string))
			}
			if !reflect.DeepEqual(r.URL.Query(), query) {
				t.Errorf("page %d query %v, want %v", i, r.URL.Query(), query)
			}
			if pages[i]["kind"] == "Status" {
				w.WriteHeader(410)
			}
			json.NewEncoder(w).Encode(pages[i])
		}))
		defer s.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cmdArgs := []string{"client", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), "list"}
		cmdArgs = append(cmdArgs, strings.Fields(args)...)
		cmdArgs = append(cmdArgs, "--all-pages", "--limit=2", "--resource-version=rv+/=", "--field-selector=metadata.name!=ignored", "--label-selector=app!=ignored,tier!=old")
		cmd := exec.CommandContext(ctx, binary, cmdArgs...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || (err != nil) != (want == nil) {
			t.Fatalf("exit %v, want failure %t: %s", err, want == nil, stderr.String())
		}
		if got := int(count.Load()); got != len(pages)+1 {
			t.Fatalf("got %d requests, expected discovery + %d pages: %s", got, len(pages), stderr.String())
		}
		if want == nil {
			if len(out) > 0 {
				t.Fatalf("wrote partial list on failure: %.200s", out)
			}
			if pages[len(pages)-1]["kind"] == "Status" && (!strings.Contains(stderr.String(), "410") || !strings.Contains(stderr.String(), "Expired")) {
				t.Fatalf("missing expiry details: %s", stderr.String())
			}
			return
		}
		expected := object{"apiVersion": pages[0]["apiVersion"], "kind": pages[0]["kind"], "metadata": object{"resourceVersion": rv}, "items": want}
		b, err := json.Marshal(expected)
		if err != nil {
			t.Fatal(err)
		}
		checkClientJSON(t, out, string(b))
	}
	t.Run("ordered-and-empty-middle", func(t *testing.T) {
		x, y, z := person("z", "1"), person("a", "2"), person("third", "3")
		delete(y, "apiVersion")
		delete(y, "kind")
		run(t, scope, people, []object{page(firstCursor, x, y), page("b"), page("", z)}, []object{x, y, z})
	})
	t.Run("all-namespaces", func(t *testing.T) {
		left, right := person("kai", "1"), inNamespace("prod", person("kai", "2"))
		run(t, all, allPeople, []object{page(firstCursor, left), page("", right)}, []object{left, right})
	})
	t.Run("empty", func(t *testing.T) { run(t, scope, people, []object{page("")}, []object{}) })
	t.Run("custom-kind", func(t *testing.T) {
		x, y := person("a", "1"), person("b", "2")
		a, b := page(firstCursor, x), page("", y)
		a["kind"], b["kind"] = "Roster", "Roster"
		run(t, scope+" --list-kind=Roster", people, []object{a, b}, []object{x, y})
	})
	t.Run("cluster", func(t *testing.T) {
		ns := object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "dev", "uid": "uid-1", "resourceVersion": "1"}}
		a, b := page(firstCursor, ns), page("")
		for _, p := range []object{a, b} {
			p["apiVersion"], p["kind"] = "v1", "NamespaceList"
		}
		run(t, "v1 Namespace", namespaces, []object{a, b}, []object{ns})
	})
	first := page(firstCursor, person("a", "1"))
	t.Run("expired", func(t *testing.T) { run(t, scope, people, []object{first, exchange{}.reject(410).response}, nil) })
	t.Run("cursor-cycle", func(t *testing.T) { run(t, scope, people, []object{first, page("second"), page(firstCursor)}, nil) })
	for name, problem := range map[string]func(object, object){
		"version":          func(p, o object) { p["apiVersion"] = "v1" },
		"kind":             func(p, o object) { p["kind"] = "Roster" },
		"changed-snapshot": func(p, o object) { p["metadata"].(object)["resourceVersion"] = "other" },
		"absent-snapshot":  func(p, o object) { delete(p["metadata"].(object), "resourceVersion") },
		"continue-type":    func(p, o object) { p["metadata"].(object)["continue"] = 2 },
		"items-type":       func(p, o object) { p["items"] = object{} },
		"items-null":       func(p, o object) { p["items"] = nil },
		"duplicate":        func(p, o object) { o["metadata"].(object)["name"] = "a" },
		"item-kind":        func(p, o object) { o["kind"] = "Other" },
		"item-version":     func(p, o object) { o["apiVersion"] = "v1" },
		"item-name":        func(p, o object) { o["metadata"].(object)["name"] = "../unsafe" },
		"item-uid":         func(p, o object) { delete(o["metadata"].(object), "uid") },
		"item-rv":          func(p, o object) { delete(o["metadata"].(object), "resourceVersion") },
		"item-namespace":   func(p, o object) { o["metadata"].(object)["namespace"] = "prod" },
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			o := person("b", "2")
			p := page("", o)
			problem(p, o)
			run(t, scope, people, []object{first, p}, nil)
		})
	}
	for name, args := range map[string]string{
		"continue": "list " + scope + " --all-pages --continue=abc", "duplicate": "list " + scope + " --all-pages --all-pages", "assigned": "list " + scope + " --all-pages=true",
		"watch": "watch " + scope + " --all-pages", "get": "get " + scope + " --name=kai --all-pages", "delete-collection": "delete-collection " + scope + " --all-pages",
		"list-kind": "list " + scope + " --list-kind=Roster", "same-kind": "list " + scope + " --all-pages --list-kind=Person", "status": "list " + scope + " --all-pages --list-kind=Status",
		"empty-kind": "list " + scope + " --all-pages --list-kind=", "bad-kind": "list " + scope + " --all-pages --list-kind=Bad/Kind",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			runClientDiscovery(t, binary, clientCase{args: args}, localClientEndpoint(t), "", "")
		})
	}
}
