package conformance

import (
	"bytes"
	"encoding/json"
	"io"
	"net/url"
	"strings"
	"testing"
)

const (
	metaVersion       = "meta.k8s.io/v1"
	partialKind       = "PartialObjectMetadata"
	acceptPartial     = "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1,application/json"
	acceptPartialList = "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1,application/json"
)

// Discovery and reads of other resources must never inherit the projection.
func expectAccept(t *testing.T, r request, want string) request {
	t.Helper()
	got := strings.Join(r.Request.Header.Values("Accept"), ",")
	if strings.ReplaceAll(got, ", ", ",") != want {
		t.Fatalf("%s Accept %q, want %q", r.URL, got, want)
	}
	return r
}

func partialObject(obj object) object {
	return object{"apiVersion": metaVersion, "kind": partialKind, "metadata": obj["metadata"]}
}

func partialList(rv string, objects ...object) object {
	page := snapshot(rv, objects...).response
	page["apiVersion"], page["kind"] = metaVersion, partialKind+"List"
	return page
}

func TestClientMetadataOnly(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope   = "lab.example/v1 Person --namespace=dev"
		get     = "get " + scope + " --name=kai"
		list    = "list " + scope
		watch   = "watch " + scope
		private = "private-test-payload"
	)
	start := func(t *testing.T, args string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "client", args+" --metadata-only", false)
		path, resources := "/apis/lab.example/v1", groupDiscovery
		if strings.Contains(args, "v1 Namespace") {
			path, resources = "/api/v1", coreDiscovery
		}
		r := expectAccept(t, a.expect("GET", path, nil), "application/json")
		io.WriteString(r.ResponseWriter, resources)
		close(r.done)
		return a
	}
	check := func(a *reconcileAPI, want ...object) {
		a.t.Helper()
		a.finish(false)
		lines := [][]byte{a.output}
		if len(want) > 1 {
			lines = bytes.Split(bytes.TrimSpace(a.output), []byte("\n"))
		}
		if len(lines) != len(want) {
			a.t.Fatalf("got %d JSON lines, want %d", len(lines), len(want))
		}
		for i, o := range want {
			expected, err := json.Marshal(o)
			if err != nil {
				a.t.Fatal(err)
			}
			checkClientJSON(a.t, lines[i], string(expected))
		}
	}
	rejected := func(a *reconcileAPI, details ...string) {
		a.t.Helper()
		a.failed(details...)
		if bytes.Contains(a.output, []byte(private)) {
			a.t.Error("sensitive API payload disclosed on error")
		}
	}
	kai := indexedPerson("kai", "1", private)
	kai["metadata"].(object)["generation"] = json.Number("9007199254740993")
	kai["metadata"].(object)["custom"] = object{"keep": "é"}
	kai["status"] = object{"secret": private}
	t.Run("get-fallback", func(t *testing.T) {
		a := start(t, get)
		expectAccept(t, a.expect("GET", people+"/kai", nil), acceptPartial).ok(kai)
		check(a, partialObject(kai))
	})
	t.Run("get-cluster-partial", func(t *testing.T) {
		a := start(t, "get v1 Namespace --name=dev")
		ns := partialObject(object{"metadata": object{"name": "dev", "uid": "ns-1", "resourceVersion": "1"}})
		ns["data"] = private
		expectAccept(t, a.expect("GET", namespaces+"/dev", nil), acceptPartial).ok(ns)
		check(a, partialObject(ns))
	})
	t.Run("single-page", func(t *testing.T) {
		a := start(t, list+" --limit=1 --continue=+/= --field-selector=metadata.name=kai")
		page := partialList("rv", object{"metadata": kai["metadata"], "data": private})
		page["metadata"] = object{"resourceVersion": "rv", "continue": "next", "remainingItemCount": 2}
		query := url.Values{"limit": {"1"}, "continue": {"+/="}, "fieldSelector": {"metadata.name=kai"}}
		expectAccept(t, a.expect("GET", people, query), acceptPartialList).ok(page)
		want := partialList("rv", partialObject(kai))
		want["metadata"] = page["metadata"]
		check(a, want)
	})
	// Kubernetes 1.37 may encode an empty PartialObjectMetadataList with
	// items:null. This exception is specific to the projected list type.
	for _, mode := range []string{"single", "all-pages", "missing", "full"} {
		t.Run("null-items-"+mode, func(t *testing.T) {
			args := list
			if mode == "all-pages" {
				args += " --all-pages"
			}
			a := start(t, args)
			body := partialList("225")
			body["items"] = nil
			switch mode {
			case "missing":
				delete(body, "items")
			case "full":
				body["apiVersion"], body["kind"] = personVersion, "PersonList"
			}
			expectAccept(t, a.expect("GET", people, nil), acceptPartialList).ok(body)
			if mode == "missing" || mode == "full" {
				rejected(a)
			} else {
				check(a, partialList("225"))
			}
		})
	}
	t.Run("mixed-all-pages", func(t *testing.T) {
		a := start(t, "list lab.example/v1 Person --all-pages --list-kind=Roster --label-selector=a=b --resource-version=7")
		other := inNamespace("prod", indexedPerson("kai", "2", private))
		first := personList("rv", kai)
		first["metadata"].(object)["continue"] = "a+/="
		expectAccept(t, a.expect("GET", allPeople, url.Values{"resourceVersion": {"7"}, "labelSelector": {"a=b"}}), acceptPartialList).ok(first)
		expectAccept(t, a.expect("GET", allPeople, url.Values{"continue": {"a+/="}, "labelSelector": {"a=b"}}), acceptPartialList).ok(partialList("rv", partialObject(other)))
		check(a, partialList("rv", partialObject(kai), partialObject(other)))
	})
	t.Run("watch", func(t *testing.T) {
		a := start(t, watch+" --resource-version=+&/=")
		r := expectAccept(t, a.expect("GET", people, url.Values{"watch": {"true"}, "resourceVersion": {"+&/="}}), acceptPartial)
		partial := partialObject(kai)
		partial["spec"] = private
		book := object{"metadata": object{"resourceVersion": "4"}}
		r.sendEvent("ADDED", kai)
		r.sendEvent("MODIFIED", partial)
		r.sendEvent("BOOKMARK", book)
		r.sendEvent("DELETED", kai)
		close(r.done)
		check(a, event("ADDED", partialObject(kai)), event("MODIFIED", partialObject(kai)), event("BOOKMARK", partialObject(book)), event("DELETED", partialObject(kai)))
	})
	for _, kind := range []string{"http", "watch"} {
		t.Run("redact-"+kind, func(t *testing.T) {
			failure := exchange{}.reject(403)
			failure.response["message"] = private
			if kind == "http" {
				a := start(t, get)
				expectAccept(t, a.expect("GET", people+"/kai", nil), acceptPartial).reply(failure)
				rejected(a, "403", "Forbidden")
			} else {
				a := start(t, watch)
				expectAccept(t, a.expect("GET", people, url.Values{"watch": {"true"}}), acceptPartial).ok(event("ERROR", failure.response))
				rejected(a, "403", "Forbidden")
			}
		})
	}
	for name, modify := range map[string]func(object){
		"wrong-version": func(o object) { o["apiVersion"] = "v1" },
		"foreign-kind":  func(o object) { o["kind"] = "Other" },
		"mixed-gvk":     func(o object) { o["kind"] = partialKind },
		"wrong-name":    func(o object) { o["metadata"].(object)["name"] = "other" },
		"wrong-scope":   func(o object) { o["metadata"].(object)["namespace"] = "prod" },
		"uid":           func(o object) { delete(o["metadata"].(object), "uid") },
		"rv":            func(o object) { delete(o["metadata"].(object), "resourceVersion") },
	} {
		t.Run("invalid-get-"+name, func(t *testing.T) {
			a := start(t, get)
			bad := indexedPerson("kai", "1", private)
			modify(bad)
			expectAccept(t, a.expect("GET", people+"/kai", nil), acceptPartial).ok(bad)
			rejected(a)
		})
	}
	t.Run("invalid-page", func(t *testing.T) {
		a := start(t, list+" --all-pages")
		first := partialList("rv", partialObject(kai))
		first["metadata"].(object)["continue"] = "next"
		expectAccept(t, a.expect("GET", people, nil), acceptPartialList).ok(first)
		expectAccept(t, a.expect("GET", people, url.Values{"continue": {"next"}}), acceptPartialList).ok(partialList("changed", indexedPerson("other", "2", private)))
		rejected(a)
		if bytes.Contains(a.output, []byte("9007199254740993")) {
			t.Fatal("printed unfinished snapshot")
		}
	})
	t.Run("invalid-list-item", func(t *testing.T) {
		a := start(t, "list lab.example/v1 Person")
		bad := indexedPerson("kai", "1", private)
		delete(bad["metadata"].(object), "namespace")
		expectAccept(t, a.expect("GET", allPeople, nil), acceptPartialList).ok(partialList("rv", bad))
		rejected(a)
	})
	t.Run("invalid-watch", func(t *testing.T) {
		a := start(t, watch)
		expectAccept(t, a.expect("GET", people, url.Values{"watch": {"true"}}), acceptPartial).ok(event("ADDED", inNamespace("prod", indexedPerson("kai", "1", private))))
		rejected(a)
	})
	for name, args := range map[string]string{
		"write": "patch " + scope + " --name=kai", "delete": "delete " + scope + " --name=kai", "status": get + " --subresource=status", "duplicate": list + " --metadata-only", "assigned": list + " --metadata-only=true",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			runClientDiscovery(t, binary, clientCase{args: args + " --metadata-only", input: "{}"}, localClientEndpoint(t), "", "")
		})
	}
}
