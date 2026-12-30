package conformance

import (
	"bytes"
	"encoding/json"
	"net/url"
	"testing"
)

func TestClientCollectionOptions(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope   = personVersion + " Person --namespace=dev"
		list    = "list " + scope
		watch   = "watch " + scope
		match   = " --resource-version-match="
		timeout = " --timeout-seconds="
		marks   = " --allow-watch-bookmarks"
		initial = " --send-initial-events"
		older   = "NotOlderThan"
		page    = `{"apiVersion":"lab.example/v1","kind":"PersonList","metadata":{"resourceVersion":"73"},"items":[]}`
	)
	for name, tc := range map[string]clientCase{
		"exact": {args: list + match + "Exact --resource-version=73" + timeout + "1",
			target: people + "?resourceVersionMatch=Exact&resourceVersion=73&timeoutSeconds=1", reply: page},
		"zero-version": {args: list + " --resource-version=0" + match + older,
			target: people + "?resourceVersion=0&resourceVersionMatch=NotOlderThan", reply: page},
		"continue-timeout": {args: list + timeout + "2147483647 --continue=c+/=",
			target: people + "?timeoutSeconds=2147483647&continue=c%2B%2F%3D", reply: page},
		"bookmarks": {args: watch + marks + timeout + "30 --resource-version=0",
			target: people + "?watch=true&allowWatchBookmarks=true&timeoutSeconds=30&resourceVersion=0", reply: bookmark},
		"initial-without-version": {args: watch + initial,
			target: people + "?watch=true&allowWatchBookmarks=true&sendInitialEvents=true&resourceVersionMatch=NotOlderThan", reply: bookmark},
		"initial-explicit": {args: watch + match + older + marks + initial + " --resource-version=rv+/=",
			target: people + "?watch=true&allowWatchBookmarks=true&sendInitialEvents=true&resourceVersionMatch=NotOlderThan&resourceVersion=rv%2B%2F%3D", reply: bookmark},
	} {
		t.Run(name, func(t *testing.T) {
			tc.method, tc.status = "GET", 200
			runClient(t, binary, tc)
		})
	}
	const filters = " --metadata-only --timeout-seconds=45 --label-selector=tier=a,b!=c --field-selector=metadata.name!=old"
	start := func(t *testing.T, args string) (*reconcileAPI, url.Values) {
		t.Helper()
		a := startRuntime(t, binary, "client", args+filters, false)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		return a, url.Values{"labelSelector": {"tier=a,b!=c"}, "fieldSelector": {"metadata.name!=old"}, "timeoutSeconds": {"45"}}
	}
	check := func(t *testing.T, body []byte, want object) {
		t.Helper()
		b, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		checkClientJSON(t, body, string(b))
	}
	kai := indexedPerson("kai", "1", "private")
	t.Run("all-pages", func(t *testing.T) {
		a, q := start(t, list+" --all-pages --limit=1 --resource-version=rv+/="+match+older)
		q.Set("limit", "1")
		q.Set("resourceVersion", "rv+/=")
		q.Set("resourceVersionMatch", older)
		first := partialList("73", partialObject(kai))
		first["metadata"].(object)["continue"] = "page+/=&"
		expectAccept(t, a.expect("GET", people, q), acceptPartialList).ok(first)
		q.Del("resourceVersion")
		q.Del("resourceVersionMatch")
		q.Set("continue", "page+/=&")
		other := indexedPerson("other", "2", "private")
		expectAccept(t, a.expect("GET", people, q), acceptPartialList).ok(partialList("73", partialObject(other)))
		a.finish(false)
		check(t, a.output, partialList("73", partialObject(kai), partialObject(other)))
	})
	t.Run("initial-bookmark-and-live-update", func(t *testing.T) {
		a, q := start(t, watch+initial+" --resource-version=rv+/=")
		q.Set("watch", "true")
		q.Set("resourceVersion", "rv+/=")
		q.Set("resourceVersionMatch", older)
		q.Set("sendInitialEvents", "true")
		q.Set("allowWatchBookmarks", "true")
		stream := expectAccept(t, a.expect("GET", people, q), acceptPartial)
		end := partialObject(object{"metadata": object{"resourceVersion": "73", "annotations": object{"k8s.io/initial-events-end": "true"}}})
		live := indexedPerson("kai", "74", "private-update")
		stream.sendEvent("ADDED", kai)
		stream.sendEvent("BOOKMARK", end)
		stream.sendEvent("MODIFIED", live)
		close(stream.done)
		a.finish(false)
		want := []object{event("ADDED", partialObject(kai)), event("BOOKMARK", end), event("MODIFIED", partialObject(live))}
		lines := bytes.Split(bytes.TrimSpace(a.output), []byte("\n"))
		if len(lines) != len(want) {
			t.Fatalf("got %d JSON lines, want %d", len(lines), len(want))
		}
		for i, o := range want {
			check(t, lines[i], o)
		}
	})
	const rv = " --resource-version=4"
	for name, args := range map[string]string{
		"missing-version":           list + match + older,
		"zero-exact":                list + match + "Exact --resource-version=0",
		"continue":                  list + rv + match + older + " --continue=next",
		"unknown":                   list + rv + match + "exact",
		"empty":                     list + rv + match,
		"duplicate-match":           list + rv + match + older + match + older,
		"watch-match":               watch + rv + marks + match + older,
		"initial-exact":             watch + initial + rv + match + "Exact",
		"initial-on-list":           list + initial,
		"bookmarks-on-list":         list + marks,
		"assigned-initial":          watch + initial + "=true",
		"assigned-bookmarks":        watch + marks + "=false",
		"duplicate-initial":         watch + initial + initial,
		"duplicate-bookmarks":       watch + marks + marks,
		"get-timeout":               "get " + scope + " --name=kai" + timeout + "3",
		"delete-collection-timeout": "delete-collection " + scope + timeout + "3",
		"duplicate-timeout":         list + timeout + "12" + timeout + "12",
		"overflow-timeout":          list + timeout + "2147483648",
		"empty-timeout":             watch + timeout,
		"zero-timeout":              watch + timeout + "0",
		"negative-timeout":          watch + timeout + "-1",
		"signed-timeout":            watch + timeout + "+1",
		"fraction-timeout":          watch + timeout + "1.5",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "client", args, false).finish(true)
		})
	}
}
