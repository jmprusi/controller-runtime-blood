package main

import "testing"

func TestCountMatches(t *testing.T) {
	a := readerObject("a", "1", `["blue","red"]`)
	b := readerObject("b", "1", `"red"`)
	c := readerObject("c", "1", `"green"`)
	b.Labels["app"] = "other"
	_, reader := readerFixture(t, a, b, c)
	set := WatchSet{
		Names:  []string{"a", "c", "missing", ""},
		Fields: map[string][]string{"spec.groups": {"red", "red", "blue", ""}, "metadata.name": {"b"}},
	}
	check := func(filters CacheQuery, want int) {
		t.Helper()
		got, err := reader.CountMatches(readerResource, set, filters)
		if err != nil || got != want {
			t.Fatalf("count %+v: got %d, %v, want %d", filters, got, err, want)
		}
	}
	check(CacheQuery{}, 3)
	check(CacheQuery{Labels: map[string]string{"app": "worker"}, Fields: map[string]string{"spec.node": "west"}}, 2)
	check(CacheQuery{Fields: map[string]string{"spec.node": "east"}}, 0)
	set.Fields["unknown"] = []string{"blue"}
	if _, err := reader.CountMatches(readerResource, set, CacheQuery{}); err == nil {
		t.Fatal("ignored unknown route")
	}
	set = WatchSet{}
	check(CacheQuery{}, 0)
	if _, err := reader.CountMatches(readerResource, set, CacheQuery{Fields: map[string]string{"unknown": "red"}}); err == nil {
		t.Fatal("ignored unknown filter")
	}
}
