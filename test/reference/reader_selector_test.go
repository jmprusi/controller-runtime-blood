package main

import (
	"strings"
	"testing"
)

func TestCacheSelectorMatching(t *testing.T) {
	a := readerObject("a", "1", `"red"`)
	a.Labels["example.org/Team_1"] = "in"
	a.Labels["revision"] = "007"
	b := readerObject("b", "1", `"red"`)
	delete(b.Labels, "empty")
	b.Labels["revision"] = "not-a-number"
	c := readerObject("c", "1", `"red"`)
	c.Labels = nil
	_, reader := readerFixture(t, a, b, c)
	set := WatchSet{Names: []string{"a", "b"}, Fields: map[string][]string{"spec.groups": {"red"}}}
	for _, tc := range []struct {
		raw  string
		want []string
	}{
		{"app", []string{"a", "b"}}, {"!app", []string{"c"}},
		{"empty=", []string{"a"}}, {"empty ==", []string{"a"}}, {"empty!=", []string{"b", "c"}},
		{"empty in ()", []string{"a"}}, {"empty in (,v)", []string{"a"}}, {"empty in (v,,w)", []string{"a"}},
		{"empty notin(v,)", []string{"b", "c"}}, {"empty, !missing", []string{"a"}},
		{"app!=worker", []string{"c"}}, {"example.org/Team_1 in (in,notin)", []string{"a"}},
		{"example.org/Team_1 notin (in)", []string{"b", "c"}},
		{"revision > 6,revision < 8", []string{"a"}}, {"revision<7", nil},
		{"revision<9223372036854775807", []string{"a"}},
		{"\tapp == worker , \nempty in ( a, ,c) ,!missing\r", []string{"a"}},
		{"in,notin", nil}, {"app=worker,app!=worker", nil},
	} {
		selectors := cacheSelectors{}
		if err := selectors.add("pods," + tc.raw); err != nil {
			t.Fatalf("%q: %v", tc.raw, err)
		}
		query := CacheQuery{Selector: selectors["pods"]}
		requireReaderNames(t, reader, query, tc.want...)
		count, err := reader.CountMatches(readerResource, set, query)
		if err != nil || count != len(tc.want) {
			t.Fatalf("count for %q: %d, %v", tc.raw, count, err)
		}
	}
	selected := cacheSelectors{}
	if err := selected.add("pods,empty!="); err != nil {
		t.Fatal(err)
	}
	query := CacheQuery{Selector: selected["pods"], Labels: map[string]string{"app": "worker"}, Fields: map[string]string{"spec.groups": "red"}}
	requireReaderNames(t, reader, query, "b")
	query.Fields["spec.groups"] = "green"
	requireReaderNames(t, reader, query)
}

func TestCacheSelectorValidation(t *testing.T) {
	for _, raw := range []string{
		"", " \r\n\t", ",", "x,", ",x", "x,,y", "x in", "x notin x", "x in (a b)", "x in (a))",
		"x===a", "x!a", "!a=b", "a>=2", "a>-1", "a<+1", "a>1.5", "a>9223372036854775808",
		"Bad.Example/key", "bad_/x", "a//b", "a=bad!", strings.Repeat("a", 64),
	} {
		if err := (cacheSelectors{}).add("pods," + raw); err == nil {
			t.Fatalf("accepted malformed selector %q", raw)
		}
	}
	s := cacheSelectors{}
	if s.add(",x") == nil || s.add("pods") == nil || s.add("pods,ok") != nil || s.add("pods,bad") == nil {
		t.Fatal("expected a controller, one selector, and no duplicates")
	}
}
