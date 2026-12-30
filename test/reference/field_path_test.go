package main

import (
	"slices"
	"strings"
	"testing"
)

func TestFieldPathValues(t *testing.T) {
	obj := readerObject("app", "1", "null")
	obj.Raw = []byte(`{
		"metadata":{"labels":{"app.kubernetes.io/name":"nested","app":{"kubernetes":{"io/name":"other"}}}},
		"spec":{
			"containers":[null,{"envFrom":[true,{"configMapRef":{"name":"z"}},{},{"configMapRef":{"name":["","a",7,"z"]}}]},
				{"envFrom":{}},{"envFrom":[{"configMapRef":{"name":"b"}}]}],
			"groups":[[{},{"roles.example/Key_1":["first",null,"first"]}],false,[{"roles.example/Key_1":"last"}]],
			"matrix":[["a",7],["b",["c"]]], "a_2-b":{"9":"nine"}
		}
	}`)
	for path, want := range map[string][]string{
		`metadata.labels["app.kubernetes.io/name"]`:       {"nested"},
		`metadata["labels"]["app.kubernetes.io/name"]`:    {"nested"},
		`metadata["name"]`:                                {"app"},
		`spec.containers[*].envFrom[*].configMapRef.name`: {"z", "a", "z", "b"},
		`spec.groups[*][*]["roles.example/Key_1"]`:        {"first", "first", "last"},
		"spec.matrix":             nil,
		"spec.matrix[*]":          {"a", "b"},
		"spec.matrix[*][*]":       {"a", "b", "c"},
		"spec.containers.envFrom": nil,
		"spec.a_2-b.9":            {"nine"},
		"spec.a_2-b[*]":           nil,
		"spec" + strings.Repeat(".missing", 4096): nil,
	} {
		extract, err := fieldKeys(path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if got := extract(obj); !slices.Equal(got, want) {
			t.Fatalf("%s: got %q, want %q", path, got, want)
		}
	}
}

func TestFieldPathValidation(t *testing.T) {
	for _, path := range []string{
		"", ".", "a.", "a..b", "a[*].", "[*]", ".a", "a.[*]", "a[*]b", "a.[]", "a[0]", "a[-1]",
		"a[*", "a[**]", "a[ * ]", "a[*]]", "a[?(@.kind)]", "a.*", "a['key']", "a[key]", "a.b/c",
		`["key"]`, `a["key"`, `a["key"]b`, `a.["key"]`, `a["key" ]`, `a[""]`, `a["*"]`, `a["bad key"]`,
		`a["bad\u002ekey"]`, `a["bad\"key"]`, `a["bad\/key"]`, `a["UPPER/key"]`, `a["bad../key"]`,
		`a["/key"]`, `a["key/"]`, `a["x/y/z"]`, `a["-key"]`, `a["key."]`, `a["` + strings.Repeat("x", 64) + `"]`,
	} {
		if _, err := fieldKeys(path); err == nil {
			t.Errorf("accepted %q", path)
		}
	}
}

func TestFieldPathIndexedChanges(t *testing.T) {
	path := `spec.containers[*].envFrom[*].configMapRef.name`
	store, err := newReaderStore(readerResource, []string{path})
	if err != nil {
		t.Fatal(err)
	}
	obj := readerObject("app", "1", "null")
	obj.Raw = []byte(`{"spec":{"containers":[{"envFrom":[{"configMapRef":{"name":"z"}},{"configMapRef":{"name":"a"}}]},{"envFrom":[{"configMapRef":{"name":"z"}}]}]}}`)
	changed, keys, err := store.dynamicChange(obj, false)
	if err != nil || !changed || !slices.Equal(keys[path], []string{"a", "z"}) {
		t.Fatalf("first keys %v %v", keys, err)
	}
	obj.ResourceVersion = "2"
	obj.Raw = []byte(`{"spec":{"containers":[{"envFrom":[{"configMapRef":{"name":"b"}}]}]}}`)
	_, keys, err = store.dynamicChange(obj, false)
	if err != nil || !slices.Equal(keys[path], []string{"a", "b", "z"}) {
		t.Fatalf("updated keys %v %v", keys, err)
	}
	obj.Raw = nil
	_, keys, err = store.dynamicChange(obj, true)
	if err != nil || !slices.Equal(keys[path], []string{"b"}) {
		t.Fatalf("deleted keys %v %v", keys, err)
	}
}
