package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type createdView struct {
	Spec struct {
		N uint64 `json:"n"`
	} `json:"spec"`
}

func TestTypedCreateSpecOnly(t *testing.T) {
	target := Resource{"lab.example/v1", "Item", "dev"}
	desired := createdView{}
	desired.Spec.N = 9007199254740993
	calls := 0
	c := subresourceClient(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.Method != "POST" || req.URL.RequestURI() != "/apis/lab.example/v1/namespaces/dev/items?fieldManager=reader%2Foperator&fieldValidation=Strict" || req.Header.Get("Content-Type") != "application/json" {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL)
		}
		raw, err := io.ReadAll(req.Body)
		if err != nil || string(raw) != `{"apiVersion":"lab.example/v1","kind":"Item","metadata":{"generateName":"child-","namespace":"dev"},"spec":{"n":9007199254740993}}` {
			t.Fatalf("intent changed: %s (%v)", raw, err)
		}
		reply := `{"apiVersion":"lab.example/v1","kind":"Item","metadata":{"name":"child-abcde","generateName":"child-","namespace":"dev","uid":"new","resourceVersion":"41"},"spec":{"n":9007199254740994,"injected":true}}`
		return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader(reply))}, nil
	})
	c.api.discovered.put(&metav1.APIResourceList{GroupVersion: target.Version, APIResources: []metav1.APIResource{{Name: "items", Kind: "Item", Namespaced: true}}})
	result, err := CreateTyped(t.Context(), c, target, "", desired, CreateOptions{GenerateName: "child-", FieldManager: "reader/operator", FieldValidation: "Strict"})
	if err != nil || result.Value.Spec.N != 9007199254740994 || !strings.Contains(string(result.Observed.Raw), "injected") ||
		result.Observed.Name != "child-abcde" || calls != 1 {
		t.Fatalf("invalid result %v %v", result, err)
	}
}

func TestTypedCreateMetadata(t *testing.T) {
	target := Resource{Version: "v1", Kind: "Namespace"}
	const owner = `{"apiVersion":"v1","kind":"Node","name":"n","uid":"1","controller":true,"blockOwnerDeletion":false}`
	meta := `{"labels":{"test":"yes"},"annotations":{"k":"v"},"finalizers":["group.test/clean"],"ownerReferences":[` + owner + `]}`
	doc, err := typedCreateBody(target, "qa", "", json.RawMessage(`{"metadata":`+meta+`}`))
	if err != nil {
		t.Fatal(err)
	}
	expected, _ := childJSON([]byte(`{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"qa",` + meta[1:] + `}`))
	if !childMatches(doc, expected, true) {
		t.Fatalf("metadata changed %+v", doc)
	}
	for _, bad := range []string{
		`{"metadata":{"uid":""}}`, `{"metadata":{"creationTimestamp":null}}`, `{"metadata":{"managedFields":[]}}`,
		`{"metadata":{"resourceVersion":"41"}}`, `{"metadata":{"finalizers":["bad key"]}}`, `{"metadata":{"annotations":{"a":1}}}`,
		`{"metadata":{"ownerReferences":[` + owner + `,` + owner + `]}}`, `{"metadata":{"ownerReferences":[{"name":"bob"}]}}`,
		`{"metadata":{"name":"qa","\u006eame":"qa"}}`, `{"metadata":{"namespace":"dev"}}`, `{"Metadata":{}}`, `{"Status":null}`,
	} {
		if _, err := CreateTyped(t.Context(), nil, target, "qa", json.RawMessage(bad), CreateOptions{}); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	for _, scope := range []string{"*", "dev+qa"} {
		if _, err := CreateTyped(t.Context(), nil, Resource{"v1", "Pod", scope}, "qa", createdView{}, CreateOptions{}); err == nil {
			t.Errorf("accepted %s", scope)
		}
	}
	for _, prefix := range []string{"", "..", "Bad", "prefix.", strings.Repeat("x", 59)} {
		if _, err := CreateTyped(t.Context(), nil, target, "", createdView{}, CreateOptions{GenerateName: prefix}); err == nil {
			t.Errorf("accepted %s", prefix)
		}
	}
}

func TestTypedCreateDryRun(t *testing.T) {
	const reply = `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"qa","uid":"temporary"}}`
	target := Resource{Version: "v1", Kind: "Namespace"}
	if _, err := typedCreated(target, "qa", CreateOptions{}, []byte(reply)); err == nil {
		t.Fatal("missing persisted revision accepted")
	}
	got, err := typedCreated(target, "qa", CreateOptions{DryRun: true}, []byte(reply))
	if err != nil || got.ResourceVersion != "" || string(got.UID) != "temporary" {
		t.Fatalf("dry run result %+v %v", got, err)
	}
	for _, bad := range []string{`"resourceVersion":null`, `"uid":"duplicate"`, `"Name":"ambiguous"`, `"generateName":"other-"`} {
		if _, err := typedCreated(target, "qa", CreateOptions{DryRun: true}, []byte(strings.Replace(reply, `"uid"`, bad+`,"uid"`, 1))); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}
