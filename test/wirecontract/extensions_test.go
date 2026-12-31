//go:build protobuf

package wirecontract

import (
	"encoding/json"
	"testing"

	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
)

// Exercise the JSON-specific wire wrappers directly. This tests serialization,
// including valid schema vocabulary outside structural CRD admission rules.
func TestWireCRDSchema(t *testing.T) {
	const schemaJSON = `{
   "$schema":"https://json-schema.org/draft-04/schema#","type":"object",
   "properties":{
     "numbers":{"type":"number","maximum":1e21,"minimum":-1e-7,"multipleOf":0.125},
     "zeros":{"maximum":0,"minimum":-0,"multipleOf":1e-6},
     "payload":{"default":{"exact":9007199254740993,"raw":[true,false,null,1.2300,{}]},
       "example":"sample","enum":[null,false,0,{"nested":[-9223372036854775808,"x"]}]},
     "array":{"type":"array","items":{"oneOf":[{"type":"string"},{"type":"integer"}]}},
     "tuple":{"items":[{"$ref":"#/definitions/count"},{"type":"boolean"}],"additionalItems":false},
     "map":{"additionalProperties":{"type":"string","maxLength":9223372036854775807}},
     "closed":{"additionalProperties":false},"open":{"additionalProperties":true},
     "complex":{"allOf":[{"not":{"type":"number"}}],"anyOf":[{},{"type":"string"}]},
     "validation":{"x-kubernetes-validations":[{"rule":"self != 0","message":"nonzero","optionalOldSelf":false}]}
   },
   "dependencies":{"a":["b","c"],"b":{"required":["a"]},"empty":[]},
   "definitions":{"count":{"type":"integer","minimum":-0.1}},
   "patternProperties":{"^preserve$":{"x-kubernetes-preserve-unknown-fields":true}},
   "additionalItems":{"type":"string"}
 }`
	scheme := runtime.NewScheme()
	if err := ext.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	codec := protobuf.NewSerializer(scheme, scheme)
	var props ext.JSONSchemaProps
	if err := json.Unmarshal([]byte(schemaJSON), &props); err != nil {
		t.Fatal(err)
	}
	crd := ext.CustomResourceDefinition{
		ObjectMeta: meta.ObjectMeta{Name: "samples.fixture.example", ResourceVersion: "350", UID: "sample-uid"},
		Spec: ext.CustomResourceDefinitionSpec{
			Group: "fixture.example", Names: ext.CustomResourceDefinitionNames{Kind: "Sample", Plural: "samples"}, Scope: ext.NamespaceScoped,
			Versions: []ext.CustomResourceDefinitionVersion{{Name: "v1", Served: true, Storage: true, Schema: &ext.CustomResourceValidation{OpenAPIV3Schema: &props}}},
		},
	}
	list := ext.CustomResourceDefinitionList{ListMeta: meta.ListMeta{ResourceVersion: "370", Continue: "cursor"}, Items: []ext.CustomResourceDefinition{crd}}
	var enc []encodeCase
	var dec []wireCase
	for _, obj := range []runtime.Object{&crd, &list} {
		kinds, _, err := scheme.ObjectKinds(obj)
		if err != nil || len(kinds) != 1 {
			t.Fatalf("CRD registration: %v %v", kinds, err)
		}
		gvk := kinds[0]
		obj.GetObjectKind().SetGroupVersionKind(gvk)
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		wire, err := runtime.Encode(codec, obj)
		if err != nil {
			t.Fatal(err)
		}
		enc = append(enc, encodeCase{gvk, "schema", encodeInput{gvk.GroupVersion().String(), gvk.Kind, raw}, obj})
		dec = append(dec, wireCase{gvk, "schema", wireInput{gvk.GroupVersion().String(), gvk.Kind, wire}, raw})
	}
	t.Run("upstream", func(t *testing.T) {
		for i, c := range enc {
			c.check(t, codec, dec[i].input.Data)
			got, _, err := codec.Decode(dec[i].input.Data, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(got)
			if err != nil {
				t.Fatal(err)
			}
			dec[i].check(t, raw)
		}
	})
	t.Run("bloodclient", func(t *testing.T) {
		checkNativeEncoding(t, codec, enc)
		checkNativeDecoding(t, dec)
	})
}
