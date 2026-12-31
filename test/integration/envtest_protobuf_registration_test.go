//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	access "k8s.io/api/authorization/v1"
	rbac "k8s.io/api/rbac/v1"
	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	registration "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

// Register extension types locally. A process-global scheme mutation
// would affect unrelated comparisons, especially the dynamic JSON client.
func registrationClient(t *testing.T, front *rest.Config) client.Client {
	t.Helper()
	local := runtime.NewScheme()
	checkAPI(t, ext.AddToScheme(local))
	checkAPI(t, registration.AddToScheme(local))
	discovery := rest.CopyConfig(front)
	discovery.ContentType, discovery.AcceptContentTypes = runtime.ContentTypeJSON, runtime.ContentTypeJSON
	h, err := rest.HTTPClientFor(discovery)
	checkAPI(t, err)
	mapper, err := apiutil.NewDynamicRESTMapper(discovery, h)
	checkAPI(t, err)
	data := rest.CopyConfig(front)
	data.ContentType, data.AcceptContentTypes = runtime.ContentTypeProtobuf, protobufAccept
	up, err := client.New(data, client.Options{Scheme: local, Mapper: mapper, HTTPClient: h})
	checkAPI(t, err)
	return up
}

func registrationRead(t *testing.T, ctx context.Context, c *testCluster, up client.Client, q protobufQuery) protobufReply {
	t.Helper()
	if up == nil || q.Kind == "Greeting" {
		return q.read(t, ctx, c, up)
	}
	gvk := schema.FromAPIVersionAndKind(q.Version, q.Kind)
	if q.Name == "" {
		gvk.Kind += "List"
	}
	target, err := up.Scheme().New(gvk)
	checkAPI(t, err)
	if q.Name != "" {
		checkAPI(t, up.Get(ctx, client.ObjectKey{Name: q.Name}, target.(client.Object)))
	} else {
		list := target.(client.ObjectList)
		var rows []runtime.Object
		for {
			next, err := up.Scheme().New(gvk)
			checkAPI(t, err)
			page := next.(client.ObjectList)
			checkAPI(t, up.List(ctx, page, client.Limit(q.Limit), client.Continue(list.GetContinue())))
			rv := page.GetResourceVersion()
			if rv == "" || list.GetResourceVersion() != "" && list.GetResourceVersion() != rv {
				t.Fatal("pagination changed the snapshot")
			}
			items, err := meta.ExtractList(page)
			checkAPI(t, err)
			if len(items) == 0 || int64(len(items)) > q.Limit {
				t.Fatalf("invalid page size %d", len(items))
			}
			rows = append(rows, items...)
			list.SetResourceVersion(rv)
			list.SetContinue(page.GetContinue())
			if page.GetContinue() == "" {
				break
			}
		}
		checkAPI(t, meta.SetList(list, rows))
	}
	target.GetObjectKind().SetGroupVersionKind(gvk)
	raw, err := json.Marshal(target)
	checkAPI(t, err)
	return protobufReply{Code: 200, Body: raw}
}

func createRegistrationDefinition(t *testing.T, cfg *rest.Config) {
	t.Helper()
	api, err := extclient.NewForConfig(cfg)
	checkAPI(t, err)
	root := &ext.JSONSchemaProps{
		Type: "object", Required: []string{"spec"},
		Properties: map[string]ext.JSONSchemaProps{
			"spec": {Type: "object", Properties: map[string]ext.JSONSchemaProps{
				"ratio":  {Type: "number", Minimum: new(-1.25), Maximum: new(5.5), MultipleOf: new(0.25), Default: &ext.JSON{Raw: []byte("1.25")}},
				"labels": {Type: "object", AdditionalProperties: &ext.JSONSchemaPropsOrBool{Allows: true, Schema: &ext.JSONSchemaProps{Type: "string"}}},
				"modes": {Type: "array", Items: &ext.JSONSchemaPropsOrArray{Schema: &ext.JSONSchemaProps{
					Type: "string", Enum: []ext.JSON{{Raw: []byte(`"hot"`)}, {Raw: []byte(`"cold"`)}},
				}}, Default: &ext.JSON{Raw: []byte(`["hot"]`)}},
			}},
		},
	}
	crd, err := api.ApiextensionsV1().CustomResourceDefinitions().Create(t.Context(), &ext.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "widgets.lab.example", Labels: map[string]string{"fixture": "schema"}},
		Spec: ext.CustomResourceDefinitionSpec{
			Group: "lab.example", Names: ext.CustomResourceDefinitionNames{Kind: "Widget", Plural: "widgets"}, Scope: ext.NamespaceScoped,
			Versions: []ext.CustomResourceDefinitionVersion{{Name: "v1", Served: true, Storage: true, Schema: &ext.CustomResourceValidation{OpenAPIV3Schema: root}}},
		},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	waitForCRD(t, cfg, crd)
}

func TestKubernetesProtobufRegistration(t *testing.T) {
	cfg, _ := startControlPlane(t)
	createRegistrationDefinition(t, cfg)
	admin, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			c := createScopedOperator(t, cfg, "proto-registration-"+host, []rbac.PolicyRule{{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"get", "list"}}})
			c.bindClusterRules(t, "registration", "greeting-worker",
				rbac.PolicyRule{APIGroups: []string{registration.GroupName}, Resources: []string{"apiservices"}, Verbs: []string{"get", "list"}},
				rbac.PolicyRule{APIGroups: []string{ext.GroupName}, Resources: []string{"customresourcedefinitions"}, Verbs: []string{"get", "list"}},
			)
			awaitMetricsAccess(t, c.cfg, &access.ResourceAttributes{Group: registration.GroupName, Resource: "apiservices", Verb: "list"}, "", true)
			for _, name := range []string{"alpha", "bravo"} {
				row := &unstructured.Unstructured{Object: protobufFields("Greeting", name)}
				row.SetAPIVersion("lab.example/v1")
				row.SetKind("Greeting")
				row.SetName(name)
				row.SetNamespace(c.ns)
				_, err := c.greetings.Create(t.Context(), row, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			front, observations := protobufEndpoint(t, c)
			var up client.Client
			if host == "upstream" {
				up = registrationClient(t, front)
			}
			for _, model := range []struct {
				version, kind, resource, ns, name string
				limit                             int64
			}{
				{"apiregistration.k8s.io/v1", "APIService", "apiservices", "", "v1.apps", 6},
				{"apiextensions.k8s.io/v1", "CustomResourceDefinition", "customresourcedefinitions", "", "widgets.lab.example", 1},
				{"lab.example/v1", "Greeting", "greetings", c.ns, "alpha", 1},
			} {
				t.Run(model.kind, func(t *testing.T) {
					defer observations()
					ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
					defer cancel()
					gvk := schema.FromAPIVersionAndKind(model.version, model.kind)
					var store dynamic.ResourceInterface = admin.Resource(gvk.GroupVersion().WithResource(model.resource))
					path := "/apis/" + model.version + "/"
					accept, media := protobufAccept, runtime.ContentTypeProtobuf
					if model.ns != "" {
						store = c.greetings
						path += "namespaces/" + model.ns + "/"
						accept, media = runtime.ContentTypeJSON, runtime.ContentTypeJSON
					}
					path += model.resource
					for _, name := range []string{model.name, ""} {
						q := protobufQuery{Version: model.version, Kind: model.kind, NS: model.ns, Name: name}
						target, limit := path, ""
						if name != "" {
							target += "/" + name
						} else {
							q.Limit = model.limit
							limit = strconv.FormatInt(model.limit, 10)
						}
						res := registrationRead(t, ctx, c, up, q)
						if res.Code != 200 {
							t.Fatalf("%s status %d", target, res.Code)
						}
						count := 0
						for _, wire := range observations() {
							if wire.path != target {
								switch wire.path {
								case "/api", "/apis", "/apis/" + gvk.Group, "/apis/" + model.version:
									if wire.code == 200 && wire.media == runtime.ContentTypeJSON && strings.HasPrefix(wire.accept, runtime.ContentTypeJSON) {
										continue
									}
								}
								t.Fatalf("unexpected discovery or extra API request: %+v", wire)
							}
							if wire.code != 200 || wire.accept != accept || wire.media != media || wire.limit != limit || wire.continued != (count > 0) || wire.watch {
								t.Fatalf("unexpected read or media: %+v", wire)
							}
							count++
						}
						if name != "" {
							row := &unstructured.Unstructured{}
							checkAPI(t, row.UnmarshalJSON(res.Body))
							expected, err := store.Get(ctx, name, metav1.GetOptions{})
							checkAPI(t, err)
							if count != 1 || row.GroupVersionKind() != gvk || !equality.Semantic.DeepEqual(row.Object, expected.Object) {
								t.Fatalf("%s GET did not match stored JSON (%d calls)", model.kind, count)
							}
							continue
						}
						list := &unstructured.UnstructuredList{}
						checkAPI(t, list.UnmarshalJSON(res.Body))
						if list.GetKind() != model.kind+"List" || list.GetAPIVersion() != model.version || list.GetResourceVersion() == "" || list.GetContinue() != "" {
							t.Fatalf("invalid %s list envelope", model.kind)
						}
						// Compare with a JSON read at exactly the returned revision so that
						// API aggregation status changes cannot skew the expected rows.
						expected, err := store.List(ctx, metav1.ListOptions{ResourceVersion: list.GetResourceVersion(), ResourceVersionMatch: metav1.ResourceVersionMatchExact})
						checkAPI(t, err)
						pages := (len(expected.Items) + int(model.limit) - 1) / int(model.limit)
						if pages < 2 || count != pages || len(list.Items) != len(expected.Items) {
							t.Fatalf("%s: %d pages and %d rows, want %d pages and %d rows", model.kind, count, len(list.Items), pages, len(expected.Items))
						}
						for i, row := range list.Items {
							if !equality.Semantic.DeepEqual(row.Object, expected.Items[i].Object) {
								t.Fatalf("row %d does not match stored %s %q", i, model.kind, expected.Items[i].GetName())
							}
						}
					}
				})
			}
		})
	}
}
