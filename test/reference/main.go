// Command reference runs the ConfigMap sample, reconciles discovered Kubernetes resources,
// or performs a single client operation against an explicit endpoint.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const enabled = "mirror.blood.dev/enabled"
const requestTimeout = 10 * time.Second

type Mirror struct {
	client.WithWatch
	controllers []Controller
	binding     *Binding
	health      *lifecycle
	metrics     *controllerMetrics
	recorder    *eventRecorder
	reader      *CacheReader
	id          int
	options     RunOptions
}

var _ reconcile.Reconciler = Mirror{}

func (r Mirror) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return r.live(ctx, req.NamespacedName, "")
}

func (r Mirror) live(ctx context.Context, key client.ObjectKey, uid types.UID) (reconcile.Result, error) {
	readCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	cm, err := r.read(readCtx, key)
	cancel()
	if err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	// Patch derives its URL from the returned object. Never let a mismatched
	// response redirect a write outside the requested key.
	if client.ObjectKeyFromObject(cm) != key {
		return reconcile.Result{}, fmt.Errorf("GET returned unexpected key %s", client.ObjectKeyFromObject(cm))
	}
	if uid != "" && cm.UID != uid {
		return reconcile.Result{}, nil
	}
	return r.apply(ctx, cm)
}

func eligible(cm *Object) bool {
	return cm != nil && cm.Labels[enabled] == "true" && cm.DeletionTimestamp == nil
}

// The CLI selects from the sample policies. The shared store, queue and
// patch builder operate on registered controllers without knowing their names.
func sampleController(name string) (Controller, error) {
	switch name {
	case "message", "owner":
		return Controller{
			Name:       name,
			Annotation: "mirror.blood.dev/" + name,
			Desired: func(obj *Object) (string, bool, error) {
				if obj.Raw == nil {
					value, ok := obj.Data[name]
					return value, ok, nil
				}
				field := "spec"
				if obj.APIVersion == "v1" && obj.Kind == "ConfigMap" {
					field = "data"
				}
				var root, fields map[string]json.RawMessage
				if err := json.Unmarshal(obj.Raw, &root); err != nil {
					return "", false, err
				}
				if input := root[field]; input != nil {
					if err := json.Unmarshal(input, &fields); err != nil {
						return "", false, fmt.Errorf("invalid %s: %w", field, err)
					}
				}
				var value *string
				if input := fields[name]; input != nil {
					if err := json.Unmarshal(input, &value); err != nil {
						return "", false, fmt.Errorf("%s.%s must be a string or null", field, name)
					}
				}
				if value == nil {
					return "", false, nil
				}
				return *value, true, nil
			},
		}, nil
	default:
		return Controller{}, fmt.Errorf("unknown controller %q", name)
	}
}

func (r *Mirror) registerSample(name string) error {
	c, err := sampleController(name)
	if err != nil {
		return err
	}
	c.pureDesired = true
	return r.Register(c)
}

// Pass the server's delay to the queue. An inline client-go retry would
// occupy a worker and could repeat a PATCH without a fresh read.
type queueTransport struct{ http.RoundTripper }
type retryDelayKey struct{}

func (tr queueTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := tr.RoundTripper.RoundTrip(req)
	if resp != nil && (resp.StatusCode == 409 || resp.StatusCode == 429 || resp.StatusCode >= 500) {
		if delay, ok := req.Context().Value(retryDelayKey{}).(*time.Duration); ok {
			if seconds, err := strconv.ParseUint(resp.Header.Get("Retry-After"), 10, 32); err == nil {
				*delay = time.Duration(seconds) * time.Second
			}
		}
		resp.Header.Del("Retry-After")
	}
	return resp, err
}

func run(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "webhook" {
		return runWebhook(ctx, args[1:])
	}
	args, err := clusterArgs(args)
	if err != nil {
		return err
	}
	if len(args) > 0 && args[0] == "requests" {
		return runRequests(ctx, args[1:])
	}
	if len(args) > 0 && args[0] == "assignments" {
		return runAssignments(ctx, args[1:])
	}
	if len(args) > 0 && args[0] == "rollout" {
		return runRollout(ctx, args[1:])
	}
	if len(args) > 0 && args[0] == "operator" {
		return runOperator(ctx, args[1:])
	}
	if len(args) > 0 && args[0] == "client" {
		return runClient(ctx, args[1:], os.Stdin, os.Stdout)
	}
	if len(args) > 0 && args[0] == "manager" {
		return runManager(ctx, args[1:])
	}
	generic := len(args) > 0 && args[0] == "reconcile"
	usage := fmt.Errorf("usage: reference PORT NAMESPACE [options] or reference reconcile ENDPOINT API_VERSION KIND [options]")
	var resource Resource
	var endpoint string
	var flags []string
	if generic {
		if len(args) < 4 {
			return usage
		}
		endpoint, flags = args[1], args[4:]
		resource.Version, resource.Kind = args[2], args[3]
	} else {
		if len(args) < 2 || len(validation.IsDNS1123Label(args[1])) != 0 {
			return usage
		}
		resource = Resource{Version: "v1", Kind: "ConfigMap", Namespace: args[1]}
		endpoint, flags = args[0], args[2:]
	}
	var r Mirror
	var ns *string
	if generic {
		ns = &resource.Namespace
	}
	opts, err := controllerFlags(flags, generic, ns, r.registerSample)
	r.options = opts
	if err != nil {
		return err
	}
	if len(r.controllers) == 0 {
		if err := r.registerSample("message"); err != nil {
			return err
		}
	}
	if generic {
		config, err := opts.connection(endpoint)
		if err != nil {
			return err
		}
		binding, err := bindConfigured(ctx, config, resource)
		if err != nil {
			return err
		}
		defer binding.Close()
		binding.api.listPageSize = opts.ListPageSize
		r.binding = binding
		return r.run(ctx, resource.Namespace, opts.Watch, opts.Cache, opts.Workers)
	}
	port, err := strconv.ParseUint(endpoint, 10, 16)
	if err != nil || port == 0 {
		return fmt.Errorf("invalid port")
	}
	// Static mapping avoids discovery and keeps the fixture limited to core/v1.
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{v1.SchemeGroupVersion})
	mapper.Add(v1.SchemeGroupVersion.WithKind("ConfigMap"), meta.RESTScopeNamespace)
	// Bound LIST, GET and PATCH locally without adding a timeout query
	// parameter or cutting off an idle watch stream.
	cfg := &rest.Config{Host: fmt.Sprintf("http://127.0.0.1:%d", port)}
	cfg.ContentType = "application/json"
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper { return queueTransport{rt} }
	cfg.QPS = -1 // Queue workers bound concurrent calls to the loopback fixture.
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return err
	}
	// The fixture is the only permitted endpoint, including on redirects.
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c, err := client.NewWithWatch(cfg, client.Options{Mapper: mapper, HTTPClient: httpClient})
	if err != nil {
		return err
	}
	r.WithWatch = c
	return r.run(ctx, resource.Namespace, opts.Watch, opts.Cache, opts.Workers)
}

func (r Mirror) run(ctx context.Context, namespace string, watching, cached bool, workers int) error {
	if watching && r.schedules() {
		b := r.binding
		if b == nil {
			b = &Binding{resource: Resource{Namespace: namespace, Version: "v1", Kind: "ConfigMap"}, legacy: r.WithWatch}
		}
		return r.runInformers(ctx, []*Binding{b}, workers, nil, nil)
	}
	for {
		src := source{Mirror: r, namespace: namespace}
		if cached {
			src.store = make(map[client.ObjectKey]*Object)
		}
		q := workQueue{metrics: r.metrics, options: r.options}
		version, err := src.seed(ctx, &q)
		if err != nil {
			return err
		}
		if watching && version == "" {
			return fmt.Errorf("list missing resourceVersion")
		}
		if r.health != nil {
			r.health.setReady(r.id, true)
		}
		if err := runQueue[struct{}](ctx, &q, src.prepare, workers, nil, nil); err != nil {
			return err
		}
		if !watching {
			return nil
		}
		if err := src.watch(ctx, version, workers); err != nil {
			return err
		}
	}
}

func main() {
	if wantsManagerLogs(os.Args[1:]) {
		if !runLogged(os.Args[1:]) {
			os.Exit(1)
		}
		return
	}
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
