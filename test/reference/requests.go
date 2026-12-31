package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Request identifies a queue key, not an object incarnation. Resource has
// the key's concrete namespace even when watching all namespaces.
type Request struct {
	Controller   string
	Resource     Resource
	Name         string
	MetadataOnly bool // representation of the root feed, independent of live reads
	// ObservedUID is the shared cache's current incarnation at callback
	// entry, or empty for missing keys and one-shot requests. It is only
	// a hint. It does not change delivery or retry identity.
	ObservedUID types.UID
	// Priority belongs to this attempt and is not part of the key.
	Priority int32
}

type pollLabel struct{ key, value string }

type requestDependency struct {
	automatic  bool
	collection bool
	resource   Resource
	name       string
}

// RequestReconciler runs with no implicit read. A shared watch supplies a
// reader, whereas a one-shot execution passes nil. Normal errors back off
// independently per key. A TerminalError retires only this attempt series.
type RequestReconciler func(context.Context, Request, *OperatorClient, *CacheReader) (reconcile.Result, error)

// The sample makes each request observable with one authenticated read.
// Missing resources are expected after deletes. HTTP 400 demonstrates a
// policy decision to stop retrying until the next event for that key.
func runRequests(ctx context.Context, args []string) error {
	if len(args) < 4 || args[3] == "" {
		return fmt.Errorf("usage: requests ENDPOINT API_VERSION KIND NAMESPACE [--watch] [--selector=LABELS]")
	}
	resource := Resource{Version: args[1], Kind: args[2], Namespace: args[3]}
	if resource.Namespace == "-" {
		resource.Namespace = ""
	}
	var selector, fieldSelector string
	var flags []string
	var mappings []requestRoute
	var watchFilters, watchPeriods []string
	m := Manager{Endpoint: args[0]}
	var bounded, metadataOnly, watchList, readYourWrites, concurrent, priorityQueue, retryBounds bool
	var metrics string
	var until *pollLabel
	var requeuePriority *int
	var filters []EventPredicate
	var keys []client.ObjectKey
	var dependency *requestDependency
	var bypass *Resource
	var staticBypass bool
	var delay time.Duration
	scheduled := map[client.ObjectKey]bool{}
	seen := map[string]bool{}
	for _, arg := range args[4:] {
		flag, value, _ := strings.Cut(arg, "=")
		switch flag {
		case "--api-max-retries", "--api-watch-retries":
			if err := apiRetriesFlag(&m.APIMaxRetries, &m.APIWatchRetries, flag, value); err != nil {
				return err
			}
			continue
		case "--api-qps", "--api-burst":
			if err := apiRateFlag(&m.APIQPS, &m.APIBurst, flag, value); err != nil {
				return err
			}
			continue
		case "--graceful-shutdown-timeout-ms":
			if err := m.gracefulShutdownFlag(value); err != nil {
				return err
			}
			continue
		case "--cache-sync-timeout-ms":
			if err := m.cacheSyncFlag(value); err != nil {
				return err
			}
			continue
		case "--requeue-priority":
			rank, err := strconv.ParseInt(value, 10, 32)
			if err != nil || value[0] == '+' || requeuePriority != nil {
				return fmt.Errorf("expected a single signed 32-bit --requeue-priority")
			}
			requeuePriority = new(int(rank))
			continue
		case "--requeue-until-label":
			key, want, found := strings.Cut(value, "=")
			if until != nil || !found || len(validation.IsQualifiedName(key)) != 0 || len(validation.IsValidLabelValue(want)) != 0 {
				return fmt.Errorf("expected one literal --requeue-until-label=KEY=VALUE")
			}
			until = &pollLabel{key: key, value: want}
			continue
		case "--rest-metrics":
			if err := m.RESTMetrics.parse(value); err != nil {
				return err
			}
			continue
		case "--metrics-bind-address":
			if metrics != "" || value == "" {
				return fmt.Errorf("empty or duplicate --metrics-bind-address")
			}
			metrics = value
			continue
		case "--bypass-cache", "--bypass-static-cache":
			parts := strings.Split(value, ",")
			if bypass != nil || len(parts) != 2 {
				return fmt.Errorf("expected one cache bypass VERSION,KIND")
			}
			staticBypass = flag == "--bypass-static-cache"
			bypass = &Resource{Version: parts[0], Kind: parts[1]}
			continue
		case "--read-dependency", "--watch-dependency", "--list-dependency":
			parts := strings.Split(value, ",")
			collection := flag == "--list-dependency"
			if dependency != nil || resource.Namespace == "" || collection && len(parts) != 2 ||
				!collection && (len(parts) != 3 || !validObjectName(parts[2])) {
				return fmt.Errorf("expected one valid dependency for a namespaced root")
			}
			target := Resource{Version: parts[0], Kind: parts[1]}
			if err := target.validate(); err != nil {
				return err
			}
			if flag == "--watch-dependency" && target == resource.kindKey() {
				return fmt.Errorf("dependency must be a distinct resource")
			}
			dependency = &requestDependency{resource: target, collection: collection, automatic: flag != "--watch-dependency"}
			if !collection {
				dependency.name = parts[2]
			}
			continue
		case "--watch-list":
			if watchList || arg != flag {
				return fmt.Errorf("invalid or duplicate --watch-list")
			}
			watchList = true
			continue
		case "--read-your-writes":
			if readYourWrites || arg != flag {
				return fmt.Errorf("invalid or duplicate --read-your-writes")
			}
			readYourWrites = true
			continue
		case "--metadata-only":
			if metadataOnly || arg != "--metadata-only" {
				return fmt.Errorf("invalid or duplicate --metadata-only")
			}
			metadataOnly = true
			continue
		case "--watch-sync-period-ms":
			watchPeriods = append(watchPeriods, value)
			continue
		case "--watch-filter":
			watchFilters = append(watchFilters, value)
			continue
		case "--map-request", "--handle-request":
			var err error
			mappings, err = addRequestRoute(mappings, resource.Namespace, flag, value)
			if err != nil {
				return err
			}
			continue
		case "--enqueue-key":
			key, err := requestKey(resource, value)
			if err != nil {
				return err
			}
			if !scheduled[key] {
				keys = append(keys, key)
				scheduled[key] = true
			}
			continue
		case "--enqueue-after-ms":
			n, err := strconv.ParseUint(value, 10, 32)
			if delay != 0 || err != nil || n == 0 || n > 3600000 {
				return fmt.Errorf("invalid or duplicate --enqueue-after-ms")
			}
			delay = time.Duration(n) * time.Millisecond
			continue
		case "--event-filter":
			if seen[value] {
				return fmt.Errorf("duplicate event filter %q", value)
			}
			match, err := eventFilterNamed(value)
			if err != nil {
				return err
			}
			filters = append(filters, match)
			seen[value] = true
			continue
		case "--field-selector":
			if value == "" || fieldSelector != "" {
				return fmt.Errorf("empty or duplicate --field-selector")
			}
			fieldSelector = value
			continue
		case "--selector":
			if selector != "" || strings.TrimSpace(value) == "" {
				return fmt.Errorf("empty or duplicate --selector")
			}
			if _, err := labels.Parse(value); err != nil {
				return err
			}
			selector = value
			continue
		case "--concurrent-queue-metrics":
			if arg != flag || m.ConcurrentQueueMetrics {
				return fmt.Errorf("invalid or duplicate --concurrent-queue-metrics")
			}
			m.ConcurrentQueueMetrics = true
			continue
		case "--concurrent-queue", "--concurrent-priority-queue":
			if concurrent || value != "requests" {
				return fmt.Errorf("expected a single concurrent queue for requests")
			}
			concurrent = true
			priorityQueue = flag == "--concurrent-priority-queue"
			continue
		case "--priority-annotation":
		case "--retry-base-ms", "--retry-max-ms":
			retryBounds = true
		case "--max-attempts":
			bounded = true
		case "--watch", "--list-page-size", "--sync-period-ms", "--reconcile-timeout-ms", "--verify-after-ms", "--workers", "--retry-fast-attempts",
			"--retry-qps", "--retry-burst", "--ca-file", "--token-file", "--client-cert-file", "--client-key-file", "--kubeconfig", "--kubeconfig-list", "--kubeconfig-server-options", "--kubeconfig-proxy", "--kubeconfig-proxy-auth", "--kubeconfig-proxy-ca-file", "--kubeconfig-proxy-server-name", "--http2", "--reload-client-certificate", "--client-certificate-refresh-ms", "--context":
		default:
			return fmt.Errorf("unsupported requests flag %s", flag)
		}
		flags = append(flags, arg)
	}
	opts, err := controllerFlags(flags, true, nil, nil)
	if err != nil {
		return err
	}
	if opts.PriorityAnnotation != "" && !priorityQueue {
		return fmt.Errorf("requests priority annotation requires a concurrent priority queue")
	}
	if requeuePriority != nil && (!opts.Watch || concurrent && !priorityQueue) {
		return fmt.Errorf("--requeue-priority requires a watch and a priority-aware queue")
	}
	if opts.VerifyAfter != 0 && !opts.Watch {
		return fmt.Errorf("--verify-after-ms requires --watch")
	}
	if until != nil && (!opts.Watch || opts.VerifyAfter != 0) {
		return fmt.Errorf("--requeue-until-label requires --watch without --verify-after-ms")
	}
	if !bounded {
		opts.MaxAttempts = 0
	}
	// controllerFlags normalizes default retry bounds. Restore omitted
	// options for the manager's explicit scheduler conflict checks.
	if concurrent && !retryBounds {
		opts.RetryBase, opts.RetryMax = 0, 0
	}
	opts.Cache = true
	m.MetricsBindAddress, m.Options, m.ShareInformers, m.WatchList, m.ReadYourWrites = metrics, opts, opts.Watch, watchList, readYourWrites
	policy := Controller{Name: "requests", Selector: selector}
	if concurrent {
		policy.useConcurrentQueue(priorityQueue)
	}
	if delay != 0 && len(keys) == 0 {
		return fmt.Errorf("--enqueue-after-ms requires --enqueue-key")
	}
	if len(keys) > 0 {
		if !opts.Watch {
			return fmt.Errorf("--enqueue-key requires --watch")
		}
		policy.Source = scheduledRequests(keys, delay)
	}
	if len(filters) > 0 {
		policy.Filter = AnyEvent(filters...)
	}
	if dependency != nil && !opts.Watch {
		return fmt.Errorf("dependency requires --watch")
	}
	policy.Request = readKeyWithDependency(opts.VerifyAfter, dependency, until)
	if requeuePriority != nil {
		callback := policy.Request
		policy.Request = func(ctx context.Context, req Request, api *OperatorClient, reader *CacheReader) (reconcile.Result, error) {
			result, err := callback(ctx, req, api, reader)
			result.Priority = requeuePriority
			return result, err
		}
	}
	if err := m.Register("requests", resource, policy); err != nil {
		return err
	}
	for _, route := range mappings {
		target := route.resource
		if dependency != nil && !dependency.automatic && target.kindKey() == dependency.resource {
			return fmt.Errorf("dynamic dependency cannot repeat a static mapping")
		}
		if route.phases != nil {
			if err := m.HandleRequests("requests", target, route.keys); err != nil {
				return err
			}
		} else if err := m.MapRequestField("requests", target, route.field); err != nil {
			return err
		}
	}
	if err := m.selectWatchPeriods(watchPeriods); err != nil {
		return err
	}
	if err := m.selectWatchFilters(watchFilters); err != nil {
		return err
	}
	if bypass != nil {
		if dependency == nil || !dependency.automatic || dependency.resource != *bypass {
			return fmt.Errorf("cache bypass requires a matching --read-dependency or --list-dependency")
		}
		enable := m.BypassCache
		if staticBypass {
			enable = m.BypassStaticCache
		}
		if err := enable("requests", bypass.Version, bypass.Kind); err != nil {
			return err
		}
	}
	if metadataOnly {
		if err := m.WatchMetadata("requests", resource.Version, resource.Kind); err != nil {
			return err
		}
	}
	if fieldSelector != "" {
		if err := m.SelectWatch("requests", resource.Version, resource.Kind, WatchSelectors{Field: fieldSelector}); err != nil {
			return err
		}
	}
	return serveManager(ctx, m)
}

// Both sample hosts opt into a live read with the same representation as
// the root. Applications can decide whether a key requires any read at all.
func readKey(verify time.Duration) RequestReconciler {
	return readKeyWithDependency(verify, nil, nil)
}

func readKeyWithDependency(verify time.Duration, dependency *requestDependency, until *pollLabel) RequestReconciler {
	return func(ctx context.Context, req Request, api *OperatorClient, reader *CacheReader) (reconcile.Result, error) {
		get := api.Get
		if req.MetadataOnly {
			get = api.GetMetadata
		}
		obj, err := get(ctx, req.Resource, req.Name)
		if apierrors.IsBadRequest(err) {
			return reconcile.Result{}, reconcile.TerminalError(err)
		}
		if err != nil || obj == nil {
			return reconcile.Result{}, err
		}
		if dependency != nil && req.ObservedUID != "" && obj.UID == req.ObservedUID {
			target := dependency.resource
			target.Namespace = req.Resource.Namespace
			// Pending reads wake this key on sync. Only explicit bypasses
			// can issue a live dependency read.
			if dependency.collection {
				_, _, err = reader.ListThrough(ctx, api, target, "", CacheQuery{}, obj)
			} else if dependency.automatic {
				_, _, err = reader.ReadThrough(ctx, api, target, "", dependency.name, obj)
			} else {
				_, _, err = reader.ReadObject(target, "", dependency.name, obj)
			}
			if err != nil {
				return reconcile.Result{}, err
			}
		}
		if until != nil {
			value, found := obj.Labels[until.key]
			return reconcile.Result{Requeue: !found || value != until.value}, nil
		}
		return reconcile.Result{RequeueAfter: verify}, nil
	}
}
