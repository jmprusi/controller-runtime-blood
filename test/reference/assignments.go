package main

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Distinct assignments can converge on one unit of work. The typed queue
// coalesces them by value without building or parsing a synthetic string key.
type assignmentKey struct {
	namespace, target string
	shard             uint64
}

type assignmentShardLogs struct{}

func assignmentLogPlan(key assignmentKey) ReconcileLogPlan {
	return ReconcileLogPlan{Fields: map[string]string{"shard": strconv.FormatUint(key.shard, 10)}}
}

func runAssignments(ctx context.Context, args []string) error {
	if len(args) < 2 || len(validation.IsDNS1123Label(args[1])) != 0 {
		return errors.New("usage: assignments ENDPOINT NAMESPACE --watch [options]")
	}
	m := Manager{Endpoint: args[0]}
	flags, err := managerFlags(&m, args[2:])
	if err != nil {
		return err
	}
	// Only the typed stage changes queue. Explicit dispatch or retry knobs
	// would otherwise be misleading because this queue owns scheduling.
	ranked := false
	customPolicy := false
	remaining := flags[:0]
	for _, flag := range flags {
		if flag == "--concurrent-priority-queue=assignments/typed" && !ranked {
			ranked = true
			continue
		}
		if strings.HasPrefix(flag, "--max-attempts=") || strings.HasPrefix(flag, "--retry-") || strings.HasPrefix(flag, "--reconcile-qps=") || strings.HasPrefix(flag, "--reconcile-burst=") {
			customPolicy = true
		}
		remaining = append(remaining, flag)
	}
	if ranked && customPolicy {
		return errors.New("concurrent typed priority queue controls retries and dispatch")
	}
	opts, err := controllerFlags(remaining, true, nil, func(string) error { return errors.New("unexpected --controller") })
	if err != nil {
		return err
	}
	if !opts.Watch || opts.VerifyAfter != 0 {
		return errors.New("assignments requires --watch without --verify-after-ms")
	}
	opts.Cache, m.ShareInformers = true, true
	m.Options = opts
	resource := Resource{Version: "lab.example/v1", Kind: "ShardAssignment", Namespace: args[1]}
	cfg := TypedController{Workers: opts.Workers, MaxPending: 32, Retry: opts, ReconciliationTimeout: opts.ReconciliationTimeout}
	var logs []func(assignmentKey) ReconcileLogPlan
	if ctx.Value(assignmentShardLogs{}) == true {
		logs = append(logs, assignmentLogPlan)
	}
	if ranked {
		factory := func(string) workqueue.TypedRateLimitingInterface[assignmentKey] {
			return priorityqueue.New[assignmentKey]("")
		}
		err = RegisterTypedConcurrent(&m, "assignments", resource, cfg, factory, projectAssignment, reconcileAssignment, logs...)
	} else {
		err = RegisterTyped(&m, "assignments", resource, cfg, projectAssignment, reconcileAssignment, logs...)
	}
	if err != nil {
		return err
	}
	return serveManager(ctx, m)
}

func projectAssignment(req Request, obj *Object) (TypedEvent[assignmentKey], bool, error) {
	var event TypedEvent[assignmentKey]
	if obj == nil || obj.DeletionTimestamp != nil {
		return event, false, nil
	}
	// Exact JSON numbers preserve large shard IDs. Reject fractional and
	// signed tokens, quoted numbers, and duplicate or ambiguous fields.
	fields, err := childJSON(obj.Raw)
	spec, _ := fields["spec"].(map[string]any)
	target, _ := spec["target"].(string)
	number, _ := spec["shard"].(json.Number)
	shard, parseErr := strconv.ParseUint(number.String(), 10, 63)
	if err != nil || obj.UID == "" || obj.ResourceVersion == "" || len(validation.IsDNS1123Subdomain(target)) != 0 || parseErr != nil {
		return event, false, reconcile.TerminalError(errors.New("invalid ShardAssignment identity, target or shard"))
	}
	event.Key = assignmentKey{namespace: req.Resource.Namespace, target: target, shard: shard}
	return event, true, nil
}

func reconcileAssignment(ctx context.Context, key assignmentKey, api *OperatorClient) (reconcile.Result, error) {
	LogReconcile(ctx, "assignment-reconcile", nil)
	var done reconcile.Result
	resource := Resource{Version: "v1", Kind: "ConfigMap", Namespace: key.namespace}
	target, err := api.Get(ctx, resource, key.target)
	if err == nil && target != nil && target.DeletionTimestamp == nil {
		name := "shard-" + strconv.FormatUint(key.shard, 10)
		fields, parseErr := childJSON(target.Raw)
		data, ok := fields["data"].(map[string]any)
		if parseErr != nil || fields["data"] != nil && !ok {
			return done, reconcile.TerminalError(errors.New("invalid ConfigMap data"))
		}
		for _, value := range data {
			if _, ok := value.(string); !ok {
				return done, reconcile.TerminalError(errors.New("invalid ConfigMap data"))
			}
		}
		if data[name] != "ready" {
			err = api.PatchObserved(ctx, target, map[string]any{"data": map[string]string{name: "ready"}})
		}
	}
	var status *APIError
	if errors.As(err, &status) && (status.HTTPCode == 403 || status.Code == 403) {
		return done, reconcile.TerminalError(err)
	}
	return done, err
}
