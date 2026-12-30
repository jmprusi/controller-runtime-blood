package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	rolloutEnabled    = "reload.lab.example/enabled"
	rolloutAnnotation = "reload.lab.example/configmaps"
)

// One callback handles the Pod template common to all three workload kinds.
// Each registration owns a root queue. ConfigMap feeds are shared by namespace.
func runRollout(ctx context.Context, args []string) error {
	if len(args) < 2 || args[1] == "" {
		return fmt.Errorf("usage: reference rollout ENDPOINT NAMESPACE --watch [--workload=KIND ...]")
	}
	manager := Manager{Endpoint: args[0]}
	flags, err := managerFlags(&manager, args[2:])
	if err != nil {
		return err
	}
	var kinds []string
	metadataOnly := false
	options := flags[:0]
	for _, flag := range flags {
		if flag == "--metadata-only" {
			if metadataOnly {
				return fmt.Errorf("duplicate --metadata-only")
			}
			metadataOnly = true
			continue
		}
		kind, ok := strings.CutPrefix(flag, "--workload=")
		if !ok {
			options = append(options, flag)
			continue
		}
		switch kind {
		case "Deployment", "StatefulSet", "DaemonSet":
			kinds = append(kinds, kind)
		default:
			return fmt.Errorf("expected Deployment, StatefulSet or DaemonSet")
		}
	}
	if len(kinds) == 0 {
		kinds = []string{"Deployment"}
	}
	opts, err := controllerFlags(options, true, nil, func(string) error { return fmt.Errorf("unexpected --controller") })
	if err != nil {
		return err
	}
	if !opts.Watch || opts.VerifyAfter != 0 {
		return fmt.Errorf("rollout requires --watch and does not support --verify-after-ms")
	}
	opts.Cache = true
	manager.ShareInformers = true
	manager.Options = opts
	for _, kind := range kinds {
		name := strings.ToLower(kind) + "s"
		resource := Resource{Version: "apps/v1", Kind: kind, Namespace: args[1]}
		policy := Controller{Name: name, Selector: rolloutEnabled + "=true", Eligible: rolloutEligible, Operator: reconcileRollout}
		if err := manager.Register(name, resource, policy); err != nil {
			return err
		}
		if metadataOnly {
			if err := manager.WatchDynamicMetadata(name, "v1", "ConfigMap"); err != nil {
				return err
			}
		}
	}
	return serveManager(ctx, manager)
}

func rolloutEligible(obj *Object) bool {
	return obj != nil && obj.UID != "" && obj.DeletionTimestamp == nil && obj.Labels[rolloutEnabled] == "true"
}

func rolloutField(value any, path ...string) any {
	for _, key := range path {
		fields, _ := value.(map[string]any)
		value = fields[key]
	}
	return value
}

func rolloutArray(value any, path ...string) []any {
	items, _ := rolloutField(value, path...).([]any)
	return items
}

// Follow only the ConfigMap references defined on a Pod template. Lookalike
// fields in annotations, Secret references and unrelated subtrees are ignored.
func rolloutTemplate(raw []byte) ([]string, string, bool, error) {
	var workload map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&workload); err != nil {
		return nil, "", false, fmt.Errorf("invalid workload JSON")
	}
	template := rolloutField(workload, "spec", "template")
	pod := rolloutField(template, "spec")
	names := make(map[string]bool)
	add := func(value any) {
		if name, ok := value.(string); ok && name != "" {
			names[name] = true
		}
	}
	for _, volume := range rolloutArray(pod, "volumes") {
		add(rolloutField(volume, "configMap", "name"))
		for _, source := range rolloutArray(volume, "projected", "sources") {
			add(rolloutField(source, "configMap", "name"))
		}
	}
	for _, key := range []string{"containers", "initContainers"} {
		for _, container := range rolloutArray(pod, key) {
			for _, ref := range rolloutArray(container, "envFrom") {
				add(rolloutField(ref, "configMapRef", "name"))
			}
			for _, variable := range rolloutArray(container, "env") {
				add(rolloutField(variable, "valueFrom", "configMapKeyRef", "name"))
			}
		}
	}
	current, present := rolloutField(template, "metadata", "annotations", rolloutAnnotation).(string)
	return slices.Sorted(maps.Keys(names)), current, present, nil
}

// Explicit null markers ensure creation and deletion of a referenced
// ConfigMap both change the template, including missing optional sources.
func rolloutValue(names []string, revisions map[string]ObjectRevision) (string, error) {
	type revision struct {
		UID             string `json:"uid"`
		ResourceVersion string `json:"resourceVersion"`
	}
	value := make(map[string]*revision, len(names))
	for _, name := range names {
		if observed, found := revisions[name]; found {
			value[name] = &revision{observed.UID, observed.ResourceVersion}
		} else {
			value[name] = nil
		}
	}
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return "", err
	}
	return strings.TrimSuffix(encoded.String(), "\n"), nil
}

func reconcileRollout(ctx context.Context, root *Object, api *OperatorClient, reader *CacheReader) (reconcile.Result, error) {
	var done reconcile.Result
	if !rolloutEligible(root) {
		return done, nil
	}
	if root.ResourceVersion == "" || reader == nil {
		return done, fmt.Errorf("rollout requires a workload revision and a cache reader")
	}
	names, current, present, err := rolloutTemplate(root.Raw)
	if err != nil {
		return done, err
	}
	target := Resource{Version: "v1", Kind: "ConfigMap", Namespace: root.Namespace}
	ready, err := reader.WatchSet(target, WatchSet{Names: names}, root)
	if err != nil || !ready {
		// Defer all writes until the initial list can distinguish absence
		// from an uninitialized cache, or discard a stale worker.
		return done, err
	}
	var annotation any
	if len(names) != 0 {
		revisions, err := reader.Revisions(target, names)
		if err != nil {
			return done, err
		}
		want, err := rolloutValue(names, revisions)
		if err != nil || present && current == want {
			return done, err
		}
		annotation = want
	} else if !present {
		return done, nil
	}
	err = api.PatchObserved(ctx, root, map[string]any{
		"spec": map[string]any{"template": map[string]any{
			"metadata": map[string]any{"annotations": map[string]any{rolloutAnnotation: annotation}},
		}},
	})
	if objectNotFound(err) {
		return done, nil
	}
	return done, err
}
