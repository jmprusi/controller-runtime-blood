package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/json"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const greetingFinalizer = "lab.example/greeting"

// The Greeting example uses the same manager, queue and Kubernetes client
// as the annotation sample. A registration may select unlabeled roots and
// receive deletionTimestamp updates so it can finish cleanup.
func runOperator(ctx context.Context, args []string) error {
	if len(args) < 2 || args[1] == "" {
		return fmt.Errorf("usage: reference operator ENDPOINT NAMESPACE [--watch] [--workers=N]")
	}
	manager := Manager{Endpoint: args[0]}
	server, remaining, err := operatorWebhookFlags(args[2:])
	if err != nil {
		return err
	}
	flags, err := managerFlags(&manager, remaining)
	if err != nil {
		return err
	}
	policy := greetingPolicy{}
	var ownerVersions []string
	options := flags[:0]
	for _, flag := range flags {
		if ref, ok := strings.CutPrefix(flag, "--owner-version="); ok {
			ownerVersions = append(ownerVersions, ref)
		} else if flag == "--conditions" && !policy.conditions {
			policy.conditions = true
		} else if flag == "--refresh-discovery" && !policy.refreshDiscovery {
			policy.refreshDiscovery = true
		} else if mode, ok := strings.CutPrefix(flag, "--confirm-child="); ok {
			if policy.confirmChild != "" || !validConfirmation(mode) {
				return fmt.Errorf("expected one --confirm-child=[metadata-|transform-|dynamic-]get|list")
			}
			policy.confirmChild = mode
		} else {
			options = append(options, flag)
		}
	}
	opts, err := controllerFlags(options, true, nil, func(string) error { return fmt.Errorf("unexpected --controller") })
	if err != nil {
		return err
	}
	if opts.VerifyAfter != 0 {
		return fmt.Errorf("unexpected --verify-after-ms")
	}
	if policy.confirmChild != "" && !opts.Watch {
		return fmt.Errorf("--confirm-child requires --watch")
	}
	opts.Cache = true
	manager.Options = opts
	if opts.Watch {
		manager.ShareInformers = true
	}
	greeting := Resource{Version: "lab.example/v1", Kind: "Greeting", Namespace: args[1]}
	if err := manager.Register("greetings", greeting, Controller{Name: "greeting", Operator: policy.reconcile}); err != nil {
		return err
	}
	for _, version := range ownerVersions {
		if err := manager.AllowOwnerVersion("greetings", greeting.Version, greeting.Kind, version); err != nil {
			return err
		}
	}
	if opts.Watch && !strings.HasPrefix(policy.confirmChild, "dynamic-") {
		// Deletion of a foreign ConfigMap also unblocks a Greeting. Route by
		// name here and verify ownership on the live child before each write.
		if err := manager.MapFields("greetings", "v1", "ConfigMap", "metadata.name", "metadata.name"); err != nil {
			return err
		}
		if strings.HasPrefix(policy.confirmChild, "metadata-") {
			if err := manager.WatchMetadata("greetings", "v1", "ConfigMap"); err != nil {
				return err
			}
		} else if strings.HasPrefix(policy.confirmChild, "transform-") {
			if err := manager.StripStatus("greetings", "v1", "ConfigMap"); err != nil {
				return err
			}
		}
	}
	return serveWithOptionalWebhook(ctx, manager, server)
}

type greetingPolicy struct {
	conditions, refreshDiscovery bool
	confirmChild                 string
}

type greetingStatus struct {
	ObservedGeneration int64  `json:"observedGeneration"`
	Ready              bool   `json:"ready"`
	Reason             string `json:"reason"`
}

func reportGreeting(ctx context.Context, client *OperatorClient, root *Object, conditions *Conditions, ready bool, reason string) (reconcile.Result, error) {
	want := greetingStatus{root.Generation, ready, reason}
	var have struct {
		Status struct {
			ObservedGeneration *int64 `json:"observedGeneration"`
			Ready              *bool  `json:"ready"`
			Reason             string `json:"reason"`
		} `json:"status"`
	}
	current := json.Unmarshal(root.Raw, &have) == nil && have.Status.ObservedGeneration != nil && *have.Status.ObservedGeneration == want.ObservedGeneration &&
		have.Status.Ready != nil && *have.Status.Ready == want.Ready && have.Status.Reason == want.Reason
	category, note := "Normal", "ConfigMap is ready"
	switch reason {
	case "InvalidSpec":
		category, note = "Warning", "Greeting requires spec.message"
	case "NameConflict":
		category, note = "Warning", "ConfigMap is owned by another resource"
	}
	var status any = want
	if conditions != nil {
		state := metav1.ConditionFalse
		if ready {
			state = metav1.ConditionTrue
		}
		changed, err := conditions.Set(metav1.Condition{
			Type: "Ready", Status: state, ObservedGeneration: root.Generation,
			Reason: reason, Message: note,
		})
		if err != nil {
			return reconcile.Result{}, err
		}
		if changed {
			merged := conditions.Status()
			merged["observedGeneration"], merged["ready"], merged["reason"] = root.Generation, ready, reason
			status, current = merged, false
		}
	}
	if current {
		return reconcile.Result{}, nil
	}
	err := client.PatchStatus(ctx, root, status)
	if apierrors.IsNotFound(err) {
		return reconcile.Result{}, nil
	}
	if err == nil {
		client.RecordEvent(root, category, reason, "Reconcile", note)
	}
	return reconcile.Result{}, err
}

func validConfirmation(mode string) bool {
	switch mode {
	case "get", "list", "metadata-get", "metadata-list", "transform-get", "transform-list", "dynamic-get", "dynamic-list":
		return true
	}
	return false
}

func confirmedMessage(obj *Object, message string) bool {
	var cached struct {
		Data struct {
			Message *string `json:"message"`
		} `json:"data"`
	}
	return obj != nil && json.Unmarshal(obj.Raw, &cached) == nil && cached.Data.Message != nil && *cached.Data.Message == message
}

func (policy greetingPolicy) reconcile(ctx context.Context, root *Object, client *OperatorClient, reader *CacheReader) (reconcile.Result, error) {
	LogReconcile(ctx, "greeting-reconcile", nil)
	var done reconcile.Result
	if policy.refreshDiscovery {
		client = client.WithDiscoveryRefresh()
	}
	if root.UID == "" || root.ResourceVersion == "" {
		return done, fmt.Errorf("Greeting requires UID and resourceVersion")
	}
	target := Resource{Version: "v1", Kind: "ConfigMap", Namespace: root.Namespace}
	if root.DeletionTimestamp != nil {
		return cleanupGreeting(ctx, client, root, target)
	}
	// Check the status resource before installing a finalizer or creating
	// dependents. Deletion never depends on status being available.
	status := operationFor(root, "patch")
	status.status = true
	if _, err := client.api.resolve(ctx, status); err != nil {
		return done, err
	}
	var conditions *Conditions
	if policy.conditions {
		var err error
		conditions, err = ConditionsFor(root)
		if err != nil {
			return done, err
		}
	}
	var input struct {
		Spec struct {
			Message *string `json:"message"`
		} `json:"spec"`
	}
	if json.Unmarshal(root.Raw, &input) != nil || input.Spec.Message == nil {
		return reportGreeting(ctx, client, root, conditions, false, "InvalidSpec")
	}
	changed, err := client.SetFinalizer(ctx, root, greetingFinalizer, true)
	if apierrors.IsNotFound(err) {
		return done, nil
	}
	if err != nil {
		return done, err
	}
	if changed {
		// Read the new revision, including any intervening changes, before
		// creating a dependent. A replacement UID must get its own event.
		return reconcile.Result{RequeueAfter: time.Millisecond}, nil
	}
	if strings.HasPrefix(policy.confirmChild, "dynamic-") {
		// A cold subscription schedules a fresh attempt after its full
		// snapshot commits. Never write the child before that point.
		ready, err := reader.WatchObject(target, root.Name, root)
		if err != nil || !ready {
			return done, err
		}
	}
	metadataOnly := strings.HasPrefix(policy.confirmChild, "metadata-")
	desired := map[string]any{"data": map[string]string{"message": *input.Spec.Message}}
	var outcome ChildOutcome
	var observed *Object
	if metadataOnly {
		outcome, observed, err = client.EnsureControlledObject(ctx, root, target, root.Name, desired)
	} else {
		outcome, err = client.EnsureControlled(ctx, root, target, root.Name, desired)
	}
	if err != nil {
		return done, err
	}
	switch outcome {
	case ChildConflict:
		return reportGreeting(ctx, client, root, conditions, false, "NameConflict")
	case ChildTerminating:
		return reconcile.Result{RequeueAfter: 100 * time.Millisecond}, nil
	case ChildGone:
		return reconcile.Result{RequeueAfter: time.Millisecond}, nil
	}
	if policy.confirmChild != "" {
		var child *Object
		if strings.HasSuffix(policy.confirmChild, "get") {
			child, err = reader.Get(target, root.Name)
		} else {
			var items []*Object
			items, err = reader.List(target, CacheQuery{})
			for _, item := range items {
				if item.Name == root.Name {
					child = item
					break
				}
			}
		}
		if err != nil {
			return done, err
		}
		confirmed := child != nil && child.DeletionTimestamp == nil && client.ControlledBy(child, root)
		if metadataOnly {
			// Metadata alone cannot prove message contents. Verify the
			// complete reply and require exactly that incarnation and RV.
			confirmed = confirmed && observed != nil && child.UID != "" && child.UID == observed.UID &&
				child.ResourceVersion != "" && child.ResourceVersion == observed.ResourceVersion &&
				confirmedMessage(observed, *input.Spec.Message)
		} else {
			confirmed = confirmed && confirmedMessage(child, *input.Spec.Message)
		}
		if !confirmed {
			return reconcile.Result{RequeueAfter: 100 * time.Millisecond}, nil
		}
	}
	return reportGreeting(ctx, client, root, conditions, true, "Reconciled")
}

func cleanupGreeting(ctx context.Context, client *OperatorClient, root *Object, target Resource) (reconcile.Result, error) {
	var done reconcile.Result
	if !slices.Contains(root.Finalizers, greetingFinalizer) {
		return done, nil
	}
	child, err := client.Get(ctx, target, root.Name)
	if err != nil {
		return done, err
	}
	if child != nil && client.ControlledBy(child, root) {
		if child.DeletionTimestamp == nil {
			if err := client.Delete(ctx, child); err != nil {
				return done, err
			}
		}
		// HTTP 202 can leave a terminating child behind. Wait for a live
		// read to confirm absence (or replacement) before releasing the root.
		return reconcile.Result{RequeueAfter: 100 * time.Millisecond}, nil
	}
	_, err = client.SetFinalizer(ctx, root, greetingFinalizer, false)
	if apierrors.IsNotFound(err) {
		err = nil
	}
	return done, err
}
