//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

const electionAnnotation = "control-plane.alpha.kubernetes.io/leader"

// client-go removed the built-in ConfigMap lock. Supply the actual manager
// with an application-defined resourcelock.Interface and have all replicas
// coordinate through the same annotation on the management cluster.
type liveAnnotationLock struct {
	maps                      coreclient.ConfigMapInterface
	namespace, name, identity string
	rv                        string
}

var _ resourcelock.Interface = (*liveAnnotationLock)(nil)

func (l *liveAnnotationLock) Identity() string   { return l.identity }
func (l *liveAnnotationLock) Describe() string   { return l.namespace + "/" + l.name }
func (l *liveAnnotationLock) RecordEvent(string) {}

func decodeLiveLock(cm *core.ConfigMap) (*resourcelock.LeaderElectionRecord, []byte, error) {
	data := []byte(cm.Annotations[electionAnnotation])
	var record resourcelock.LeaderElectionRecord
	if json.Unmarshal(data, &record) != nil || record.LeaseDurationSeconds <= 0 || record.LeaderTransitions < 0 ||
		record.AcquireTime.IsZero() || record.RenewTime.IsZero() || cm.ResourceVersion == "" || cm.DeletionTimestamp != nil ||
		record.Strategy != "" || record.PreferredHolder != "" {
		return nil, nil, fmt.Errorf("invalid lock record on %s/%s", cm.Namespace, cm.Name)
	}
	return &record, data, nil
}

func (l *liveAnnotationLock) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	cm, err := l.maps.Get(ctx, l.name, metav1.GetOptions{})
	if err != nil {
		return nil, nil, err
	}
	record, raw, err := decodeLiveLock(cm)
	if err == nil {
		l.rv = cm.ResourceVersion
	}
	return record, raw, err
}

func (l *liveAnnotationLock) Create(ctx context.Context, record resourcelock.LeaderElectionRecord) error {
	return l.commit(ctx, record, true)
}
func (l *liveAnnotationLock) Update(ctx context.Context, record resourcelock.LeaderElectionRecord) error {
	return l.commit(ctx, record, false)
}
func (l *liveAnnotationLock) commit(ctx context.Context, record resourcelock.LeaderElectionRecord, create bool) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	metadata := metav1.ObjectMeta{Name: l.name, Namespace: l.namespace, Annotations: map[string]string{electionAnnotation: string(raw)},
		Labels: map[string]string{"worker": l.identity, "lab.example/role": "operator"}}
	var obj *core.ConfigMap
	if create {
		obj, err = l.maps.Create(ctx, &core.ConfigMap{ObjectMeta: metadata}, metav1.CreateOptions{})
	} else {
		if l.rv == "" {
			return fmt.Errorf("no revision for lock update")
		}
		metadata.ResourceVersion = l.rv
		data, marshalErr := json.Marshal(map[string]any{"metadata": metadata})
		if marshalErr != nil {
			return marshalErr
		}
		obj, err = l.maps.Patch(ctx, l.name, types.MergePatchType, data, metav1.PatchOptions{})
	}
	if err != nil {
		return err
	}
	if _, _, err := decodeLiveLock(obj); err != nil {
		return err
	}
	l.rv = obj.ResourceVersion
	return nil
}

// Normalize only for the existing handoff assertions. The test clients
// never receive the administrator's transport or this adapter.
type annotationLockView struct{ maps coreclient.ConfigMapInterface }

func (v annotationLockView) Get(ctx context.Context, name string, opts metav1.GetOptions) (*coordination.Lease, error) {
	cm, err := v.maps.Get(ctx, name, opts)
	if err != nil {
		return nil, err
	}
	return leaseView(cm)
}
func (v annotationLockView) Patch(ctx context.Context, name string, typ types.PatchType, patch []byte, opts metav1.PatchOptions, sub ...string) (*coordination.Lease, error) {
	cm, err := v.maps.Patch(ctx, name, typ, patch, opts, sub...)
	if err != nil {
		return nil, err
	}
	return leaseView(cm)
}
func leaseView(cm *core.ConfigMap) (*coordination.Lease, error) {
	record, _, err := decodeLiveLock(cm)
	if err != nil {
		return nil, err
	}
	return &coordination.Lease{ObjectMeta: cm.ObjectMeta, Spec: resourcelock.LeaderElectionRecordToLeaseSpec(record)}, nil
}

type handoffRecords interface {
	Get(context.Context, string, metav1.GetOptions) (*coordination.Lease, error)
	Patch(context.Context, string, types.PatchType, []byte, metav1.PatchOptions, ...string) (*coordination.Lease, error)
}

func TestKubernetesCustomLock(t *testing.T) { testElectionHandoff(t, true, true) }
