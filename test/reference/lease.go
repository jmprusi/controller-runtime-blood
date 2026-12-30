package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"
)

const leaseVersion = "coordination.k8s.io/v1"

type leaseMeta struct {
	Namespace string            `json:"namespace,omitempty"`
	Name      string            `json:"name,omitempty"`
	Version   string            `json:"resourceVersion,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
}

type leaseSpec struct {
	Holder      string `json:"holderIdentity"`
	Duration    int32  `json:"leaseDurationSeconds"`
	Transitions int32  `json:"leaseTransitions"`
	Acquired    string `json:"acquireTime,omitempty"`
	Renewed     string `json:"renewTime"`
	Strategy    string `json:"strategy,omitempty"`
	Preferred   string `json:"preferredHolder,omitempty"`
}

type lease struct {
	APIVersion string     `json:"apiVersion,omitempty"`
	Kind       string     `json:"kind,omitempty"`
	Metadata   leaseMeta  `json:"metadata"`
	Spec       *leaseSpec `json:"spec"`
}

func (e LeaderElection) parse(data []byte) (*lease, error) {
	var l lease
	if err := json.Unmarshal(data, &l); err != nil || l.APIVersion != leaseVersion || l.Kind != "Lease" ||
		l.Metadata.Namespace != e.Namespace || l.Metadata.Name != e.ID || l.Metadata.Version == "" || l.Spec == nil {
		return nil, fmt.Errorf("invalid Lease response or resourceVersion")
	}
	s := l.Spec
	if s.Strategy != "" || s.Preferred != "" || s.Duration < 0 || (s.Holder != "" && s.Duration == 0) || s.Transitions < 0 {
		return nil, fmt.Errorf("invalid or coordinated Lease spec")
	}
	for _, stamp := range []string{s.Acquired, s.Renewed} {
		if stamp != "" {
			if _, err := time.Parse(time.RFC3339Nano, stamp); err != nil || !strings.HasSuffix(stamp, "Z") {
				return nil, fmt.Errorf("invalid Lease timestamp")
			}
		}
	}
	return &l, nil
}

func (e LeaderElection) path() string {
	if e.ConfigMapLock {
		return configMapLockPath(e.Namespace)
	}
	return "/apis/" + leaseVersion + "/namespaces/" + e.Namespace + "/leases"
}

func (e LeaderElection) read(ctx context.Context, api *apiClient) (*lease, error) {
	if lock := e.customLock(api); lock != nil {
		return e.readLock(ctx, lock)
	}
	data, err := api.call(ctx, http.MethodGet, e.path()+"/"+e.ID, "", nil, nil)
	if err != nil {
		if objectNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return e.parse(data)
}

// Optimistic writes leave annotations, owner references and other unrelated
// fields untouched. A successful HTTP status must also prove ownership.
func (e LeaderElection) write(ctx context.Context, api *apiClient, old *lease, renewing bool) error {
	stamp := time.Now().UTC().Format("2006-01-02T15:04:05.000000Z")
	spec := leaseSpec{Holder: e.Identity, Duration: e.LeaseDuration, Acquired: stamp, Renewed: stamp}
	request := lease{Spec: &spec}
	path, method, media := e.path(), http.MethodPost, "application/json"
	if old == nil {
		request.APIVersion, request.Kind = leaseVersion, "Lease"
		request.Metadata = leaseMeta{Namespace: e.Namespace, Name: e.ID}
	} else {
		path, method, media = path+"/"+e.ID, http.MethodPatch, "application/merge-patch+json"
		request.Metadata.Version = old.Metadata.Version
		spec.Transitions = old.Spec.Transitions
		if renewing {
			spec.Acquired = old.Spec.Acquired
		} else {
			if spec.Transitions == math.MaxInt32 {
				return fmt.Errorf("Lease transitions overflow")
			}
			spec.Transitions++
		}
	}
	request.Metadata.Labels = e.Labels
	if lock := e.customLock(api); lock != nil {
		return e.writeLock(ctx, lock, request)
	}
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	data, err := api.call(ctx, method, path, media, body, nil)
	if err != nil {
		return err
	}
	updated, err := e.parse(data)
	if err != nil {
		return err
	}
	if updated.Metadata.Version == request.Metadata.Version || *updated.Spec != spec {
		return fmt.Errorf("Lease write did not confirm ownership")
	}
	return nil
}
