package main

import (
	"context"
	"encoding/json"
	"net/http"
)

// Same record key and field names as client-go's LeaderElectionRecord.
// This is an explicit example lock. It never consults or migrates a Lease.
const electionAnnotation = "control-plane.alpha.kubernetes.io/leader"

type configMapElectionLock struct{ api *apiClient }

func configMapLockPath(namespace string) string {
	return "/api/v1/namespaces/" + namespace + "/configmaps"
}

func configMapRecord(data []byte, namespace, name string) (ElectionRecord, error) {
	var r ElectionRecord
	doc, err := childJSON(data)
	meta, _ := doc["metadata"].(map[string]any)
	rv, _ := meta["resourceVersion"].(string)
	annotations, _ := meta["annotations"].(map[string]any)
	raw, _ := annotations[electionAnnotation].(string)
	if err != nil || doc["apiVersion"] != "v1" || doc["kind"] != "ConfigMap" || meta["namespace"] != namespace || meta["name"] != name ||
		meta["deletionTimestamp"] != nil || rv == "" || raw == "" {
		return r, errInvalidElectionRecord
	}
	record, err := childJSON([]byte(raw))
	if err != nil {
		return r, errInvalidElectionRecord
	}
	for _, key := range []string{"holderIdentity", "leaseDurationSeconds", "leaderTransitions", "acquireTime", "renewTime"} {
		if record[key] == nil {
			return r, errInvalidElectionRecord
		}
	}
	// Never interpret coordinated or ambiguous records as a free lock.
	for key, value := range record {
		switch key {
		case "holderIdentity", "leaseDurationSeconds", "leaderTransitions", "acquireTime", "renewTime":
		case "preferredHolder", "strategy":
			if value != "" {
				return r, errInvalidElectionRecord
			}
		default:
			return r, errInvalidElectionRecord
		}
	}
	if json.Unmarshal([]byte(raw), &r) != nil {
		return r, errInvalidElectionRecord
	}
	r.ResourceVersion = rv
	return r, nil
}

func (l configMapElectionLock) Read(ctx context.Context, namespace, name string) (*ElectionRecord, error) {
	data, err := l.api.call(ctx, http.MethodGet, configMapLockPath(namespace)+"/"+name, "", nil, nil)
	if objectNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	record, err := configMapRecord(data, namespace, name)
	return &record, err
}

func (l configMapElectionLock) Write(ctx context.Context, namespace, name string, r ElectionRecord, labels map[string]string) (ElectionRecord, error) {
	payload, err := json.Marshal(r)
	if err != nil {
		return ElectionRecord{}, err
	}
	metadata := map[string]any{"annotations": map[string]string{electionAnnotation: string(payload)}}
	if len(labels) > 0 {
		metadata["labels"] = labels
	}
	doc := map[string]any{"metadata": metadata}
	path, method, media := configMapLockPath(namespace), http.MethodPost, "application/json"
	if r.ResourceVersion == "" {
		doc["apiVersion"], doc["kind"] = "v1", "ConfigMap"
		metadata["namespace"], metadata["name"] = namespace, name
	} else {
		path, method, media = path+"/"+name, http.MethodPatch, "application/merge-patch+json"
		metadata["resourceVersion"] = r.ResourceVersion
	}
	body, err := json.Marshal(doc)
	if err != nil {
		return ElectionRecord{}, err
	}
	data, err := l.api.call(ctx, method, path, media, body, nil)
	if err != nil {
		return ElectionRecord{}, err
	}
	return configMapRecord(data, namespace, name)
}
