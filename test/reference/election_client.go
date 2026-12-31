package main

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ElectionClientConfig selects an independent cluster and credentials solely
// for the Lease. Endpoint is "kubeconfig", a verified HTTPS URL, or a numeric
// loopback port for local fixtures. It inherits no manager credentials.
type ElectionClientConfig struct {
	Endpoint                       string
	Kubeconfig                     Kubeconfig
	CAFile, TokenFile              string
	ClientCertFile, ClientKeyFile  string
	HTTP2, ReloadClientCertificate bool
	ClientCertificateRefresh       time.Duration
}

var errElectionClient = errors.New("invalid leader election client configuration")

func (c ElectionClientConfig) open() (*apiClient, error) {
	opts := RunOptions{
		Kubeconfig: c.Kubeconfig, CAFile: c.CAFile, TokenFile: c.TokenFile,
		ClientCertFile: c.ClientCertFile, ClientKeyFile: c.ClientKeyFile,
		HTTP2: c.HTTP2, ReloadClientCertificate: c.ReloadClientCertificate, ClientCertificateRefresh: c.ClientCertificateRefresh,
	}
	config, err := opts.connection(c.Endpoint)
	if err != nil {
		return nil, errElectionClient
	}
	api, err := newConfiguredClient(config)
	if err != nil {
		return nil, errElectionClient
	}
	return api, nil
}

// Authenticate discovery separately, even if the primary cluster also
// advertises Leases. Never follow a different plural or a cluster-wide route.
func (e LeaderElection) discoverLease(ctx context.Context, api *apiClient) error {
	resource := Resource{Version: leaseVersion, Kind: "Lease", Namespace: e.Namespace}
	if e.ConfigMapLock {
		resource.Version, resource.Kind = "v1", "ConfigMap"
	}
	data, err := api.discover(ctx, resource.Version)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return e.clientError("discovery", err)
	}
	path, err := resource.collectionPath(data)
	if err != nil || path != e.path() {
		if e.ConfigMapLock {
			return errors.New("leader election: expected namespaced configmaps in discovery")
		}
		return errors.New("leader election: expected namespaced leases in discovery")
	}
	return nil
}

// The separate authority may return a Status containing private details.
// Do not report its payload or credential paths through manager diagnostics.
func (e LeaderElection) clientError(action string, err error) error {
	if e.Config == nil && !e.ConfigMapLock && e.Lock == nil {
		return err
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, errGracefulShutdownTimeout} {
		if errors.Is(err, cause) {
			return cause
		}
	}
	var status *APIError
	if errors.As(err, &status) {
		return fmt.Errorf("leader election %s failed (HTTP %d)", action, status.HTTPCode)
	}
	return fmt.Errorf("leader election %s failed", action)
}
