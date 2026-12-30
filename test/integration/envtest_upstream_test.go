//go:build envtest

package integration

import "context"

func (c *testCluster) runUpstream(ctx context.Context) error {
	return c.runUpstreamScoped(ctx, c.ns)
}

func (c *testCluster) runUpstreamScoped(ctx context.Context, namespaces ...string) error {
	return RunUpstreamGreeting(ctx, c.cfg, namespaces...)
}
