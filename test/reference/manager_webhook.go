package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// RunWithWebhooks serves HTTPS before discovery and throughout election.
// One cancellation boundary covers the listener, open peers, probes,
// workers and informers. The manager itself continues to gate writes.
func (m Manager) RunWithWebhooks(ctx context.Context, server WebhookServer, review WebhookHandler) error {
	return m.RunWithWebhookRequests(ctx, server, legacyWebhook(review))
}

// RunWithWebhookRequests is RunWithWebhooks with request-scoped HTTP metadata.
func (m Manager) RunWithWebhookRequests(ctx context.Context, server WebhookServer, review WebhookHTTPHandler) error {
	return m.withBaseContext(ctx, func(ctx context.Context) error {
		return m.runWebhookRequests(ctx, server, review)
	})
}

func (m Manager) runWebhookRequests(ctx context.Context, server WebhookServer, review WebhookHTTPHandler) error {
	if err := m.validateGracefulShutdown(); err != nil {
		return err
	}
	if !m.Options.Watch {
		return fmt.Errorf("co-hosted webhooks require --watch")
	}
	if len(server.Mux.routes) != 0 && len(server.MetricPaths) == 0 {
		server.MetricPaths = server.Mux.Paths()
	}
	metrics, err := newWebhookMetrics(server.MetricPaths, m.MetricsBindAddress != "" && m.MetricsBindAddress != "0")
	if err != nil {
		return err
	}
	reads := &certificateReads{}
	listener, config, err := server.listen(review, reads)
	if err != nil {
		return err
	}
	parent := ctx
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	ended := make(chan struct{})
	shutdown, drain := m.shutdownBudget(ctx, server.DrainTimeout, ended)
	if shutdown == nil && server.DrainTimeout > 0 {
		var join func()
		drain, join = drainWebhookRequests(ctx, server.DrainTimeout, ended)
		defer join()
	}
	var webhookErr error
	go func() {
		defer close(ended)
		if drain != nil {
			defer drain.force(nil)
		}
		webhookErr = server.serveBoundWebhook(ctx, listener, config, review, metrics, drain)
		if webhookErr != nil {
			cancel(webhookErr)
		}
	}()
	var release leaseRelease
	err = m.runManaged(ctx, &release, metrics, reads, drain, shutdown)
	cancel(err)
	<-ended
	err = shutdown.finish(err)
	if webhookErr != nil {
		return webhookErr
	}
	if drain != nil {
		// Global timeout also cancels the HTTP drain. Pass that exact
		// outcome through the post-join release guard without masking a
		// distinct controller or renewal failure.
		if cause := context.Cause(drain.active); cause != nil && cause != context.Canceled &&
			cause != errGracefulShutdownTimeout {
			return cause
		}
	}
	release.onCancel(parent, err)
	return err
}

func operatorWebhookFlags(args []string) (*WebhookServer, []string, error) {
	var cfg WebhookServer
	var tools, files, responses bool
	rest := make([]string, 0, len(args))
	for _, arg := range args {
		flag, value, _ := strings.Cut(arg, "=")
		var target *string
		switch flag {
		case "--webhook-drain-ms":
			ms, err := strconv.ParseUint(value, 10, 32)
			if err != nil || ms == 0 || ms > 60000 || cfg.DrainTimeout != 0 {
				return nil, nil, fmt.Errorf("expected a single --webhook-drain-ms between 1 and 60000")
			}
			cfg.DrainTimeout = time.Duration(ms) * time.Millisecond
			continue
		case "--webhook-tools", "--webhook-files", "--webhook-responses":
			enabled := &tools
			if flag == "--webhook-files" {
				enabled = &files
			} else if flag == "--webhook-responses" {
				enabled = &responses
			}
			if arg != flag || *enabled {
				return nil, nil, fmt.Errorf("expected a single %s flag", flag)
			}
			*enabled = true
			continue
		case "--tls-reload-ms":
			ms, err := strconv.ParseUint(value, 10, 32)
			if err != nil || ms == 0 || ms > 86400000 || cfg.ReloadInterval != 0 {
				return nil, nil, fmt.Errorf("expected a single --tls-reload-ms between 1 and 86400000")
			}
			cfg.ReloadInterval = time.Duration(ms) * time.Millisecond
			continue
		case "--webhook-bind-address":
			target = &cfg.Address
		case "--webhook-service-name":
			target = &cfg.ServiceName
		case "--webhook-client-ca-file":
			target = &cfg.ClientCAFile
		case "--webhook-ca-file":
			target = &cfg.CAFile
		case "--tls-cert-file":
			target = &cfg.CertFile
		case "--tls-key-file":
			target = &cfg.KeyFile
		default:
			rest = append(rest, arg)
			continue
		}
		if *target != "" || value == "" {
			return nil, nil, fmt.Errorf("empty or duplicate %s", flag)
		}
		*target = value
	}
	if len(rest) == len(args) {
		return nil, rest, nil
	}
	if cfg.Address == "" || cfg.CertFile == "" || cfg.KeyFile == "" {
		return nil, nil, fmt.Errorf("expected --webhook-bind-address, --tls-cert-file and --tls-key-file together")
	}
	if err := cfg.validateService(); err != nil {
		return nil, nil, err
	}
	if tools || files || responses {
		if err := enableGreetingRoutes(&cfg, tools, files, responses); err != nil {
			return nil, nil, err
		}
	}
	return &cfg, rest, nil
}

func serveWithOptionalWebhook(ctx context.Context, manager Manager, server *WebhookServer) error {
	if server == nil {
		if ctx.Value(admissionLogsKey{}) != nil {
			return fmt.Errorf("--log-admission requires a webhook")
		}
		return serveManager(ctx, manager)
	}
	if len(server.Mux.routes) == 0 {
		server.MetricPaths = greetingWebhookPaths()
	}
	return serveUntilSignal(ctx, func(ctx context.Context) error {
		return manager.RunWithWebhookRequests(ctx, *server, greetingHandler(*server))
	})
}
