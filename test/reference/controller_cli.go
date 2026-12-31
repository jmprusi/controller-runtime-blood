package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Single-resource and managed runs share the same option grammar. A manager
// takes the namespace from each registration, never from a global flag.
func controllerFlags(args []string, allowTLS bool, namespace *string, register func(string) error) (RunOptions, error) {
	var opts RunOptions
	for _, arg := range args {
		flag, value, hasValue := strings.Cut(arg, "=")
		switch {
		case arg == "--watch" && !opts.Watch:
			opts.Watch = true
		case arg == "--cache" && !opts.Cache:
			opts.Cache = true
		case arg == "--isolate-errors" && !opts.IsolateErrors:
			opts.IsolateErrors = true
		case flag == "--priority-annotation" && value != "" && opts.PriorityAnnotation == "":
			opts.PriorityAnnotation = value
		case flag == "--reconcile-qps" || flag == "--reconcile-burst" || flag == "--retry-qps" || flag == "--retry-burst":
			field := map[string]*int{
				"--reconcile-qps": &opts.ReconcileQPS, "--reconcile-burst": &opts.ReconcileBurst,
				"--retry-qps": &opts.RetryQPS, "--retry-burst": &opts.RetryBurst,
			}[flag]
			n, err := strconv.ParseUint(value, 10, 32)
			if *field != 0 || err != nil || n < 1 || n > 100000 {
				return opts, fmt.Errorf("invalid or duplicate rate %s", flag)
			}
			*field = int(n)
		case flag == "--retry-fast-attempts" && opts.RetryFastAttempts == 0:
			n, err := strconv.ParseUint(value, 10, 32)
			if err != nil || n == 0 || n > 100000 {
				return opts, fmt.Errorf("expected 1 to 100000 fast retries")
			}
			opts.RetryFastAttempts = int(n)
		case flag == "--max-attempts" && opts.MaxAttempts == 0:
			n, err := strconv.ParseUint(value, 10, 8)
			if err != nil || n == 0 || n > 32 {
				return opts, fmt.Errorf("expected 1 to 32 attempts")
			}
			opts.MaxAttempts = int(n)
		case flag == "--reconcile-timeout-ms" || flag == "--verify-after-ms" || flag == "--retry-base-ms" || flag == "--retry-max-ms":
			field := map[string]*time.Duration{
				"--verify-after-ms": &opts.VerifyAfter, "--reconcile-timeout-ms": &opts.ReconciliationTimeout,
				"--retry-base-ms": &opts.RetryBase, "--retry-max-ms": &opts.RetryMax,
			}[flag]
			n, err := strconv.ParseUint(value, 10, 32)
			if *field != 0 || err != nil || n < 1 || n > 3600000 {
				return opts, fmt.Errorf("invalid or duplicate interval %s", flag)
			}
			*field = time.Duration(n) * time.Millisecond
		case flag == "--sync-period-ms" && allowTLS && opts.SyncPeriod == 0:
			n, err := strconv.ParseUint(value, 10, 32)
			if err != nil || n == 0 || n > 86400000 {
				return opts, fmt.Errorf("expected a sync period from 1 to 86400000 milliseconds")
			}
			opts.SyncPeriod = time.Duration(n) * time.Millisecond
		case flag == "--list-page-size" && allowTLS && opts.ListPageSize == 0:
			n, err := strconv.ParseUint(value, 10, 31)
			if err != nil || n == 0 {
				return opts, fmt.Errorf("expected a list page size from 1 to 2147483647")
			}
			opts.ListPageSize = int(n)
		case flag == "--workers" && opts.Workers == 0:
			n, err := strconv.ParseUint(value, 10, 8)
			if err != nil || n < 1 || n > 32 {
				return opts, fmt.Errorf("expected 1 to 32 workers")
			}
			opts.Workers = int(n)
		case flag == "--controller" && hasValue:
			if err := register(value); err != nil {
				return opts, err
			}
		case flag == "--namespace" && namespace != nil && *namespace == "" && value != "":
			*namespace = value
		case flag == "--client-cert-file" && allowTLS && opts.ClientCertFile == "" && value != "":
			opts.ClientCertFile = value
		case flag == "--client-key-file" && allowTLS && opts.ClientKeyFile == "" && value != "":
			opts.ClientKeyFile = value
		case flag == "--ca-file" && allowTLS && opts.CAFile == "" && value != "":
			opts.CAFile = value
		case flag == "--token-file" && allowTLS && opts.TokenFile == "" && value != "":
			opts.TokenFile = value
		case flag == "--kubeconfig" && allowTLS && opts.Kubeconfig.Path == "" && value != "":
			opts.Kubeconfig.Path = value
		case flag == "--kubeconfig-list" && allowTLS && len(opts.Kubeconfig.Paths) == 0 && value != "":
			opts.Kubeconfig.Paths = strings.SplitN(value, ":", 17)
		case flag == "--client-certificate-refresh-ms" && allowTLS && opts.ClientCertificateRefresh == 0:
			interval, err := parseCertificateRefresh(value)
			if err != nil {
				return opts, err
			}
			opts.ClientCertificateRefresh = interval
		case arg == "--reload-client-certificate" && allowTLS && !opts.ReloadClientCertificate:
			opts.ReloadClientCertificate = true
		case arg == "--http2" && allowTLS && !opts.HTTP2:
			opts.HTTP2 = true
		case flag == "--kubeconfig-proxy-ca-file" && allowTLS && opts.Kubeconfig.ProxyCAFile == "" && value != "":
			opts.Kubeconfig.ProxyCAFile = value
		case flag == "--kubeconfig-proxy-server-name" && allowTLS && opts.Kubeconfig.ProxyServerName == "" && value != "":
			opts.Kubeconfig.ProxyServerName = value
		case arg == "--kubeconfig-proxy-auth" && allowTLS && !opts.Kubeconfig.ProxyAuth:
			opts.Kubeconfig.ProxyAuth = true
		case arg == "--kubeconfig-proxy" && allowTLS && !opts.Kubeconfig.Proxy:
			opts.Kubeconfig.Proxy = true
		case arg == "--kubeconfig-impersonation" && allowTLS && !opts.Kubeconfig.Impersonation:
			opts.Kubeconfig.Impersonation = true
		case arg == "--kubeconfig-server-options" && allowTLS && !opts.Kubeconfig.ServerOptions:
			opts.Kubeconfig.ServerOptions = true
		case flag == "--context" && allowTLS && opts.Kubeconfig.Context == "" && value != "":
			opts.Kubeconfig.Context = value
		default:
			return opts, fmt.Errorf("invalid or duplicate flag %q", flag)
		}
	}
	// The standalone reconcile command uses the explicit cache flag. Manager
	// hosts can enable the cache themselves before calling Manager.Run.
	if namespace != nil && opts.SyncPeriod > 0 && !opts.Cache {
		return opts, fmt.Errorf("--sync-period-ms requires --cache")
	}
	return opts.normalized()
}

func managerFlags(m *Manager, args []string) ([]string, error) {
	flags := make([]string, 0, len(args))
	e := LeaderElection{LeaseDuration: 15, RenewDeadline: 10, RetryPeriod: 2}
	var leaseConfig Kubeconfig
	seen := map[string]bool{}
	for _, arg := range args {
		key, value, assigned := strings.Cut(arg, "=")
		if seen[key] {
			return nil, fmt.Errorf("duplicate flag %q", key)
		}
		switch key {
		case "--api-max-retries", "--api-watch-retries":
			if err := apiRetriesFlag(&m.APIMaxRetries, &m.APIWatchRetries, key, value); err != nil {
				return nil, err
			}
			continue
		case "--api-qps", "--api-burst":
			if err := apiRateFlag(&m.APIQPS, &m.APIBurst, key, value); err != nil {
				return nil, err
			}
			continue
		case "--graceful-shutdown-timeout-ms":
			if err := m.gracefulShutdownFlag(value); err != nil {
				return nil, err
			}
			continue
		case "--cache-sync-timeout-ms":
			if err := m.cacheSyncFlag(value); err != nil {
				return nil, err
			}
			continue
		case "--metrics-info-path":
			if err := m.AddMetricsHandler(value, metricsInfo); err != nil {
				return nil, err
			}
			continue
		case "--health-check", "--ready-check":
			if err := m.checkFlag(key == "--ready-check", value); err != nil {
				return nil, err
			}
			continue
		case "--share-informers":
			if assigned {
				return nil, fmt.Errorf("unexpected value for --share-informers")
			}
			m.ShareInformers = true
		case "--watch-list":
			if assigned {
				return nil, fmt.Errorf("unexpected value for --watch-list")
			}
			m.WatchList = true
		case "--read-your-writes":
			if assigned {
				return nil, fmt.Errorf("unexpected value for --read-your-writes")
			}
			m.ReadYourWrites = true
		case "--rest-metrics":
			if err := m.RESTMetrics.parse(value); err != nil {
				return nil, err
			}
		case "--concurrent-queue-metrics":
			if err := m.concurrentMetricsFlag(arg); err != nil {
				return nil, err
			}
		case "--metrics-bind-address":
			if value == "" {
				return nil, fmt.Errorf("empty metrics address")
			}
			m.MetricsBindAddress = value
		case "--metrics-auth-filter":
			if assigned {
				return nil, fmt.Errorf("unexpected value for --metrics-auth-filter")
			}
			m.MetricsAuthFilter = true
		case "--metrics-tls-cert-file", "--metrics-tls-key-file", "--metrics-client-ca-file":
			if value == "" {
				return nil, fmt.Errorf("empty path for %s", key)
			}
			switch key {
			case "--metrics-tls-cert-file":
				m.MetricsTLS.CertFile = value
			case "--metrics-tls-key-file":
				m.MetricsTLS.KeyFile = value
			default:
				m.MetricsTLS.ClientCAFile = value
			}
		case "--metrics-tls-reload-ms":
			n, err := strconv.ParseUint(value, 10, 32)
			if err != nil || n == 0 || n > 86400000 {
				return nil, fmt.Errorf("expected --metrics-tls-reload-ms between 1 and 86400000")
			}
			m.MetricsTLS.ReloadInterval = time.Duration(n) * time.Millisecond
		case "--record-events":
			if assigned {
				return nil, fmt.Errorf("unexpected value for --record-events")
			}
			m.RecordEvents = true
		case "--event-series-ms", "--event-batch-ms":
			n, err := strconv.ParseUint(value, 10, 64)
			if err != nil || n == 0 {
				return nil, fmt.Errorf("expected a positive integer for %s", key)
			}
			if key == "--event-series-ms" {
				m.EventSeriesMS = n
			} else {
				m.EventBatchMS = n
			}
		case "--probe-compat":
			if assigned {
				return nil, fmt.Errorf("unexpected value for --probe-compat")
			}
			m.ProbeCompat = true
		case "--liveness-endpoint-name", "--readiness-endpoint-name":
			if value == "" {
				return nil, fmt.Errorf("empty probe endpoint name for %s", key)
			}
			if key == "--liveness-endpoint-name" {
				m.LivenessEndpointName = value
			} else {
				m.ReadinessEndpointName = value
			}
		case "--health-probe-bind-address":
			if value == "" {
				return nil, fmt.Errorf("empty probe address")
			}
			m.HealthProbeBindAddress = value
		case "--leader-elect":
			if assigned {
				return nil, fmt.Errorf("unexpected value for --leader-elect")
			}
			m.Election = &e
		case "--leader-election-warmup":
			if assigned {
				return nil, fmt.Errorf("unexpected value for %s", key)
			}
			e.Warmup = true
		case "--leader-election-release-on-cancel":
			if assigned {
				return nil, fmt.Errorf("unexpected value for %s", key)
			}
			e.ReleaseOnCancel = true
		case "--leader-election-release-on-timeout":
			if assigned {
				return nil, fmt.Errorf("unexpected value for %s", key)
			}
			e.ReleaseOnTimeout = true
		case "--leader-election-kubeconfig", "--leader-election-context":
			if value == "" {
				return nil, fmt.Errorf("empty value for %s", key)
			}
			if key == "--leader-election-context" {
				leaseConfig.Context = value
			} else {
				leaseConfig.Path = value
			}
		case "--leader-election-label":
			label, v, ok := strings.Cut(value, "=")
			if _, duplicate := e.Labels[label]; duplicate || !ok {
				return nil, fmt.Errorf("expected a unique leader election label KEY=VALUE")
			}
			if e.Labels == nil {
				e.Labels = make(map[string]string)
			}
			e.Labels[label] = v
			continue
		case "--leader-election-id":
			e.ID = value
		case "--leader-election-lock":
			if value != "lease" && value != "configmap" {
				return nil, fmt.Errorf("expected --leader-election-lock=lease or configmap")
			}
			e.ConfigMapLock = value == "configmap"
		case "--leader-election-identity":
			e.Identity = value
		case "--leader-election-namespace":
			e.Namespace = value
		case "--lease-duration", "--renew-deadline", "--retry-period":
			n, err := strconv.ParseUint(value, 10, 31)
			if err != nil || n == 0 {
				return nil, fmt.Errorf("expected positive integer seconds for %s", key)
			}
			switch key {
			case "--lease-duration":
				e.LeaseDuration = int32(n)
			case "--renew-deadline":
				e.RenewDeadline = int32(n)
			case "--retry-period":
				e.RetryPeriod = int32(n)
			}
		default:
			flags = append(flags, arg)
			continue
		}
		seen[key] = true
	}
	delete(seen, "--health-probe-bind-address")
	delete(seen, "--probe-compat")
	delete(seen, "--liveness-endpoint-name")
	delete(seen, "--readiness-endpoint-name")
	delete(seen, "--metrics-bind-address")
	delete(seen, "--rest-metrics")
	delete(seen, "--concurrent-queue-metrics")
	delete(seen, "--metrics-auth-filter")
	delete(seen, "--metrics-tls-cert-file")
	delete(seen, "--metrics-tls-key-file")
	delete(seen, "--metrics-client-ca-file")
	delete(seen, "--metrics-tls-reload-ms")
	delete(seen, "--record-events")
	delete(seen, "--event-series-ms")
	delete(seen, "--event-batch-ms")
	if err := m.validateEventSeries(); err != nil {
		return nil, err
	}
	delete(seen, "--share-informers")
	delete(seen, "--watch-list")
	delete(seen, "--read-your-writes")
	if (len(seen) > 0 || len(e.Labels) > 0) && m.Election == nil {
		return nil, fmt.Errorf("leader election options require --leader-elect")
	}
	if leaseConfig.Path != "" {
		e.Config = &ElectionClientConfig{Endpoint: "kubeconfig", Kubeconfig: leaseConfig}
	} else if leaseConfig.Context != "" {
		return nil, fmt.Errorf("--leader-election-context requires --leader-election-kubeconfig")
	}
	return flags, nil
}

func runManager(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: reference manager ENDPOINT --controller=NAME,API_VERSION,KIND,NAMESPACE,POLICY ...")
	}
	m := Manager{Endpoint: args[0]}
	server, remainingArgs, err := operatorWebhookFlags(args[1:])
	if err != nil {
		return err
	}
	flags, err := managerFlags(&m, remainingArgs)
	if err != nil {
		return err
	}
	var ownership, mappings, ownerVersions, everyOwners [][]string
	var readers, metadata, watchSelectors, transforms, eventFilters, watchFilters, watchPeriods []string
	selectors := cacheSelectors{}
	remaining := flags[:0]
	var monitors []monitorSpec
	var stopAfter time.Duration
	var concurrent string
	var priorityQueue bool
	var controllerElections, queueDrivers, bookmarkFlags []string
	for _, flag := range flags {
		if key, value, _ := strings.Cut(flag, "="); key == "--concurrent-queue" || key == "--concurrent-priority-queue" {
			if concurrent != "" || value == "" {
				return fmt.Errorf("expected a single concurrent queue name")
			}
			concurrent = value
			priorityQueue = key == "--concurrent-priority-queue"
			continue
		}
		if value, ok := strings.CutPrefix(flag, "--queue-driver="); ok {
			queueDrivers = append(queueDrivers, value)
			continue
		}
		if value, ok := strings.CutPrefix(flag, "--stop-after-ms="); ok {
			ms, err := strconv.ParseUint(value, 10, 32)
			if err != nil || ms == 0 || ms > 86_400_000 || stopAfter != 0 {
				return fmt.Errorf("expected a single --stop-after-ms between 1 and 86400000")
			}
			stopAfter = time.Duration(ms) * time.Millisecond
			continue
		}
		if spec, ok := strings.CutPrefix(flag, "--controller-election="); ok {
			controllerElections = append(controllerElections, spec)
			continue
		}
		if strings.HasPrefix(flag, "--monitor-on-stop=") || strings.HasPrefix(flag, "--monitor-object=") || strings.HasPrefix(flag, "--monitor-after=") {
			task, err := parseMonitor(flag)
			if err != nil {
				return err
			}
			monitors = append(monitors, task)
			continue
		}
		if strings.HasPrefix(flag, "--index-controller-uid=") ||
			strings.HasPrefix(flag, "--cache-count=") || strings.HasPrefix(flag, "--cache-value=") ||
			strings.HasPrefix(flag, "--watch-value=") || strings.HasPrefix(flag, "--watch-count=") ||
			strings.HasPrefix(flag, "--watch-cluster-value=") || strings.HasPrefix(flag, "--watch-cluster-count=") ||
			strings.HasPrefix(flag, "--watch-collection-count=") || strings.HasPrefix(flag, "--watch-cluster-collection-count=") {
			readers = append(readers, flag)
		} else if strings.HasPrefix(flag, "--watch-field-selector=") || strings.HasPrefix(flag, "--watch-label-selector=") ||
			strings.HasPrefix(flag, "--namespace-label-selector=") || strings.HasPrefix(flag, "--namespace-field-selector=") {
			watchSelectors = append(watchSelectors, flag)
		} else if strings.HasPrefix(flag, "--default-watch-bookmarks=") || strings.HasPrefix(flag, "--watch-bookmarks=") ||
			strings.HasPrefix(flag, "--namespace-watch-bookmarks=") {
			bookmarkFlags = append(bookmarkFlags, flag)
		} else if value, ok := strings.CutPrefix(flag, "--default-label-selector="); ok {
			if value == "" || m.DefaultSelectors.Label != "" {
				return fmt.Errorf("expected a single nonempty --default-label-selector")
			}
			m.DefaultSelectors.Label = value
		} else if value, ok := strings.CutPrefix(flag, "--default-field-selector="); ok {
			if value == "" || m.DefaultSelectors.Field != "" {
				return fmt.Errorf("expected a single nonempty --default-field-selector")
			}
			m.DefaultSelectors.Field = value
		} else if flag == "--default-strip-managed-fields" {
			if m.DefaultStripManagedFields {
				return fmt.Errorf("duplicate --default-strip-managed-fields")
			}
			m.DefaultStripManagedFields = true
		} else if strings.HasPrefix(flag, "--strip-managed-fields=") || strings.HasPrefix(flag, "--strip-status=") ||
			strings.HasPrefix(flag, "--retain-managed-fields=") || strings.HasPrefix(flag, "--namespace-transform=") {
			transforms = append(transforms, flag)
		} else if spec, ok := strings.CutPrefix(flag, "--cache-sync-period-ms="); ok {
			if err := m.cachePeriodFlag(spec); err != nil {
				return err
			}
		} else if spec, ok := strings.CutPrefix(flag, "--watch-sync-period-ms="); ok {
			watchPeriods = append(watchPeriods, spec)
		} else if spec, ok := strings.CutPrefix(flag, "--watch-filter="); ok {
			watchFilters = append(watchFilters, spec)
		} else if spec, ok := strings.CutPrefix(flag, "--event-filter="); ok {
			eventFilters = append(eventFilters, spec)
		} else if spec, ok := strings.CutPrefix(flag, "--metadata-only="); ok {
			metadata = append(metadata, spec)
		} else if spec, ok := strings.CutPrefix(flag, "--cache-selector="); ok {
			if err := selectors.add(spec); err != nil {
				return err
			}
		} else if spec, ok := strings.CutPrefix(flag, "--match-every-owner="); ok {
			parts := strings.Split(spec, ",")
			if len(parts) != 3 {
				return fmt.Errorf("expected --match-every-owner=CONTROLLER,CHILD_VERSION,CHILD_KIND")
			}
			everyOwners = append(everyOwners, parts)
		} else if spec, ok := strings.CutPrefix(flag, "--owner-version="); ok {
			parts := strings.Split(spec, ",")
			if len(parts) != 4 {
				return fmt.Errorf("expected --owner-version=CONTROLLER,API_VERSION,KIND,REFERENCE_VERSION")
			}
			ownerVersions = append(ownerVersions, parts)
		} else if spec, ok := strings.CutPrefix(flag, "--owns-from="); ok {
			parts := strings.Split(spec, ",")
			if (len(parts) != 4 && len(parts) != 6) || parts[3] == "" {
				return fmt.Errorf("expected --owns-from=CONTROLLER,API_VERSION,KIND,SCOPE[,PARENT_VERSION,PARENT_KIND]")
			}
			if parts[3] == "-" {
				parts[3] = ""
			}
			ownership = append(ownership, parts)
		} else if spec, ok := strings.CutPrefix(flag, "--owns="); ok {
			parts := strings.Split(spec, ",")
			if len(parts) != 3 && len(parts) != 5 {
				return fmt.Errorf("expected --owns=CONTROLLER,API_VERSION,KIND[,PARENT_VERSION,PARENT_KIND]")
			}
			ownership = append(ownership, parts)
		} else if spec, ok := strings.CutPrefix(flag, "--map-from="); ok {
			parts := strings.Split(spec, ",")
			if len(parts) != 6 || parts[3] == "" {
				return fmt.Errorf("expected --map-from=CONTROLLER,API_VERSION,KIND,SCOPE,EVENT_FIELD,ROOT_FIELD")
			}
			if parts[3] == "-" {
				parts[3] = ""
			}
			mappings = append(mappings, parts)
		} else if spec, ok := strings.CutPrefix(flag, "--map="); ok {
			parts := strings.Split(spec, ",")
			if len(parts) != 5 {
				return fmt.Errorf("expected --map=CONTROLLER,API_VERSION,KIND,EVENT_FIELD,ROOT_FIELD")
			}
			mappings = append(mappings, parts)
		} else {
			remaining = append(remaining, flag)
		}
	}
	if err := m.addMonitors(monitors); err != nil {
		return err
	}
	var specs []string
	opts, err := controllerFlags(remaining, true, nil, func(spec string) error {
		specs = append(specs, spec)
		return nil
	})
	if err != nil {
		return err
	}
	// The global default is bounded for object controllers. Key-based
	// callbacks get the raw zero (unbounded) unless a limit was explicit.
	explicitLimit := false
	for _, flag := range remaining {
		if strings.HasPrefix(flag, "--max-attempts=") {
			explicitLimit = true
			break
		}
	}
	if !explicitLimit {
		opts.MaxAttempts = 0
	}
	m.Options = opts
	for _, spec := range specs {
		if err := m.registerSample(spec); err != nil {
			return err
		}
	}
	if err := m.configureControllerElection(controllerElections); err != nil {
		return err
	}
	if err := m.selectEventFilters(eventFilters); err != nil {
		return err
	}
	for _, link := range ownership {
		if len(link) == 4 || len(link) == 6 {
			child := Resource{Version: link[1], Kind: link[2], Namespace: link[3]}
			var parent *Resource
			if len(link) == 6 {
				parent = &Resource{Version: link[4], Kind: link[5]}
			}
			if err := m.OwnsFrom(link[0], child, parent); err != nil {
				return err
			}
		} else if len(link) == 5 {
			child := Resource{Version: link[1], Kind: link[2]}
			parent := Resource{Version: link[3], Kind: link[4]}
			if err := m.OwnsUnder(link[0], child, parent); err != nil {
				return err
			}
		} else if err := m.Owns(link[0], link[1], link[2]); err != nil {
			return err
		}
	}
	for _, edge := range everyOwners {
		if err := m.MatchEveryOwner(edge[0], edge[1], edge[2]); err != nil {
			return err
		}
	}
	for _, v := range ownerVersions {
		if err := m.AllowOwnerVersion(v[0], v[1], v[2], v[3]); err != nil {
			return err
		}
	}
	for _, mapping := range mappings {
		if len(mapping) == 6 {
			target := Resource{Version: mapping[1], Kind: mapping[2], Namespace: mapping[3]}
			if err := m.MapFieldsFrom(mapping[0], target, mapping[4], mapping[5]); err != nil {
				return err
			}
		} else if err := m.MapFields(mapping[0], mapping[1], mapping[2], mapping[3], mapping[4]); err != nil {
			return err
		}
	}
	for _, flag := range readers {
		if err := registerCachePolicy(&m, flag, selectors); err != nil {
			return err
		}
	}
	if len(selectors) != 0 {
		return fmt.Errorf("--cache-selector requires a registered cache or watch count policy")
	}
	if err := m.selectWatchPeriods(watchPeriods); err != nil {
		return err
	}
	if err := m.selectWatchFilters(watchFilters); err != nil {
		return err
	}
	if err := m.selectWatchFlags(watchSelectors, readers); err != nil {
		return err
	}
	if err := m.selectBookmarkFlags(bookmarkFlags, readers); err != nil {
		return err
	}
	if err := m.selectTransformFlags(transforms, readers); err != nil {
		return err
	}
	if err := m.selectMetadataFlags(metadata, readers); err != nil {
		return err
	}
	if concurrent != "" {
		for _, flag := range remaining {
			if strings.HasPrefix(flag, "--retry-base-ms=") || strings.HasPrefix(flag, "--retry-max-ms=") {
				return fmt.Errorf("concurrent queues own retry delays")
			}
		}
		// Restore omitted flags after controllerFlags normalized the defaults.
		m.Options.RetryBase, m.Options.RetryMax = 0, 0
		found := false
		for i := range m.controllers {
			if m.controllers[i].name == concurrent {
				m.controllers[i].policy.useConcurrentQueue(priorityQueue)
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("unknown controller for concurrent queue")
		}
	}
	if err := m.configureQueueDrivers(queueDrivers); err != nil {
		return err
	}
	if stopAfter != 0 {
		if !opts.Watch {
			return fmt.Errorf("--stop-after-ms requires --watch")
		}
		if m.Handle == nil {
			m.Handle, err = NewManagerHandle(0)
			if err != nil {
				return err
			}
		}
		timer := time.AfterFunc(stopAfter, func() { m.Handle.Stop() })
		defer timer.Stop()
	}
	return serveWithOptionalWebhook(ctx, m, server)
}

func serveManager(ctx context.Context, m Manager) error {
	return serveUntilSignal(ctx, m.Run)
}

func serveUntilSignal(ctx context.Context, run func(context.Context) error) error {
	signalCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(signalCtx)
	// Only a signal that won the cancellation race is a clean shutdown.
	if cause := context.Cause(signalCtx); cause != nil && ctx.Err() == nil && errors.Is(err, cause) {
		return nil
	}
	return err
}
