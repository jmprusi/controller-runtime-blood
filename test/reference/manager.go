package main

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// RunOptions applies to each controller independently. Workers limits the
// concurrency of one queue, not the combined set of controllers.
type RunOptions struct {
	ClientCertFile, ClientKeyFile    string
	ClientCertificateRefresh         time.Duration // Optional poll interval for authenticated watches and connection reuse.
	ReloadClientCertificate          bool          // Revalidate the selected file pair and subject on every new TLS connection.
	HTTP2                            bool          // Require TLS with negotiated h2 on every API connection.
	Watch, Cache                     bool
	SyncPeriod                       time.Duration // optional local cache resync, independent of watch reconnects
	cachePeriods                     cachePeriods  // inherited static periods for this run
	ReconciliationTimeout            time.Duration // optional cooperative deadline per worker attempt
	Workers                          int
	ListPageSize                     int
	CAFile, TokenFile                string
	Kubeconfig                       Kubeconfig
	VerifyAfter, RetryBase, RetryMax time.Duration
	// With a positive threshold, use RetryBase for the first N retries
	// of each key and RetryMax thereafter. Zero keeps exponential backoff.
	RetryFastAttempts int
	retryDelay        RetryDelay
	rateLimiter       RateLimiter
	// Pair a queue-wide retry rate and initial burst. A successful RequeueAfter
	// bypasses this limit. ReconcileQPS independently governs worker starts.
	RetryQPS, RetryBurst int
	// Zero selects three attempts for object controllers, unlimited for
	// request reconcilers. Explicit limits count the first attempt.
	MaxAttempts                  int
	IsolateErrors                bool
	PriorityAnnotation           string
	ReconcileQPS, ReconcileBurst int
	requestController            string
}

func (o RunOptions) connection(endpoint string) (connectionConfig, error) {
	cfg, err := (clientFiles{o.ClientCertFile, o.ClientKeyFile}).connection(endpoint, o.CAFile, o.TokenFile, o.Kubeconfig, o.ReloadClientCertificate, o.ClientCertificateRefresh)
	cfg.http2 = o.HTTP2
	return cfg, err
}

func (o RunOptions) normalized() (RunOptions, error) {
	if o.ReconciliationTimeout < 0 || o.ReconciliationTimeout > time.Hour {
		return o, fmt.Errorf("invalid reconciliation timeout")
	}
	if o.SyncPeriod != 0 && (!o.Watch || o.SyncPeriod < time.Millisecond || o.SyncPeriod > 24*time.Hour) {
		return o, fmt.Errorf("sync period requires a watch and an interval from 1ms to 24h")
	}
	if o.ListPageSize < 0 || o.ListPageSize > 2147483647 {
		return o, fmt.Errorf("invalid list page size")
	}
	if o.PriorityAnnotation != "" && len(validation.IsQualifiedName(o.PriorityAnnotation)) != 0 {
		return o, fmt.Errorf("invalid priority annotation")
	}
	if o.ReconcileQPS < 0 || o.ReconcileQPS > 100000 || o.ReconcileBurst < 0 || o.ReconcileBurst > 100000 ||
		o.ReconcileBurst != 0 && o.ReconcileQPS == 0 {
		return o, fmt.Errorf("expected 1 to 100000 reconciliations per second and an optional burst")
	}
	if o.ReconcileQPS != 0 && o.ReconcileBurst == 0 {
		o.ReconcileBurst = 1
	}
	if o.RetryQPS < 0 || o.RetryQPS > 100000 || o.RetryBurst < 0 || o.RetryBurst > 100000 ||
		(o.RetryQPS == 0) != (o.RetryBurst == 0) {
		return o, fmt.Errorf("retry QPS and burst must be set together from 1 to 100000")
	}
	if o.Workers == 0 {
		o.Workers = 1
	}
	if o.RetryBase == 0 {
		o.RetryBase = 100 * time.Millisecond
	}
	if o.RetryMax == 0 {
		o.RetryMax = time.Minute
	}
	if o.RetryFastAttempts < 0 || o.RetryFastAttempts > 100000 {
		return o, fmt.Errorf("invalid fast retry count")
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = 3
	}
	if o.Workers < 1 || o.Workers > 32 || o.MaxAttempts < 1 || o.MaxAttempts > 32 {
		return o, fmt.Errorf("expected 1 to 32 workers and attempts")
	}
	if o.VerifyAfter < 0 || o.VerifyAfter > time.Hour || o.RetryBase < time.Millisecond || o.RetryMax < o.RetryBase || o.RetryMax > time.Hour {
		return o, fmt.Errorf("invalid verification interval or retry bounds")
	}
	return o, nil
}

type registration struct {
	election            ControllerElection
	watchFilters        map[Resource]*watchFilter
	typedWorkers        int  // the second stage of RegisterTyped, if present
	externalTypedQueue  bool // the queue owner supplies queue-level instrumentation
	builtinTypedQueue   ConcurrentQueueMode
	ownerVersions       ownerVersions
	namespaceSelectors  map[Resource]WatchSelectors // all static partitions, including transform-only overrides
	namespaceTransforms map[Resource]cacheProjection
	namespaceBookmarks  map[Resource]bool
	sources             map[Resource]watchSource // keyed by group/version and kind, without namespace
	name                string
	resource            Resource
	policy              Controller
	owned               []Resource
	everyOwner          uint64 // bit i applies only to the i-th owned edge
	parents             []int  // owned[i] watches level i+1, with root at level 0
	mappings            []FieldMapping
	indexes             map[Resource][]string
	callbacks           map[Resource]map[string]KeyFunc
}

// Manager owns a set of independently reconciled resources on one endpoint.
type Manager struct {
	// BaseContext supplies values to this run's sources, workers and tasks.
	// A deadline or cancellation on either parent ends the run.
	BaseContext func() context.Context
	// GracefulShutdownTimeout bounds cooperative shutdown of a watched
	// manager. Zero retains immediate cancellation and any local webhook
	// drain policy. Run always joins application tasks, which must honor ctx.
	GracefulShutdownTimeout time.Duration
	// Zero uses controller-runtime's default of two minutes.
	CacheSyncTimeout       time.Duration
	CacheSync              *CacheSyncPolicy // nil keeps inherited resync disabled
	syncTimeouts           map[string]time.Duration
	checks                 probeChecks
	metricsHandlers        map[string]MetricsHandler
	Endpoint               string
	HealthProbeBindAddress string
	LivenessEndpointName   string // empty defaults to /healthz
	ReadinessEndpointName  string // empty defaults to /readyz
	ProbeCompat            bool   // controller-runtime healthz response format and check exclusions
	MetricsBindAddress     string
	// ConcurrentQueueMetrics observes built-in concurrent queues only.
	// External factories retain responsibility for their own telemetry.
	ConcurrentQueueMetrics bool
	priorityQueueMetrics   bool // one-shot CLI oracle only, never enabled by the public option
	// APIQPS limits ordinary API requests across this run. Zero disables it.
	// APIBurst defaults to one. Watches and election do not spend tokens.
	APIQPS, APIBurst int
	// APIMaxRetries allows up to ten extra ordinary GET attempts on a
	// bounded Retry-After header with HTTP 429 or 5xx. Zero disables it.
	APIMaxRetries int
	// APIWatchRetries applies only to rejected watch handshakes, including
	// streaming LIST. It never replays an opened stream.
	APIWatchRetries   int
	RESTMetrics       RESTMetricOptions
	MetricsTLS        MetricsTLS
	MetricsAuthFilter bool                // Delegate secure scrapes to TokenReview and SubjectAccessReview.
	ReconcileLogSink  chan<- ReconcileLog // Optional best-effort, nonblocking application sink.
	// APIWarnings receives best-effort, ordered warnings from each final
	// managed API response. Keep it open until Run returns. Slow consumers
	// drop excess warnings without blocking the request.
	APIWarnings     chan<- APIWarning
	WatchErrors     chan<- WatchError // Optional best-effort sink per physical feed. Keep open through Run.
	LogFields       map[string]string // Public, non-sensitive static tags.
	logConstructors map[string]LogConstructor
	logSinks        map[string]chan<- ReconcileLog
	RecordEvents    bool
	EventSeriesMS   uint64
	EventBatchMS    uint64
	ShareInformers  bool
	// DefaultSelectors restrict every shared LIST/WATCH, including lazy
	// dependencies. A kind or namespace can override either field separately.
	// They never constrain a direct request made by a worker.
	DefaultSelectors WatchSelectors
	// DefaultStripManagedFields removes managedFields from shared cache
	// feeds without a more specific transform. Live reads are unchanged.
	DefaultStripManagedFields bool
	// DefaultEnableWatchBookmarks controls optional progress notifications. Nil means enabled.
	DefaultEnableWatchBookmarks *bool
	ReadYourWrites              bool
	WatchList                   bool
	Election                    *LeaderElection
	Options                     RunOptions
	controllers                 []registration
	Handle                      *ManagerHandle
	runnables                   []runnable
	typedInputs                 []func(context.Context) context.Context
}

// Register rejects overlapping ownership before the first network call.
func (m *Manager) Register(name string, resource Resource, policy Controller) error {
	// Each watch needs a live dispatch task in the shared runtime.
	if len(m.controllers) >= 64 {
		return fmt.Errorf("manager supports at most 64 controllers")
	}
	if len(validation.IsDNS1123Label(name)) != 0 {
		return fmt.Errorf("invalid controller name %q", name)
	}
	if err := resource.validateScope(); err != nil {
		return fmt.Errorf("controller %s: %w", name, err)
	}
	if err := policy.validate(); err != nil {
		return fmt.Errorf("controller %s: %w", name, err)
	}
	for _, existing := range m.controllers {
		if existing.name == name {
			return fmt.Errorf("duplicate controller name %q", name)
		}
		other := existing.resource
		sameKind := other.Kind == resource.Kind && other.Version == resource.Version
		overlap := scopesOverlap(other.Namespace, resource.Namespace)
		if sameKind && overlap && (existing.policy.Name == policy.Name ||
			policy.Annotation != "" && existing.policy.Annotation == policy.Annotation) {
			return fmt.Errorf("controller %s overlaps %s", name, existing.name)
		}
	}
	m.controllers = append(m.controllers, registration{name: name, resource: resource, policy: policy})
	return nil
}

// A controller has one static source per GVK. Scope is intentionally omitted
// here for duplicate detection, never for authorizing reads.
func (r Resource) kindKey() Resource {
	r.Namespace = ""
	return r
}

func (entry *registration) watchesKind(resource Resource) bool {
	_, found := entry.staticResource(resource)
	return found
}

func (entry *registration) staticResources() []Resource {
	resources := append([]Resource{entry.resource}, entry.owned...)
	for _, mapping := range entry.mappings {
		resources = append(resources, mapping.Resource)
	}
	return resources
}

func (entry *registration) staticResource(resource Resource) (Resource, bool) {
	key := resource.kindKey()
	if key == entry.resource.kindKey() {
		return entry.resource, true
	}
	for _, child := range entry.owned {
		if child.kindKey() == key {
			return child, true
		}
	}
	for _, mapping := range entry.mappings {
		if mapping.Resource.kindKey() == key {
			return mapping.Resource, true
		}
	}
	return Resource{}, false
}

// Owns appends a child under the last declared owned resource, or the root.
func (m *Manager) Owns(name, version, kind string) error {
	return m.addOwned(name, Resource{Version: version, Kind: kind}, nil, false)
}

// OwnsUnder attaches a child to the root or any earlier owned resource.
// Omitted namespaces inherit the root namespace. Declaration order keeps
// the tree acyclic and determines discovery order, including for siblings.
func (m *Manager) OwnsUnder(name string, child, parent Resource) error {
	return m.addOwned(name, child, &parent, false)
}

// OwnsFrom binds the child to its own explicit watch scope. The empty
// namespace means a cluster-scoped child. A nil parent chooses the last
// declared child, or the root for the first link.
func (m *Manager) OwnsFrom(name string, child Resource, parent *Resource) error {
	return m.addOwned(name, child, parent, true)
}

// MatchEveryOwner opts one existing child edge into routing all matching
// references, including non-controlling owners. It never grants permission to
// mutate those objects or changes the matching policy of adjacent edges.
func (m *Manager) MatchEveryOwner(name, childVersion, childKind string) error {
	for i := range m.controllers {
		entry := &m.controllers[i]
		if entry.name != name {
			continue
		}
		level, _, ok := entry.ownerLevel(Resource{Version: childVersion, Kind: childKind})
		if !ok || level == 0 {
			return fmt.Errorf("controller %s: expected a declared child for --match-every-owner", name)
		}
		mask := uint64(1) << level // root is zero and there are at most 63 children
		if entry.everyOwner&mask != 0 {
			return fmt.Errorf("controller %s: duplicate --match-every-owner", name)
		}
		entry.everyOwner |= mask
		return nil
	}
	return fmt.Errorf("unknown controller %q for --match-every-owner", name)
}

// Registered kinds are unique within one controller. Resolve an optional
// parent namespace against the actual scope of this particular branch.
func (entry *registration) ownerLevel(target Resource) (int, Resource, bool) {
	match := func(r Resource) bool {
		return r.kindKey() == target.kindKey() && (target.Namespace == "" || target.Namespace == r.Namespace)
	}
	if match(entry.resource) {
		return 0, entry.resource, true
	}
	for i, r := range entry.owned {
		if match(r) {
			return i + 1, r, true
		}
	}
	return 0, Resource{}, false
}

func (m *Manager) addOwned(name string, child Resource, parent *Resource, explicit bool) error {
	for i := range m.controllers {
		entry := &m.controllers[i]
		if entry.name != name {
			continue
		}
		if len(entry.owned)+len(entry.mappings) >= 63 {
			return fmt.Errorf("controller %s has too many secondary sources", name)
		}
		if !explicit {
			ns := entry.resource.Namespace
			if ns == "" || (child.Namespace != "" && child.Namespace != ns) {
				return fmt.Errorf("controller %s requires a namespaced root and same-scope children with --owns", name)
			}
			child.Namespace = ns
		}
		if err := child.validateScope(); err != nil {
			return err
		}
		if entry.watchesKind(child) {
			return fmt.Errorf("controller %s repeats a resource", name)
		}
		level := len(entry.owned)
		owner := entry.resource
		if parent != nil {
			var ok bool
			level, owner, ok = entry.ownerLevel(*parent)
			if !ok {
				return fmt.Errorf("controller %s requires the root or an earlier owned parent, got %s %s in %q",
					name, parent.Version, parent.Kind, parent.Namespace)
			}
		} else if level != 0 {
			owner = entry.owned[level-1]
		}
		if !owner.includesDependent(child.Namespace) {
			return fmt.Errorf("controller %s cannot use owner scope %q for dependents in %q", name, owner.Namespace, child.Namespace)
		}
		entry.owned = append(entry.owned, child)
		entry.parents = append(entry.parents, level)
		return nil
	}
	return fmt.Errorf("unknown controller %q", name)
}

// IndexField registers an exact-match index on a root or secondary the
// controller already watches. The shared feed builds each path only once.
func (m *Manager) IndexField(name, version, kind, path string) error {
	for i := range m.controllers {
		if m.controllers[i].name == name {
			return m.IndexFieldFrom(name, Resource{Version: version, Kind: kind, Namespace: m.controllers[i].resource.Namespace}, path)
		}
	}
	return fmt.Errorf("unknown controller %q", name)
}

// IndexFieldFrom indexes an already registered resource at its exact scope.
func (m *Manager) IndexFieldFrom(name string, target Resource, path string) error {
	entry, err := m.indexSource(name, target)
	if err != nil {
		return err
	}
	if _, err := fieldKeys(path); err != nil {
		return err
	}
	if slices.Contains(entry.indexes[target], path) {
		return fmt.Errorf("controller %s repeats field index %s", name, path)
	}
	if entry.indexes == nil {
		entry.indexes = map[Resource][]string{}
	}
	entry.indexes[target] = append(entry.indexes[target], path)
	return nil
}

func (m *Manager) indexSource(name string, target Resource) (*registration, error) {
	for i := range m.controllers {
		entry := &m.controllers[i]
		if entry.name != name {
			continue
		}
		if target != entry.resource && !slices.Contains(entry.owned, target) &&
			!slices.ContainsFunc(entry.mappings, func(f FieldMapping) bool { return f.Resource == target }) {
			return nil, fmt.Errorf("controller %s does not watch %s %s in %q", name, target.Version, target.Kind, target.Namespace)
		}
		return entry, nil
	}
	return nil, fmt.Errorf("unknown controller %q", name)
}

// Run binds every resource before starting any queue. The first failing
// controller cancels its peers. Return its original cause after they stop.
func (m Manager) Run(ctx context.Context) error {
	return m.withBaseContext(ctx, func(ctx context.Context) error {
		if err := m.validateGracefulShutdown(); err != nil {
			return err
		}
		var release leaseRelease
		shutdown, _ := m.shutdownBudget(ctx, 0, nil)
		err := m.runManaged(ctx, &release, nil, &certificateReads{}, nil, shutdown)
		err = shutdown.finish(err)
		release.onCancel(ctx, err)
		return err
	})
}

func (m Manager) runManaged(ctx context.Context, release *leaseRelease, webhooks *webhookMetrics, reads *certificateReads, drain *webhookDrain, shutdown *managerShutdown) error {
	if m.Handle != nil {
		if cap(m.Handle.arrivals)+len(m.runnables) > 32 {
			return fmt.Errorf("manager supports at most 32 runnables")
		}
	}
	if len(m.controllers) == 0 {
		return fmt.Errorf("manager requires at least one controller")
	}
	if m.APIMaxRetries < 0 || m.APIMaxRetries > maxAPIReadRetries || m.APIWatchRetries < 0 || m.APIWatchRetries > maxAPIReadRetries {
		return fmt.Errorf("API retry limit must be between 0 and %d", maxAPIReadRetries)
	}
	rate, err := newAPIRate(m.APIQPS, m.APIBurst)
	if err != nil {
		return err
	}
	logger, err := m.reconcileLogger(ctx)
	if err != nil {
		return err
	}
	if err := m.validateEventSeries(); err != nil {
		return err
	}
	if err := m.validateSources(); err != nil {
		return err
	}
	if err := m.validateMetricsHandlers(); err != nil {
		return err
	}
	if err := m.validateChecks(); err != nil {
		return err
	}
	opts, err := m.Options.normalized()
	if err != nil {
		return err
	}
	if m.WatchErrors != nil {
		ctx = context.WithValue(ctx, watchErrorsKey{}, watchErrorSink{reports: m.WatchErrors})
	}
	if ctx.Value(watchErrorsKey{}) != nil && !opts.Watch {
		return fmt.Errorf("watch error reporting requires --watch")
	}
	if err := m.validateCacheSync(opts); err != nil {
		return err
	}
	opts.cachePeriods, err = m.resolveCachePeriods(nil)
	if err != nil {
		return err
	}
	if m.WatchList && !m.ShareInformers {
		return fmt.Errorf("--watch-list requires shared watched caches")
	}
	if m.ReadYourWrites && !m.ShareInformers {
		return fmt.Errorf("--read-your-writes requires shared watched caches")
	}
	if opts.SyncPeriod > 0 && !opts.Cache {
		return fmt.Errorf("sync period requires a cached controller")
	}
	if (len(m.runnables) != 0 || m.Handle != nil) && !opts.Watch {
		return fmt.Errorf("manager runnables require --watch")
	}
	for _, entry := range m.controllers {
		if entry.policy.hasConcurrentQueue() {
			if err := validateConcurrentQueue(entry.policy, m.Options, m.ShareInformers); err != nil {
				return err
			}
		}
		if entry.policy.NewQueue != nil && (!m.ShareInformers || !opts.Cache || !opts.Watch || entry.policy.Priority != nil || opts.PriorityAnnotation != "") {
			return fmt.Errorf("custom workqueues require shared watched caches without explicit priority")
		}
		if !m.ShareInformers && (selectedScope(entry.resource.Namespace) ||
			slices.ContainsFunc(entry.owned, func(child Resource) bool { return selectedScope(child.Namespace) }) ||
			slices.ContainsFunc(entry.mappings, func(f FieldMapping) bool {
				return selectedScope(f.Resource.Namespace)
			})) {
			return fmt.Errorf("selected namespaces require --share-informers, --watch and --cache")
		}
		if (entry.policy.RetryDelay != nil || entry.policy.RateLimiter != nil) && opts.RetryFastAttempts != 0 {
			return fmt.Errorf("controller %s: custom and fast/slow retry delays are mutually exclusive", entry.name)
		}
		if entry.policy.Source != nil && !opts.Watch {
			return fmt.Errorf("request sources require --watch")
		}
		if entry.policy.Request != nil && opts.Watch && !m.ShareInformers {
			return fmt.Errorf("watching requests requires shared informers")
		}
		if (entry.policy.DesiredCached != nil || len(entry.indexes) > 0 || len(entry.callbacks) > 0) && !m.ShareInformers {
			return fmt.Errorf("cache readers require --share-informers")
		}
		if (m.ShareInformers || len(entry.owned) > 0 || len(entry.mappings) > 0) && (!opts.Watch || !opts.Cache) {
			return fmt.Errorf("shared and secondary informers require --watch and --cache")
		}
	}
	if m.Election != nil {
		if err := m.Election.validate(opts.Watch); err != nil {
			return err
		}
	}
	enabled := m.MetricsBindAddress != "" && m.MetricsBindAddress != "0"
	if m.ConcurrentQueueMetrics && (!enabled || !slices.ContainsFunc(m.controllers, func(r registration) bool {
		return r.builtinTypedQueue.valid() || r.policy.BuiltinConcurrent.valid()
	})) {
		return fmt.Errorf("concurrent queue metrics require a metrics listener and a built-in concurrent queue")
	}
	if !enabled && m.RESTMetrics != (RESTMetricOptions{}) {
		return fmt.Errorf("REST metrics require a metrics listener")
	}
	config, err := opts.connection(m.Endpoint)
	if err != nil {
		return err
	}
	var warnings *apiWarningSink
	if m.APIWarnings != nil {
		warnings = &apiWarningSink{inbox: m.APIWarnings}
	} else if cli, ok := ctx.Value(apiWarningCLIKey{}).(chan<- any); ok {
		warnings = &apiWarningSink{cli: cli}
	}
	var leaseAPI *apiClient
	if e := m.Election; e != nil && e.Config != nil {
		leaseAPI, err = e.Config.open()
		if err != nil {
			return err
		}
		// Close only idle connections. An authorized post-join release
		// can still reopen the same transport without reloading config.
		defer leaseAPI.http.CloseIdleConnections()
		leaseAPI.warnings = warnings
	}
	parent := ctx
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	health := &lifecycle{
		webhooks: webhooks, certificates: reads, checks: m.checks, probeCompat: m.ProbeCompat, all: (uint64(1) << len(m.controllers)) - 1,
		probes: m.probeNames(), metricsHandlers: m.metricsHandlers,
	}
	if drain != nil || shutdown != nil {
		health.stopping = parent.Done()
	}
	if m.MetricsAuthFilter {
		if m.MetricsTLS.CertFile == "" || m.MetricsTLS.KeyFile == "" {
			return fmt.Errorf("metrics authorization requires TLS metrics")
		}
		health.reviews, err = newMetricsReviewer(config)
		if err != nil {
			return err
		}
		defer health.reviews.api.http.CloseIdleConnections()
	}
	if enabled {
		health.rest = &restClientMetrics{options: m.RESTMetrics}
		if leaseAPI != nil {
			leaseAPI.rest = health.rest
		}
	}
	if enabled && m.ReadYourWrites {
		health.consistency = &consistencyMetrics{}
	}
	if enabled || logger != nil {
		health.typedStages = len(m.typedInputs)
	}
	health.controllers = make([]controllerMetrics, len(m.controllers)+health.typedStages)
	next := len(m.controllers)
	for i, entry := range m.controllers {
		health.controllers[i].name = entry.name
		health.controllers[i].logger = logger
		if enabled {
			if !entry.policy.hasConcurrentQueue() {
				health.controllers[i].queue = &queueMetrics{}
			} else if m.ConcurrentQueueMetrics && entry.policy.BuiltinConcurrent.valid() {
				health.controllers[i].queue = m.concurrentMeter(entry.name, entry.policy.BuiltinConcurrent)
			}
			health.controllers[i].runtime = &reconcileMetrics{workers: opts.Workers}
		}
		if entry.typedWorkers > 0 && (enabled || logger != nil) {
			target := &health.controllers[next]
			next++
			target.name = entry.name + "/typed"
			target.logger = logger
			if enabled {
				if entry.builtinTypedQueue.valid() && m.ConcurrentQueueMetrics {
					target.queue = m.concurrentMeter(target.name, entry.builtinTypedQueue)
				} else if !entry.externalTypedQueue && !entry.builtinTypedQueue.valid() {
					target.queue = &queueMetrics{}
				}
				target.runtime = &reconcileMetrics{workers: entry.typedWorkers}
			}
			ctx = context.WithValue(ctx, typedMetricsKey{entry.name}, target)
		}
	}
	if m.Election == nil {
		health.leader.Store(1)
	} else {
		health.electionID = m.Election.ID
	}
	stop, err := health.serve(m.HealthProbeBindAddress, m.MetricsBindAddress, m.MetricsTLS, cancel)
	if err != nil {
		return err
	}
	defer stop()
	if drain != nil {
		// During a clean stop diagnostics outlive controllers and report an
		// unsynced cache until the last admitted response has been sent.
		// Never wait on an internal failure: the outer owner must first
		// propagate that failure to the webhook listener.
		defer func() {
			if parent.Err() != nil {
				<-drain.joined
			}
		}()
	}

	bindings := make([][]*Binding, len(m.controllers))
	for i, entry := range m.controllers {
		for _, resource := range entry.staticResources() {
			b, err := bindManagerSource(ctx, config, resource, health.rest, rate, m.APIMaxRetries, warnings)
			if err != nil {
				if cause := context.Cause(ctx); cause != nil {
					return cause
				}
				return fmt.Errorf("controller %s: %w", entry.name, err)
			}
			defer b.Close()
			b.api.watchRetries = m.APIWatchRetries
			b.api.listPageSize = opts.ListPageSize
			source := entry.sources[resource.kindKey()]
			b.metadataOnly = source.metadataOnly
			b.selectors = m.DefaultSelectors.overriddenBy(source.selectors)
			b.stripManagedFields = source.stripFor(m.DefaultStripManagedFields)
			b.noBookmarks = source.disableBookmarks(m.DefaultEnableWatchBookmarks)
			b.transform = source.transform
			bindings[i] = append(bindings[i], b)
		}
		if err := entry.ownerVersions.bind(ctx, bindings[i]); err != nil {
			return fmt.Errorf("controller %s: %w", entry.name, err)
		}
		if entry.policy.Operator != nil || entry.policy.Request != nil {
			bindings[i][0].selector = entry.policy.Selector
			bindings[i][0].seedOperator(bindings[i])
		}
	}

	var group sync.WaitGroup
	api := bindings[0][0].api
	if leaseAPI == nil {
		leaseAPI = api
		if m.Election != nil && (rate != nil || m.APIMaxRetries > 0 || m.APIWatchRetries > 0) {
			// Share the authenticated transport, never the workload budget.
			independent := *api
			independent.rate, independent.maxRetries, independent.watchRetries = nil, 0, 0
			leaseAPI = &independent
		}
	} else if err := m.Election.discoverLease(ctx, leaseAPI); err != nil {
		return err
	}
	early, late, warming := m.electionGroups()
	health.warming = warming
	health.handoffs, err = m.sharedHandoffs(bindings, early, late)
	if err != nil {
		return err
	}
	for _, bind := range m.typedInputs {
		ctx = bind(ctx)
	}
	ctx = m.orderedWork(ctx, parent, shutdown, api, &group)
	if m.Handle != nil {
		m.Handle.start(ctx, m.runnables, api, &group, cancel, m.Election != nil)
	}
	m.startRunnables(ctx, api, false, &group, cancel)
	// Acquisition and renewal are independent of every snapshot. A warm
	// follower consumes updates into the same queue its workers will use.
	var activate chan struct{}
	acquire := func() {
		if e := m.Election; e != nil {
			start, err := e.obtain(ctx, leaseAPI, false)
			if err != nil {
				cancel(fmt.Errorf("leader election: %w", err))
				return
			}
			entered := orderFor(ctx).acquired(ctx)
			health.leader.Store(1)
			if m.Handle != nil {
				m.Handle.elect()
			}
			// A manager-wide grace period keeps renewing until both the
			// ordinary group and admitted HTTP handlers have joined.
			renewals := &group
			if shutdown != nil {
				renewals = &shutdown.renewal
			}
			renewals.Go(func() {
				defer health.leader.Store(0)
				var until time.Time
				if shutdown == nil {
					until = drain.renew(parent, ctx, cancel, e, leaseAPI, start)
				} else {
					until = e.renew(shutdown.active, leaseAPI, start, func(err error) {
						shutdown.abort(err)
						cancel(err)
					})
				}
				if e.ReleaseOnCancel && !until.IsZero() {
					*release = leaseRelease{election: *e, api: leaseAPI, until: until}
				}
			})
			if !entered {
				return
			}
		}
		m.startRunnables(ctx, api, true, &group, cancel)
		if activate != nil {
			close(activate)
		}
	}
	if !m.ShareInformers && opts.Cache && opts.Watch {
		health.initial = make([]*cacheSyncLimit, len(m.controllers))
		defer func() {
			for _, limit := range health.initial {
				if limit != nil {
					limit.stop()
				}
			}
		}()
	}
	if m.Election != nil && early != 0 {
		activate = make(chan struct{})
		health.activation = activate
		group.Go(acquire)
		if late != 0 {
			group.Go(func() {
				select {
				case <-ctx.Done():
					return
				case <-activate:
					m.startControllers(ctx, bindings, health, &group, cancel, opts, late)
				}
			})
		}
		m.startControllers(ctx, bindings, health, &group, cancel, opts, early)
	} else {
		acquire()
		m.startControllers(ctx, bindings, health, &group, cancel, opts, early|late)
	}
	group.Wait()
	return context.Cause(ctx)
}
