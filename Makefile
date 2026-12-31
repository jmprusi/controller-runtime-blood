.DEFAULT_GOAL := build
# Compile the complete SDK contract together. A single tag set keeps ordinary
# tests, race tests and vet in sync while avoiding a build per adapter.
SDK_TEST_TAGS := admissiontarget,apiwarnings,attachedclient,cacheprojection,certwatch,fakeelection,fieldvalidation,metricspolicy,protobufbinding,reflectorrecovery,scopedcache,staticmapper,typedcreate,typedmerge,typedqueue,warningcallback

# Compiler commands operate on the same workspace database. Serialize the
# recipes even when a caller enables parallel make.
.NOTPARALLEL:
.PHONY: test-controller-defaults test-example-queues test-application-metrics test-provided-watch test-provided-logs test-contract test-integration-race test-envtest-race test-reference test-protobuf clean build examples tools check lint minimal package test-package test-minimal test-live-blood verify-blood verify verify-live
.PHONY: gaps test test-race test-go test-blood test-unit test-client test-reconcile test-manager test-election test-observability test-owns test-informers test-reader test-dynamic test-results test-watch test-queue test-cache test-controllers test-parity test-podnode bench reference controller-lab podnode setup-blood

.PHONY: images test-images bloodclient crdgen test-crdgen greeting test-offline test-operator test-auth test-greeting standalone setup-envtest test-envtest test-selectors test-webhook bench-scale
.PHONY: stream test-stream test-assignments test-leader-metrics test-typed-create test-typed-queue test-workqueue-metrics test-webhook-metrics test-snapshot test-webhook-client-auth test-requeue test-timeout test-typed-merge test-warmup
.PHONY: requests test-requests rollout test-rollout test-scope test-scheduling
.PHONY: upstream-greeting bench-live webhookcert test-webhookcert test-fake test-request-map test-logs test-http2 test-client-cert test-metrics
.PHONY: test-field-paths test-metadata test-list test-checks test-transform test-mixed test-resync test-runnables test-streaming bench-transform bench-report

# Never remove the build directory wholesale. Preserve offline inputs,
# private local files and any active temporary workspaces.
clean:
	@test ! -L .build || { echo "Refusing to clean a symlinked .build" >&2; exit 1; }
	rm -f .build/controller-lab .build/minimal .build/greeting .build/greeting-standalone \
		.build/podnode .build/rollout .build/requests .build/stream .build/bloodclient \
		.build/crdgen .build/webhookcert .build/blood-envtest .build/nativeclient \
		.build/reference .build/reference-stripped .build/upstream-greeting \
		.build/benchmark.txt .build/benchmark-live.txt \
		.build/greeting-linux-amd64.tar .build/greeting-linux-arm64.tar
	rm -rf .build/zig-local .build/zig-global .build/gocache

# Build the native runtime, example applications and developer tools without Go.
build: check controller-lab examples tools
examples: minimal greeting podnode rollout requests stream
tools: crdgen webhookcert blood-envtest

check: setup-blood
	./.tools/blood/blood check

lint: setup-blood
	./.tools/blood/blood lint

minimal: setup-blood
	mkdir -p .build
	cd examples/minimal && ../../.tools/blood/blood build -o ../../.build/minimal

test-minimal: minimal
	cd examples/minimal && BLOOD_OFFLINE=1 BLOOD_NO_VERDICT_CACHE=1 ../../.tools/blood/blood test -k "minimal controller" -k "ctrl "

package: setup-blood
	python3 scripts/release.py

test-package: package
	./scripts/test-package.sh

# This optional release check needs a reviewed Git index. Normal source
# and SDK builds also work in exported directories with no Git metadata.
.PHONY: check-release
check-release:
	python3 scripts/release.py --check
	python3 scripts/check-release.py

# Everything needed by a Blood operator author, including a standalone
# consumer and a reproducible SDK. No Go command or live cluster is needed.
verify-blood: build lint test-unit test-minimal standalone test-crdgen test-package
	python3 scripts/check-docs.py

.PHONY: check-benchmarks
check-benchmarks:
	python3 scripts/test-benchmarks.py

.PHONY: check-upstream-packages
check-upstream-packages:
	python3 scripts/check-upstream-packages.py

verify: verify-blood test check-upstream-packages
	python3 scripts/test-runner.py
	python3 scripts/test-release.py
	go -C test mod tidy -diff
	go -C test mod verify
	go vet -C test -tags=$(SDK_TEST_TAGS),stream,envtest,greeting,resources,parity,podnode,images,webhookcert,offline,bloodenvtest,protobuf ./...

verify-live: test-envtest test-native-envtest

test: test-unit test-contract test-sdk-contract test-parity test-podnode test-greeting test-crdgen \
	test-webhookcert test-fake test-queue-drivers test-stream test-example-queues test-protobuf-codecs

.PHONY: test-sdk-contract test-queue-drivers test-protobuf-codecs
test-sdk-contract: bloodclient
	python3 scripts/test-contract.py --sdk $(SDK_TEST_TAGS)

# Filter the compatibility checklist without maintaining a second roadmap.
gaps:
	@awk '/^## / { section = $$0 } /^- \[ \] / { if (section) print "\n" section "\n"; section = ""; print }' COMPATIBILITY.md

.PHONY: test-token-review test-builtins test-typed-update test-consistency test-finalizers test-webhook-tools test-metrics-tls test-sources
.PHONY: test-shutdown test-sources-live test-proxy-live
test-shutdown: setup-envtest reference controller-lab greeting
	go test -C test -tags=envtest -count=1 -run '^TestKubernetes(ShutdownOrder|GracefulShutdown|GracefulTimeout|WebhookDrain)$$' -v ./integration

test-proxy-live: setup-envtest reference controller-lab greeting
	go test -C test -tags=envtest -count=1 -run '^TestKubernetesKubeconfig(Proxy|HTTPSProxy|SOCKS5)$$' -v ./integration

test-sources-live: setup-envtest bloodclient
	go test -C test -tags=envtest -count=1 -run '^TestKubernetes(InformerSource|LateSource|LateInformer|SyncingSource|ChannelSource)$$' -v ./integration

test-sources: setup-blood
	go test -C test -tags=offline -count=1 -run '^Test(ChannelSource|SyncingSource|InformerSource|InformerBuilder|LateInformer|TypedControllerBuilder|DynamicListener)$$' -v ./integration
	go test -C test -count=1 -run '^TestManagerBaseContext$$' ./reference
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "channel fanout"
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "cache listener" -k "cache informer"
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "source sync" -k "late source" -k "late informer" -k "informer source"
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "typed builder" -k "informer builder"
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "manager context"

test-builtins: setup-envtest reference controller-lab crdgen
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "typed actions"
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "typed subresources"
	go test -C test -tags=envtest -count=1 -run '^TestKubernetes(GeneratedBuiltins|GeneratedActions|GeneratedSubresourceActions|GeneratedSubresourceObjects|GeneratedInventory|OpenAPIClient)$$' -v ./integration

test-typed-update: setup-envtest bloodclient
	go test -C test -tags=offline -count=1 -run '^Test(TypedUpdate|ClientWriteTransform|ClientPatchTransform)$$' -v ./integration
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "typed update" -k "interceptor write" -k "interceptor patch"
	go test -C test -tags=envtest -count=1 -run '^TestKubernetes(TypedUpdate|PatchTransform)$$' -v ./integration

test-metrics-tls: TEST_FLAGS := -run '^Test(CertWatcherMetrics|Metrics(TLS|AuthFilter|ExtraHandlers))$$'
test-metrics-tls: test-go test-unit test-blood

.PHONY: test-certwatcher
test-certwatcher: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "certwatcher"
	go test -C test -tags=certwatch -count=1 -v -run '^TestServingWatcher' ./reference

.PHONY: test-metrics-policy
test-metrics-policy: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "metrics policy"
	go test -C test -tags=metricspolicy -count=1 -v -run '^TestMetricsPolicy' ./reference

.PHONY: test-admission-target test-field-validation test-api-warnings test-attached-client test-cache-projection test-scoped-cache

.PHONY: test-reflector-recovery
test-reflector-recovery: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "reflector recovery"
	go test -C test -tags=reflectorrecovery -count=1 -v -run '^TestReflectorRecovery' ./reference

.PHONY: test-static-mapper
test-static-mapper: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "static mapper"
	go test -C test -tags=staticmapper -count=1 -v -run '^TestStaticMapper' ./reference

test-scoped-cache: bloodclient
	go test -C test -tags=scopedcache -count=1 -v -run '^TestScopedCache' ./reference

test-cache-projection: bloodclient
	go test -C test -tags=cacheprojection -count=1 -v -run '^TestCacheProjection' ./reference

.PHONY: test-warning-callback
test-warning-callback: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "warning callback"
	go test -C test -tags=warningcallback -count=1 -v -run '^TestWarningCallback' ./reference

test-api-warnings: bloodclient
	go test -C test -tags=apiwarnings -count=1 -v -run '^Test(Manager)?APIWarnings' ./reference

test-attached-client: bloodclient
	go test -C test -tags=attachedclient -count=1 -v -run '^TestAttachedClient' ./reference

test-admission-target: bloodclient
	go test -C test -tags=admissiontarget -count=1 -v -run '^TestAdmissionTarget' ./reference

test-field-validation: bloodclient
	go test -C test -tags=fieldvalidation -count=1 -v -run '^TestScopedFieldValidation' ./reference

test-token-review: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "token review"
	go test -C test -tags=offline -count=1 -v -run '^TestAuthenticationTokenReview$$' ./integration

test-webhook-tools: TEST_FLAGS := -run '^TestWebhook(AdmissionContext|Tools|Routes|Responses)$$'
test-webhook-tools: test-go test-unit test-blood
test-consistency: TEST_FLAGS := -run '^Test(ReadYourWrites|ConsistencyMetrics)'
test-consistency: test-go test-unit test-blood

test-finalizers: setup-blood
	go test -C test -tags=offline -count=1 -run '^TestFinalizerRegistry$$' -v ./integration
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "finalizer"

test-operator: TEST_FLAGS := -run '^TestOperator'
test-auth: TEST_FLAGS := -run '^Test(ServiceAccount|Kubeconfig|TokenFile|ClientCertificate)'
test-assignments: TEST_FLAGS := -run '^Test(Assignments|TypedConcurrentPriority)'
test-assignments: test-go test-unit test-blood

.PHONY: test-cache-sync test-watch-filter test-patch-status
test-cache-sync: TEST_FLAGS := -run '^TestCacheSyncTimeout$$'
test-cache-sync: test-go test-unit test-blood
test-watch-filter: TEST_FLAGS := -run '^TestWatchFilter$$'
test-watch-filter: test-go test-unit test-blood
test-patch-status: TEST_FLAGS := -run '^TestClientCreateOrPatchStatus$$'
test-patch-status: test-go test-unit test-blood


test-leader-metrics: TEST_FLAGS := -run '^TestLeaderElectionMetrics'
test-snapshot: TEST_FLAGS := -run '^TestCachedSnapshot'
test-snapshot: test-go test-unit test-blood
test-webhook-metrics: TEST_FLAGS := -run '^Test(WebhookMetrics|CertWatcherMetrics)'
test-webhook-client-auth: TEST_FLAGS := -run '^TestWebhookClientAuth'
test-webhook-client-auth: test-go test-unit test-blood
test-webhook: TEST_FLAGS := -run '^Test(Webhook|OperatorWebhooks|ManagerWebhooks|GracefulShutdownTimeout|AdmissionLogConstructor)'
test-runnables: TEST_FLAGS := -run '^Test(Manager(AddRunnable|Runnables|Webhooks|Stop)|GracefulShutdownTimeout)'
test-selectors: TEST_FLAGS := -run '^Test(ManagerCacheDefaults|ManagerCacheSelector|ManagerNamespaceSelectors|WildcardNamespaceSelectors|ManagerEventFilters|WatchSelectors)'
test-request-map: TEST_FLAGS := -run '^TestRequest(Mapping|Handlers)'
test-logs: TEST_FLAGS := -run '^Test(ClientPodLogs|ManagerAPIWarnings|ReconcileLogs|TypedReconcileLogs|LogConstructor|TypedLogConstructor|WatchErrors|WebhookAdmissionLogs|AdmissionLogConstructor)'
.PHONY: test-kubeconfig test-cluster-links test-managed-client
test-kubeconfig: TEST_FLAGS := -run '^Test(Kubeconfig|ClientCertificate)'
test-kubeconfig: test-go test-unit test-blood
test-managed-client: bloodclient setup-envtest
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "managed client" -k "client defaults"
	go test -C test -tags=envtest,offline -count=1 -v -run '^Test(Kubernetes)?ManagedClientFactory$$' ./integration

test-cluster-links: test-attached-client test-scoped-cache setup-envtest
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "cluster links" -k "attached client" -k "scoped cache"
	go test -C test -tags=envtest -count=1 -v -run '^TestKubernetes(ClusterLink|AttachedClient|ScopedCache)$$' ./integration

test-http2: TEST_FLAGS := -run '^TestHTTP2'
test-client-cert: TEST_FLAGS := -run '^TestClientCertificate'
test-requests: TEST_FLAGS := -run '^Test(Request|RequeueUntilLabel|RequeuePriority|ConcurrentQueue|ConcurrentPriorityQueue)'
test-requeue: TEST_FLAGS := -run '^TestRequeue'
test-timeout: TEST_FLAGS := -run '^TestReconcileTimeout'
test-requeue test-timeout: test-go test-unit test-blood
test-field-paths: TEST_FLAGS := -run '^TestManagerFieldPaths'
test-metadata: TEST_FLAGS := -run '^Test(ClientMetadataOnly|ManagerMetadata)'
test-list: TEST_FLAGS := -run '^Test(ListRecovery|ClientAllPages|ClientCollectionOptions|ManagerWatchList)'
test-streaming: TEST_FLAGS := -run '^Test(ClientCollectionOptions|ManagerWatchList)'
test-checks: TEST_FLAGS := -run '^Test(ManagerChecks|ProbeCompat|ProbeEndpointNames)'
test-resync: TEST_FLAGS := -run '^Test(ControllerResync|WatchSyncPeriod|CacheSyncPeriod|ConcurrentQueue|SnapshotQueue)$$'
test-transform: TEST_FLAGS := -run '^TestManagerStrip(ManagedFields|Status)'
test-mixed: TEST_FLAGS := -run '^TestManagerMixed'
test-rollout: TEST_FLAGS := -run '^TestRollout'
test-scope: TEST_FLAGS := -run '^Test(AllNamespaces|SelectedNamespaces|ManagerMapFrom|ManagerNamespaceSelectors|WildcardNamespaceSelectors)'
test-scheduling: TEST_FLAGS := -run '^Test(QueueScheduling|RequeuePriority|RetryLimiter|RetryBucket|APIRateLimit)'
test-operator test-auth test-selectors test-webhook test-requests test-request-map test-rollout test-scope test-scheduling: test-go test-unit test-blood
test-logs test-http2 test-client-cert: test-go test-unit test-blood
test-field-paths test-metadata test-list test-checks test-mixed test-transform test-resync test-runnables test-streaming: test-go test-unit test-blood

setup-envtest:
	./scripts/setup-envtest.sh

test-protobuf-codecs: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "protobuf"
	go test -C test -count=1 -tags=protobuf -v ./wirecontract

test-protobuf: test-protobuf-codecs
	go test -C test -count=1 -tags=protobufbinding -v -run '^TestProtobufBinding' ./reference

test-envtest-race: LIVE_RACE := -race
test-envtest test-envtest-race: setup-envtest reference controller-lab greeting rollout requests podnode bloodclient webhookcert stream crdgen
	python3 scripts/test-contract.py --envtest $(LIVE_RACE)

test-webhookcert: webhookcert
	go test -C test -tags=webhookcert -count=1 -v ./integration

test-greeting: reference greeting standalone
	go test -C test -tags=greeting -count=1 -v ./integration

standalone: setup-blood
	./scripts/test-standalone.sh

test-podnode: podnode
	go test -C test -tags=podnode -count=1 -v ./integration

test-parity: reference controller-lab
	go test -C test -tags=parity -count=1 -v ./integration

bench: reference controller-lab
	go test -C test -tags=resources -run '^TestResources$$' -count=1 -v ./integration

upstream-greeting:
	mkdir -p .build
	go build -C test -tags=envtest -ldflags="-s -w" -o ../.build/upstream-greeting ./integration/upstream

bench-live: setup-envtest upstream-greeting greeting
	go test -C test -tags=envtest,resources -run '^TestLiveOperatorResources$$' -count=1 -v ./integration >.build/benchmark-live.txt || { cat .build/benchmark-live.txt; exit 1; }
	python3 scripts/benchmark-live.py .build/benchmark-live.txt

bench-report: reference controller-lab
	go build -C test -ldflags="-s -w" -o ../.build/reference-stripped ./reference
	go test -C test -tags=resources -run '^(TestResources|TestTransformResources)$$' -count=1 -v ./integration >.build/benchmark.txt || { cat .build/benchmark.txt; exit 1; }
	python3 scripts/benchmark-report.py .build/benchmark.txt
	python3 scripts/benchmark-charts.py

bench-transform: reference controller-lab
	go test -C test -tags=resources -run '^TestTransformResources$$' -count=1 -v ./integration

bench-scale: reference controller-lab
	go test -C test -tags=resources -run '^TestManagerFanoutScale$$' -count=1 -v ./integration

test-controller-defaults: setup-blood
	cd pkg/ctrl && BLOOD_NO_VERDICT_CACHE=1 ../../.tools/blood/blood test -k "ctrl "
	go test -C test -tags=offline -count=1 -v -run '^TestControllerDefaults$$' ./integration

test-controllers: TEST_FLAGS := -run TestMirror/controllers
test-controllers: test-go test-unit test-blood

test-dynamic: TEST_FLAGS := -run '^TestManagerDynamic(Informer|Cluster|Collection)'
test-reader: TEST_FLAGS := -run '^Test(Manager(CacheReader|CacheLimit|CallbackIndex)|Request(ReadThrough|ListThrough|StaticBypass))'
test-informers: TEST_FLAGS := -run '^TestManagerInformer'
test-results: TEST_FLAGS := -run '^Test(ReconcileResults|RequeueUntilLabel|RequeuePriority|ReconcileTimeout)'
test-owns: TEST_FLAGS := -run '^Test(ManagerOwns|ManagerMatchEveryOwner|OwnerVersion|ClientOwner)'
test-manager: TEST_FLAGS := -run '^TestManager'
test-warmup: TEST_FLAGS := -run '^Test(ManagerElectionWarmup|ControllerElection)'
test-warmup: test-go test-unit test-blood
.PHONY: test-fake-election
test-fake-election: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "fake election"
	go test -C test -tags=fakeelection -count=1 -v -run '^TestFakeElection' ./reference

test-election: TEST_FLAGS := -run '^Test(ManagerElection|LeaderElection|ControllerElection)'
test-observability: TEST_FLAGS := -run '^Test(Manager(Observability|EventSeries|EventBatch|APIWarnings)|ControllerRuntimeMetrics|WorkqueueMetrics|ConcurrentQueueMetrics|ConcurrentPriorityMetrics|WebhookMetrics|CertWatcherMetrics|LeaderElectionMetrics|ConsistencyMetrics|RESTClientMetrics|RESTClientHistograms|APIRateMetrics|APIRequestRetries|APIWatchRetries)'
test-metrics: TEST_FLAGS := -run '^Test(ProcessMetrics|ControllerRuntimeMetrics|WorkqueueMetrics|ConcurrentQueueMetrics|ConcurrentPriorityMetrics|WebhookMetrics|CertWatcherMetrics|LeaderElectionMetrics|MetricsTLS|MetricsAuthFilter|MetricsExtraHandlers|ConsistencyMetrics|RESTClientMetrics|RESTClientHistograms|APIRateMetrics|APIRequestRetries|APIWatchRetries)'
test-workqueue-metrics: TEST_FLAGS := -run '^Test(WorkqueueMetrics|ConcurrentQueueMetrics|ConcurrentPriorityMetrics)'
test-metrics test-workqueue-metrics test-webhook-metrics test-leader-metrics: test-go test-unit test-blood
test-manager test-election test-observability test-owns test-results test-informers test-reader test-dynamic: test-go test-unit test-blood
	go test -C test -tags=parity -count=1 -v $(TEST_FLAGS) ./integration

test-reconcile: TEST_FLAGS := -run '^TestReconcile'
test-reconcile: test-go test-unit test-blood

test-client: TEST_FLAGS := -run '^Test(Client|APIRate|APIRequestRetries|APIWatchRetries)'
test-client: test-go test-blood

test-watch: TEST_FLAGS := -run '^TestMirror$$/watch|^TestWatchRecovery$$|^TestAPIWatchRetries$$'
test-watch: test-go test-blood
	go test -C test -tags=offline -count=1 -v -run '^TestWatchInterceptor$$' ./integration
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "watch interceptor"

test-queue: TEST_FLAGS := -run 'TestMirror/queue|TestManagerQueueDriver|TestConcurrentQueue|TestConcurrentPriorityQueue|TestRequeuePriority|TestTypedConcurrentPriority|TestSnapshotQueue'
test-queue: test-go test-unit test-blood

test-cache: TEST_FLAGS := -run 'TestMirror/cache|TestManager(NamespaceTransform|WatchBookmarks)'
test-cache: test-go test-unit test-blood

test-application-metrics: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "application metrics"
	go test -C test -tags=offline -count=1 -v -run '^TestApplicationMetrics$$' ./integration

test-provided-logs: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "provided logs"
	go test -C test -tags=offline -count=1 -v -run '^TestProvidedLogs$$' ./integration

test-provided-watch: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "provided watch"
	go test -C test -tags=offline -count=1 -v -run '^TestProvidedWatch$$' ./integration

test-queue-drivers: bloodclient
	go test -C test -tags=typedqueue -count=1 -v -run '^TestConcurrentWorkqueue$$' ./integration
	cd pkg/workqueue && BLOOD_NO_VERDICT_CACHE=1 ../../.tools/blood/blood test -k "concurrent queue" -k "concurrent priority" -k "concurrent registration"
	go test -C test -tags=offline -count=1 -v -run '^Test(ObjectQueue|ObjectDelays|TypedQueueDriver|PrimaryQueueDriver|ConcurrentDriver|ConcurrentPriorityOracle|TypedConcurrentPriorityOracle|RequeuePriorityOracle)$$' ./integration
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "typed queue driver" -k "concurrent typed workers" -k "concurrent typed priority" -k "typed result priority" -k "requeue priority" -k "primary concurrent queue" -k "snapshot queue" -k "concurrent resync" -k "concurrent priority" -k "request queue registration" -k "controller builder queue rollback"
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "object queue" -k "object delays" -k "object queue driver"

test-typed-queue: test-queue-drivers
	go test -C test -tags=typedqueue -count=1 -v -run '^Test(DefaultRequeuePriority|RequeuePriorityScope|Typed((Controller|Queue)Library|ConcurrentQueue.*|ConcurrentPriority.*|ResultPriority.*)|PrimaryConcurrent.*|ConcurrentQueueResync|ConcurrentPriority.*)$$' ./reference

test-example-queues: reference controller-lab requests stream
	python3 scripts/test-contract.py --examples

test-stream: stream
	go test -C test -tags=stream -count=1 -v ./integration

test-typed-create: bloodclient
	go test -C test -tags=typedcreate -count=1 -v -run '^TestTypedCreateLibrary$$' ./reference

test-typed-merge: bloodclient
	go test -C test -tags=typedmerge -count=1 -v -run '^TestTypedMergeLibrary$$' ./reference

test-fake: bloodclient
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test -k "fake" -k "custom tracker"
	go test -C test -tags=offline -count=1 -v ./integration

test-offline: setup-blood
	cd examples/greeting && BLOOD_OFFLINE=1 BLOOD_NO_VERDICT_CACHE=1 ../../.tools/blood/blood test -k "offline"

test-unit: setup-blood
	cd pkg && BLOOD_NO_VERDICT_CACHE=1 ../.tools/blood/blood test

test-race:
	./scripts/test-race.sh $(TEST_FLAGS)

# Refresh every host exercised by the combined integration tags. Running
# go test alone can otherwise pick up binaries from an earlier checkout.
test-integration-race: reference controller-lab podnode greeting standalone webhookcert bloodclient stream
	python3 scripts/test-contract.py --sdk $(SDK_TEST_TAGS) -race
	go test -C test -count=1 -race -v -tags=parity,podnode,greeting,webhookcert,offline,typedqueue,stream ./integration

test-reference: reference
	go test -C test -count=1 -v ./reference

test-contract: reference controller-lab
	python3 scripts/test-contract.py $(TEST_FLAGS)

test-go: test-reference
	CONTROLLER="$(CURDIR)/.build/reference" go test -C test -count=1 -v $(TEST_FLAGS) ./conformance

test-blood: controller-lab
	CONTROLLER="$(CURDIR)/.build/controller-lab" go test -C test -count=1 -v $(TEST_FLAGS) ./conformance

reference:
	mkdir -p .build
	go build -C test -o ../.build/reference ./reference

stream: setup-blood
	mkdir -p .build
	cd examples/stream && ../../.tools/blood/blood build -o ../../.build/stream

podnode: setup-blood
	mkdir -p .build
	cd examples/podnode && ../../.tools/blood/blood build -o ../../.build/podnode

images: setup-blood
	./scripts/build-operator-image.sh

test-images: images
	go test -C test -count=1 -tags=images -v ./integration

bloodclient: setup-blood
	mkdir -p .build
	cd test/bloodclient && ../../.tools/blood/blood build -o ../../.build/bloodclient

crdgen: setup-blood
	mkdir -p .build
	cd cmd/crdgen && ../../.tools/blood/blood build -o ../../.build/crdgen

.PHONY: blood-envtest nativeclient test-native-envtest
blood-envtest: setup-blood
	mkdir -p .build
	cd cmd/blood-envtest && ../../.tools/blood/blood build -o ../../.build/blood-envtest

nativeclient: setup-blood
	mkdir -p .build
	cd test/nativeclient && ../../.tools/blood/blood build -o ../../.build/nativeclient

# A local operator smoke test that uses only Blood and the control-plane assets.
test-live-blood: setup-envtest blood-envtest nativeclient
	@set -e; root=$$(pwd -P); \
		tmp=$$(mktemp -d "$$root/.build/lab.XXXXXX"); \
		trap 'rmdir "$$tmp"' EXIT; \
		"$$root/.build/blood-envtest" "$$root/.tools/envtest-1.37.0" \
			"$$tmp/run" "$$root/.build/nativeclient" --timeout-ms=30000 \
			--user=writer,operators,team-a --user=reader; \
		test ! -e "$$tmp/run"; \
		echo "Blood operator and CRD checks passed"

test-native-envtest: setup-envtest blood-envtest nativeclient
	cd cmd/blood-envtest && BLOOD_NO_VERDICT_CACHE=1 ../../.tools/blood/blood test -k "envtest"
	cd pkg/envtest && BLOOD_NO_VERDICT_CACHE=1 ../../.tools/blood/blood test -k "native fixture"
	go test -C test -tags=bloodenvtest -count=1 -timeout=5m -v ./integration

webhookcert: setup-blood
	mkdir -p .build
	cd cmd/webhookcert && ../../.tools/blood/blood build -o ../../.build/webhookcert

test-crdgen: crdgen
	cd cmd/crdgen && BLOOD_NO_VERDICT_CACHE=1 ../../.tools/blood/blood test -k "crdgen"
	./scripts/test-crdgen.sh
	cd test/bloodclient && BLOOD_NO_VERDICT_CACHE=1 ../../.tools/blood/blood test -k "generated apply"

greeting: setup-blood
	mkdir -p .build
	cd examples/greeting && ../../.tools/blood/blood build -o ../../.build/greeting

rollout: setup-blood
	mkdir -p .build
	cd examples/rollout && ../../.tools/blood/blood build -o ../../.build/rollout

requests: setup-blood
	mkdir -p .build
	cd examples/requests && ../../.tools/blood/blood build -o ../../.build/requests

controller-lab: setup-blood
	mkdir -p .build
	cd cmd/controller-lab && ../../.tools/blood/blood build -o ../../.build/controller-lab

setup-blood:
	./scripts/setup-blood.sh
	./scripts/setup-packages.sh
	./scripts/setup-client-tls.sh
