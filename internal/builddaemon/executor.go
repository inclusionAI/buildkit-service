package builddaemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	errdefs "github.com/containerd/errdefs"
	"github.com/inclusionAI/buildkit-service/internal/durable"
	cli "github.com/urfave/cli/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type executorConfig struct {
	enabled, registryFeedback                              bool
	pool, inventory, discovery                             string
	repository, tagPrefix, publisherConfig                 string
	concurrency, publicationConcurrency, exportConcurrency int
	ttl, poll, drain                                       time.Duration
	modesJSON, defaultMode, routingTargetsJSON             string
	healthzAddr                                            string
}

func ExecutorFlags() []cli.Flag {
	return []cli.Flag{
		&cli.BoolFlag{Name: "durable-executor", Usage: "run a leased BuildKit executor instead of an HTTP service"},
		&cli.StringFlag{Name: "executor-publish-repository", Usage: "comma-separated exact repositories allowed for push"},
		&cli.StringFlag{Name: "executor-publish-tag-prefix", Usage: "exclusive final tag prefix within the pilot repository"},
		&cli.BoolFlag{Name: "executor-registry-feedback", Usage: "adapt future push claims to observed registry 502 responses within the configured export ceiling"},
		&cli.IntFlag{Name: "executor-export-concurrency", Value: 96, Usage: "maximum concurrent push-enabled build attempts in this executor; BuildKit exports inside Solve"},
		&cli.IntFlag{Name: "executor-publication-concurrency", Value: 4, Usage: "maximum concurrent final manifest publications per executor, including recovery"},
		&cli.StringFlag{Name: "publication-docker-config", Usage: "Docker config directory for final manifest publication"},
		&cli.StringFlag{Name: "executor-pool", Usage: "shared worker pool identity for all participating executors"},
		&cli.StringFlag{Name: "executor-workers-json", EnvVars: []string{"BUILDCTL_EXECUTOR_WORKERS"}, Usage: "trusted inventory of uid, node, addr, node_limit, worker_limit and optional node_ip"},
		&cli.IntFlag{Name: "executor-concurrency", Value: 1, Usage: "maximum active attempts in this executor process"},
		&cli.StringFlag{Name: "executor-healthz-addr", Usage: "localhost HTTP address for a minimal liveness endpoint; empty disables the listener"},
		&cli.DurationFlag{Name: "executor-lease-ttl", Value: 15 * time.Second, Usage: "lease duration; renewed at one third of this interval"},
		&cli.DurationFlag{Name: "executor-drain-timeout", Value: 20 * time.Second, Usage: "grace for active attempts to finish after SIGTERM before lease recovery"},
		&cli.DurationFlag{Name: "executor-poll", Value: 500 * time.Millisecond, Usage: "queue poll interval"},
	}
}
func ExecutorConfigFromCLI(c *cli.Context) executorConfig {
	cfg := executorConfig{
		enabled: c.Bool("durable-executor"), registryFeedback: c.Bool("executor-registry-feedback"), pool: c.String("executor-pool"),
		inventory: c.String("executor-workers-json"), concurrency: c.Int("executor-concurrency"),
		ttl: c.Duration("executor-lease-ttl"), poll: c.Duration("executor-poll"), drain: c.Duration("executor-drain-timeout"),
		repository: c.String("executor-publish-repository"), tagPrefix: c.String("executor-publish-tag-prefix"),
		exportConcurrency: c.Int("executor-export-concurrency"), publisherConfig: c.String("publication-docker-config"), publicationConcurrency: c.Int("executor-publication-concurrency"),
		modesJSON: c.String("modes-json"), defaultMode: c.String("default-mode"), routingTargetsJSON: c.String("routing-targets-json"),
		healthzAddr: c.String("executor-healthz-addr"),
	}
	// Only use explicitly configured discovery; the legacy daemon service is unrelated to a durable pool.
	if c.IsSet("buildkitd-addr") {
		cfg.discovery = c.String("buildkitd-addr")
	}
	return cfg
}

type executorStore interface {
	PeekExecution(context.Context, string, bool) (*durable.BuildRecord, error)
	ClaimExecution(context.Context, string, string, string, string, []string, time.Duration) (*durable.ExecutionLease, error)
	RenewExecution(context.Context, *durable.ExecutionLease, time.Duration) error
	SealOutput(context.Context, *durable.ExecutionLease, durable.Publication) error
	PublicationForExecution(context.Context, *durable.ExecutionLease) (durable.Publication, error)
	AdvancePublication(context.Context, durable.Publication, bool) (bool, error)
	StartSolve(context.Context, *durable.ExecutionLease, string) error
	UpdateRoutedTarget(context.Context, *durable.ExecutionLease, string) error
	RecordExportFailure(context.Context, *durable.ExecutionLease, string, string, string) error
	ObserveExecutionSolve(context.Context, *durable.ExecutionLease, string, string) error
	CompleteExecutionOCI(context.Context, *durable.ExecutionLease) error
	FinishExecution(context.Context, *durable.ExecutionLease, durable.ExecutionOutcome, string, time.Duration) error
	ReapExecutions(context.Context, string, int) (int, error)
}

type executorFiles interface {
	executorInputStore
	PutLogChunk(context.Context, string, io.Reader, int64) (durable.FileRef, error)
}

type executorRunner interface {
	buildRunner
	probeWorker(context.Context, string) (string, error)
}

func (r *realBuildRunner) probeWorker(ctx context.Context, addr string) (string, error) {
	client, err := r.clientForAddr(ctx, addr)
	if err != nil {
		return "", err
	}
	workers, err := client.ListWorkers(ctx)
	if err != nil {
		return "", err
	}
	return executorWorkerFingerprint(workers)
}

type buildExecutor struct {
	cfg              Config
	owner            string
	store            executorStore
	files            executorFiles
	runner           executorRunner
	budget           diskBudget
	pool             *addrPool
	workerIDs        map[string]string
	logs             *executorLogs
	publication      *registryImageChecker
	publicationSlots chan struct{}
	exportSlots      chan struct{}
	registryWindow   *registryWindow
	modes            *buildModes
	router           *registryTargetRouter
}

func runDurableExecutor(ctx context.Context, cfg Config) error {
	e := cfg.Executor
	if cfg.DurableEntry {
		return errors.New("durable-executor must run separately from the HTTP entry and promotion endpoint")
	}
	if e.pool == "" || cfg.DurableScope == "" || cfg.WorkDir == "" || cfg.InputBudget <= 0 || cfg.MaxConcurrency < 1 || e.concurrency < 1 || e.concurrency > cfg.MaxConcurrency || e.ttl < time.Second || e.drain < 0 || e.poll < 10*time.Millisecond {
		return errors.New("durable-executor requires a scope, pool, positive work budget, local and shared concurrency, lease >= 1s and poll >= 10ms")
	}
	// The same --modes-json as the entry decides which claimed build modes
	// require source-context routing; --routing-targets-json supplies the
	// registries. Parsing here fails the executor startup on configuration drift.
	modes, err := parseBuildModes(e.modesJSON, e.defaultMode, 0)
	if err != nil {
		return err
	}
	router, err := parseRoutingTargets(e.routingTargetsJSON)
	if err != nil {
		return err
	}
	// The executor is the role that routes: a routing-enabled mode without
	// targets must fail the rollout at startup instead of failing builds one
	// by one after extraction.
	if err := requireRoutingTargets(false, modes, router); err != nil {
		return err
	}
	if e.healthzAddr != "" {
		ln, err := net.Listen("tcp", e.healthzAddr)
		if err != nil {
			return fmt.Errorf("executor healthz listener: %w", err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		go func() { _ = http.Serve(ln, mux) }()
		defer ln.Close()
	}
	pool, ids, err := executorInventory(e.pool, e.inventory, cfg.MaxConcurrency)
	if err != nil {
		return err
	}
	lock, err := openExecutorSpool(cfg.WorkDir)
	if err != nil {
		return err
	}
	defer lock.Close()
	startup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	store, files, err := openDurableServices(startup, int32(cfg.DurableDBMaxConns))
	if err != nil {
		return err
	}
	defer store.Close()
	if err = store.RegisterExecutorPool(startup, pool); err != nil {
		return fmt.Errorf("register executor worker pool: %w", err)
	}
	runner, err := newRealBuildRunner(cfg.TLS)
	if err != nil {
		return err
	}
	defer runner.Close()
	owner, err := newTaskID()
	if err != nil {
		return err
	}
	addrPool := newAddrPool(nil, 1)
	x := &buildExecutor{cfg: cfg, owner: owner, store: store, files: files, runner: runner, pool: addrPool, workerIDs: ids, modes: modes, router: router}
	if e.repository != "" {
		if e.publicationConcurrency < 1 {
			return errors.New("executor-publication-concurrency must be positive")
		}
		if e.exportConcurrency < 1 {
			return errors.New("executor-export-concurrency must be positive")
		}
		x.exportSlots = make(chan struct{}, min(e.concurrency, e.exportConcurrency))
		if e.registryFeedback {
			x.registryWindow = newRegistryWindow(cap(x.exportSlots), time.Now())
		}
		x.publicationSlots = make(chan struct{}, e.publicationConcurrency)
		checker, err := newExecutorPublisher(cfg)
		if err != nil {
			return err
		}
		x.publication = checker
		store.EnablePushExecution()
	}
	logStore, err := store.OpenLogStore(startup, executorLogIO)
	if err != nil {
		return err
	}
	defer logStore.Close()
	x.logs = newExecutorLogs(e.concurrency, logStore)
	defer x.logs.shutdown()
	x.refreshWorkers()
	durableDiagnosticf("executor started owner=%s pool=%s scope=%s workers=%d\n", owner, e.pool, cfg.DurableScope, len(addrPool.addresses()))
	reconciled := make(chan struct{})
	go func() { defer close(reconciled); reconcileExecutorSolves(ctx, store, e.pool, runner, e.poll) }()
	var publishWG sync.WaitGroup
	if x.publication != nil {
		// A legacy worker can take six seconds to confirm one completed ref.
		// Keep registry recovery bounded and allow unrelated attempts to progress.
		for range min(4, e.concurrency) {
			publishWG.Add(1)
			go func() {
				defer publishWG.Done()
				x.recoverAttempts(ctx, store, runner)
			}()
		}
	}
	publisherDone := make(chan struct{})
	go func() {
		defer close(publisherDone)
		if x.publication != nil {
			x.publishLoop(ctx, store)
		}
	}()
	x.serve(ctx)
	<-publisherDone
	publishWG.Wait()
	<-reconciled
	return nil
}

func executorInventory(name, raw string, limit int) (durable.ExecutorPool, map[string]string, error) {
	// The chart passes the workers inventory as a ConfigMap-mounted file path;
	// a direct JSON literal keeps the CLI form working for local runs and tests.
	if strings.HasPrefix(raw, "/") {
		data, err := os.ReadFile(raw)
		if err != nil {
			return durable.ExecutorPool{}, nil, fmt.Errorf("read executor workers file: %w", err)
		}
		raw = string(data)
	}
	var entries []struct {
		UID         string `json:"uid"`
		Node        string `json:"node"`
		Addr        string `json:"addr"`
		NodeIP      string `json:"node_ip"`
		NodeLimit   int    `json:"node_limit"`
		WorkerLimit int    `json:"worker_limit"`
	}
	if err := json.Unmarshal([]byte(raw), &entries); err != nil || len(entries) == 0 {
		return durable.ExecutorPool{}, nil, errors.New("executor-workers-json requires a nonempty worker array")
	}
	pool := durable.ExecutorPool{Name: name, Limit: limit}
	ids := map[string]string{}
	for _, v := range entries {
		addr := strings.TrimSpace(v.Addr)
		host, port, err := net.SplitHostPort(strings.TrimPrefix(addr, "tcp://"))
		if err != nil || !strings.HasPrefix(addr, "tcp://") || net.ParseIP(host) == nil || port == "" || ids[addr] != "" || v.UID == "" || v.Node == "" || v.NodeLimit < 1 || v.WorkerLimit < 1 {
			return pool, nil, errors.New("each registered worker requires a unique TCP IP endpoint, stable uid and node, and positive limits")
		}
		ids[addr] = v.UID
		pool.Workers = append(pool.Workers, durable.ExecutorWorker{UID: v.UID, Node: v.Node, NodeIP: v.NodeIP, Addr: addr, NodeLimit: v.NodeLimit, WorkerLimit: v.WorkerLimit})
	}
	return pool, ids, nil
}
func (x *buildExecutor) refreshWorkers() {
	var addrs []*buildkitAddr
	if discovery := x.cfg.Executor.discovery; discovery != "" {
		found, _ := parseBuildkitAddrs(discovery)
		for _, v := range found {
			if x.workerIDs[v.addr] != "" {
				addrs = append(addrs, v)
			}
		}
	} else {
		for addr := range x.workerIDs {
			addrs = append(addrs, &buildkitAddr{addr: addr})
		}
	}
	x.pool.replace(addrs)
}
func (x *buildExecutor) serve(ctx context.Context) {
	// Receiving SIGTERM stops claiming immediately. In-flight attempts keep their leases
	// throughout the grace period; after the deadline recovery belongs to another process.
	running, stopRunning := context.WithCancel(context.WithoutCancel(ctx))
	defer stopRunning()
	drained := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
		case <-drained:
			return
		}
		timer := time.NewTimer(x.cfg.Executor.drain)
		defer timer.Stop()
		select {
		case <-timer.C:
			stopRunning()
		case <-drained:
		}
	}()
	defer close(drained)
	var wg sync.WaitGroup
	if x.cfg.Executor.discovery != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for waitRetryInterval(ctx, defaultAddrRefresh) {
				x.refreshWorkers()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			op, cancel := context.WithTimeout(ctx, 5*time.Second)
			n, err := x.store.ReapExecutions(op, x.cfg.DurableScope, 32)
			cancel()
			if err != nil && ctx.Err() == nil {
				durableDiagnosticf("executor reaper: %v\n", err)
			}
			if n < 32 && !waitRetryInterval(ctx, x.cfg.Executor.poll) {
				return
			}
		}
	}()
	// Pool quota changes already serialize in PostgreSQL. One dispatcher claims work
	// while the attempts it starts run independently up to the local execution limit.
	slots := make(chan struct{}, x.cfg.Executor.concurrency)
	// Stage only a bounded number of input archives on this service node at once.
	// Queued builds waiting for disk I/O do not consume a worker lease.
	preparing := make(chan struct{}, min(x.cfg.Executor.concurrency, 2*runtime.GOMAXPROCS(0)))
	durableDiagnosticf("executor staging parallelism=%d\n", cap(preparing))
dispatch:
	for ctx.Err() == nil {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break dispatch
		}
		select {
		case preparing <- struct{}{}:
		case <-ctx.Done():
			<-slots
			break dispatch
		}
		allowPush := x.exportSlots == nil || len(x.exportSlots) < cap(x.exportSlots)
		if x.registryWindow != nil {
			allowPush = x.registryWindow.permits(len(x.exportSlots), time.Now())
		}
		lease, err := x.claimNext(ctx, allowPush)
		if err != nil {
			<-preparing
			<-slots
			if !errors.Is(err, durable.ErrNoExecution) && ctx.Err() == nil {
				durableDiagnosticf("executor claim: %v\n", err)
			}
			if !waitRetryInterval(ctx, x.cfg.Executor.poll) {
				break
			}
			continue
		}
		usesExportSlot := x.exportSlots != nil && lease.Build.Push
		if usesExportSlot {
			x.exportSlots <- struct{}{}
		} // Only the dispatcher acquires these slots.
		wg.Add(1)
		go func(l *durable.ExecutionLease) {
			defer wg.Done()
			if usesExportSlot {
				defer func() { <-x.exportSlots }()
			}
			defer func() { <-slots }()
			prepared := sync.OnceFunc(func() { <-preparing })
			defer prepared() // Also release on validation or shutdown before staging.
			if err := x.execute(running, l, prepared); err != nil && running.Err() == nil {
				durableDiagnosticf("executor build=%s generation=%d: %v\n", l.Build.ID, l.Generation, err)
			}
		}(lease)
	}
	wg.Wait()
}

func (x *buildExecutor) claimNext(ctx context.Context, allowPush bool) (*durable.ExecutionLease, error) {
	op, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rec, err := x.store.PeekExecution(op, x.cfg.DurableScope, allowPush)
	if err != nil {
		return nil, err
	}
	order := orderedAddrSlots(x.pool.snapshot(), rec.SHA256)
	ids := make([]string, 0, len(order))
	for _, s := range order {
		ids = append(ids, x.workerIDs[s.addr.addr])
	}
	if len(ids) == 0 {
		return nil, durable.ErrNoExecution
	}
	return x.store.ClaimExecution(op, x.cfg.DurableScope, rec.ID, x.owner, x.cfg.Executor.pool, ids, x.cfg.Executor.ttl)
}

type executionResult struct {
	outcome durable.ExecutionOutcome
	err     error
	backoff time.Duration
	// A started Solve without a confirmed worker result continues to occupy physical capacity.
	uncertain bool
	publish   bool // The final checkpoint committed and released the worker lease.
}

func (x *buildExecutor) execute(parent context.Context, l *durable.ExecutionLease, prepared func()) error {
	deadline, stopDeadline := context.WithDeadline(parent, l.Build.DeadlineAt)
	defer stopDeadline()
	ctx, stop := context.WithCancelCause(deadline)
	defer stop(nil)
	// Keep the lease while preparing input, streaming logs, and executing the actual Solve.
	heartbeat, stopHeartbeat := context.WithCancel(ctx)
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		interval := x.cfg.Executor.ttl / 3
		// A transient renewal failure must not kill a healthy build while the
		// lease may still be alive. Keep retrying inside the lease horizon;
		// once it lapses the lease is certainly lost and recovery takes over.
		horizon := time.Now().Add(x.cfg.Executor.ttl)
		for waitRetryInterval(heartbeat, interval) {
			op, cancel := context.WithTimeout(heartbeat, min(interval, 5*time.Second))
			err := x.store.RenewExecution(op, l, x.cfg.Executor.ttl)
			cancel()
			if err == nil {
				horizon = time.Now().Add(x.cfg.Executor.ttl)
				continue
			}
			if heartbeat.Err() != nil {
				return
			}
			// Definitive fencing signals stop immediately; other errors are
			// retried inside the lease horizon so a transient database blip
			// does not kill a healthy build whose lease may still be alive.
			if errors.Is(err, durable.ErrLeaseLost) || errors.Is(err, durable.ErrExecutionCanceled) || time.Now().After(horizon) {
				stop(fmt.Errorf("renew lease: %w", err))
				return
			}
		}
	}()
	logs := x.logs.start(x.files, l)
	r := x.runStages(ctx, l, logs, prepared)
	stopHeartbeat()
	logs.close()
	<-renewed
	if r.publish {
		// A renewal racing with the final checkpoint may observe a released lease.
		// Publication is separately fenced and still respects shutdown and the build deadline.
		return x.publishExecution(deadline, l)
	}
	if parent.Err() != nil {
		return parent.Err()
	} // Another executor recovers this generation.
	if cause := context.Cause(ctx); cause != nil {
		switch {
		case errors.Is(cause, durable.ErrExecutionCanceled), deadline.Err() == context.DeadlineExceeded:
			r.err = cause
			r.outcome = durable.ExecutionCanceled
		default:
			return cause // A failed heartbeat cannot authorize another state transition.
		}
	}
	if r.uncertain {
		r.outcome = durable.ExecutionUncertain
	}
	if r.outcome == "" {
		return r.err
	} // A failed SQL transition can have an ambiguous commit.
	detail := ""
	if r.err != nil {
		detail = r.err.Error()
	}
	op, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return x.store.FinishExecution(op, l, r.outcome, detail, r.backoff)
}

func (x *buildExecutor) runStages(ctx context.Context, l *durable.ExecutionLease, logs *executorLog, prepared func()) executionResult {
	b := l.Build
	if b.Push && x.publication == nil {
		return executionResult{outcome: durable.ExecutionFailed, err: errors.New("executor only accepts push=false")}
	}
	opts := httpBuildOptions{Retry: defaultBuildRetry, RetryInterval: int(defaultRetryInterval / time.Second)}
	if err := json.Unmarshal(b.Options, &opts); err != nil {
		return executionResult{outcome: durable.ExecutionFailed, err: fmt.Errorf("invalid stored build options: %w", err)}
	}
	// Retry duration comes from the frozen options in PostgreSQL.
	const backoff time.Duration = 0
	ref := durable.FileRef{StoreID: b.FileStoreID, Key: b.ObjectKey, Bytes: b.FileBytes, SHA256: b.SHA256}
	input, err := prepareExecutorInput(ctx, x.files, ref, x.cfg.WorkDir, &x.budget, x.cfg.InputBudget)
	prepared()
	if err != nil {
		if errors.Is(err, errExecutorInputUnavailable) {
			return executionResult{outcome: durable.ExecutionInputWait, backoff: max(x.cfg.Executor.poll, time.Second), err: err}
		}
		return executionResult{outcome: durable.ExecutionFailed, err: err}
	}
	defer input.cleanup()
	if _, err := x.routeBuild(ctx, l, input.contextDir); err != nil {
		if errors.Is(err, errRouteConfig) {
			return executionResult{outcome: durable.ExecutionFailed, err: err}
		}
		// Transient routing errors (database blips, lost leases) must not end
		// the build: like a failed Solve start, drop the lease so the reaper
		// re-schedules the build on a fresh generation.
		return executionResult{err: err}
	}
	steps := durableBuildSteps(firstNonEmpty(l.Build.RoutedTarget, b.Image), b.ImageType, b.Push)
	for _, step := range steps {
		if l.CompletedOCI && step.Format == imageTypeOCI && b.ImageType == imageTypeBoth {
			continue
		}
		finalImage := step.Image
		if b.Push {
			attempt, target, err := publicationRefs(step.Image, l.SolveRef(step.Format), x.cfg.Executor.repository, x.cfg.Executor.tagPrefix)
			if err != nil {
				return executionResult{outcome: durable.ExecutionFailed, err: err}
			}
			finalImage = target
			step.Image = attempt
			if step.BaseImage != "" {
				dir, base, err := createNydusFromOCIContext(input.dir, l.OCISource, map[string]string{exporterImageDigestKey: l.OCIDigest})
				if err != nil {
					return executionResult{outcome: durable.ExecutionFailed, err: err}
				}
				step.ContextDir = dir
				step.SourceKey = "buildctl-conversion-v1:" + base
			}
		}
		probe, cancel := context.WithTimeout(ctx, min(x.cfg.Executor.ttl, 5*time.Second))
		fingerprint, probeErr := x.runner.probeWorker(probe, l.Worker.Addr)
		cancel()
		if probeErr != nil {
			return executionResult{outcome: durable.ExecutionInputWait, backoff: max(x.cfg.Executor.poll, time.Second), err: fmt.Errorf("worker probe: %w", probeErr)}
		}
		if err := x.store.StartSolve(ctx, l, step.Format); err != nil {
			return executionResult{err: fmt.Errorf("record %s Solve start: %w", step.Format, err)}
		}
		req := buildRunRequest{ContextDir: input.contextDir, SourceKey: input.sourceKey, BuildkitAddr: l.Worker.Addr, Image: step.Image, Format: step.Format, Push: b.Push, Target: opts.Target, NoCache: opts.NoCache, BuildArgs: opts.BuildArgs, SolveRef: l.SolveRef(step.Format)}
		if step.ContextDir != "" {
			req.ContextDir = step.ContextDir
			req.SourceKey = step.SourceKey
			req.Target = ""
			req.BuildArgs = nil
		}
		var registryEpoch uint64
		if b.Push && x.registryWindow != nil {
			registryEpoch = x.registryWindow.startSolve()
		}
		exporter, err := x.solveWithObservation(ctx, l, req, fingerprint, logs)
		var failure *workerExportFailure
		hasExportFailure := err != nil && b.Push && errors.As(err, &failure)
		if b.Push && x.registryWindow != nil {
			x.registryWindow.observe(registryEpoch, time.Now(), err == nil, hasExportFailure && failure.kind == durable.ExportRegistryGateway)
		}
		if hasExportFailure {
			// The exporter reported its terminal error and Build joined the status
			// stream. Only this generation can write its private attempt tag.
			attempt, checkErr := x.publication.checkAttemptTag(ctx, step.Image)
			switch {
			case errors.Is(checkErr, errdefs.ErrNotFound):
				return executionResult{outcome: durable.ExportRetryOutcome(failure.kind), err: fmt.Errorf("%s export: %s", step.Format, failure.kind)}
			case checkErr == nil:
				// A lost response can coexist with a complete manifest. Verify its
				// format and dependencies through the normal checkpoint below.
				exporter = map[string]string{exporterImageDigestKey: attempt.Digest}
				err = nil
			default:
				if recordErr := x.store.RecordExportFailure(ctx, l, step.Format, fingerprint, failure.kind); recordErr != nil {
					return executionResult{err: recordErr}
				}
				return executionResult{err: err}
			}
		}
		if err != nil {
			// A signed wait status of -1 can arrive as uint32(-1). This is
			// outside the range of process exit codes; use the stage's retry budget.
			if strings.HasSuffix(err.Error(), `" did not complete successfully: exit code: 4294967295`) {
				return executionResult{outcome: durable.ExecutionRetry, backoff: backoff, err: err}
			}
			if isDeterministicBuildError(err) {
				return executionResult{outcome: durable.ExecutionFailed, err: err}
			}
			uncertain := uncertainExecutorSolve(ctx, err, l.Worker.Addr)
			if uncertain && b.Push {
				return executionResult{err: err}
			}
			return executionResult{outcome: durable.ExecutionRetry, backoff: backoff, err: err, uncertain: uncertain}
		}
		if b.Push {
			result, err := x.publication.inspectImage(ctx, step.Image, step.Format, nil)
			expected := exporter[exporterImageDigestKey]
			if err != nil {
				return executionResult{err: err}
			}
			if expected == "" || result.Digest != expected {
				return executionResult{outcome: durable.ExecutionFailed, err: fmt.Errorf("verify %s attempt digest: expected %q, got %q: %v", step.Format, expected, result.Digest, err)}
			}
			out := durable.Publication{Stage: step.Format, Source: step.Image, Target: finalImage, Digest: expected}
			if err = x.store.SealOutput(ctx, l, out); err != nil {
				return executionResult{err: err}
			}
			if b.ImageType == imageTypeBoth && step.Format == imageTypeOCI {
				l.OCISource = step.Image
				l.OCIDigest = expected
				continue
			}
			return executionResult{publish: true}
		}
		if b.ImageType == imageTypeBoth && step.Format == imageTypeOCI {
			if err := x.store.CompleteExecutionOCI(ctx, l); err != nil {
				return executionResult{err: err}
			}
		}
	}
	return executionResult{outcome: durable.ExecutionSucceeded}
}

// errRouteConfig marks routing failures that retrying on a fresh generation
// cannot fix: mode resolution drift or missing routing targets.
var errRouteConfig = errors.New("routed mode configuration error")

// routeBuild pins the push registry for routing-enabled modes. v1 routes at
// submission from the complete source-context SHA-256 of the extracted tree;
// the durable executor derives the same digest from the same tree through the
// shared extractZip and findBuildContext, so identical contexts route
// identically on both architectures. The target persists on the build before
// any Solve, and later claims or recovery reuse it instead of re-routing.
func (x *buildExecutor) routeBuild(ctx context.Context, l *durable.ExecutionLease, contextDir string) (string, error) {
	// Empty means unrouted: the entry never prefills the field, so any pinned
	// value — even one equal to the image — is authoritative and must not be
	// recomputed on later generations.
	if l.Build.RoutedTarget != "" {
		return l.Build.RoutedTarget, nil // An earlier generation already routed this build.
	}
	if x.modes == nil {
		return "", nil // Unconfigured registries (tests only) keep the legacy target.
	}
	_, modeCfg, err := x.modes.resolve(l.Build.Mode)
	if err != nil {
		return "", fmt.Errorf("%w: resolve build mode: %v", errRouteConfig, err)
	}
	if !modeCfg.RoutingEnabled {
		return "", nil
	}
	if x.router == nil {
		return "", fmt.Errorf("%w: mode requires routing but no ACR routing targets are configured", errRouteConfig)
	}
	digest, err := sourceContextContentHash(contextDir)
	if err != nil {
		return "", fmt.Errorf("route build: %w", err)
	}
	target, err := x.router.Route(l.Build.Image, strings.TrimPrefix(digest, "source:"))
	if err != nil {
		return "", fmt.Errorf("%w: route build: %v", errRouteConfig, err)
	}
	if err := x.store.UpdateRoutedTarget(ctx, l, target); err != nil {
		return "", err // Transient database or lease errors stay retryable.
	}
	l.Build.RoutedTarget = target
	return target, nil
}

func (x *buildExecutor) solveWithObservation(ctx context.Context, lease *durable.ExecutionLease, req buildRunRequest, fingerprint string, logs io.Writer) (map[string]string, error) {
	finished := make(chan struct{})
	var observations sync.WaitGroup
	req.OnWorkerProgress = func() {
		observations.Add(1)
		go func() {
			defer observations.Done()
			// The status stream is on the BuildKit client's critical path. Retry separately
			// while the Solve is active. Always attempt the first write, including a fast
			// Solve which returns its last progress record together with its result.
			for {
				op, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
				err := x.store.ObserveExecutionSolve(op, lease, req.Format, fingerprint)
				cancel()
				if err == nil || errors.Is(err, durable.ErrLeaseLost) || errors.Is(err, durable.ErrExecutionCanceled) {
					return
				}
				timer := time.NewTimer(250 * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-finished:
					timer.Stop()
					durableDiagnosticf("executor progress evidence unavailable ref=%s: %v\n", req.SolveRef, err)
					return
				case <-timer.C:
				}
			}
		}()
	}
	exporter, err := x.runner.Build(ctx, req, logs)
	// Build joins the status reader before returning. All callback starts are known.
	close(finished)
	observations.Wait()
	return exporter, err
}

func uncertainExecutorSolve(ctx context.Context, err error, addr string) bool {
	if rpc, ok := status.FromError(err); ok {
		switch rpc.Code() {
		case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable, codes.Unknown, codes.Internal, codes.DataLoss:
			return true
		}
	}
	var networkError net.Error
	return ctx.Err() != nil || errors.As(err, &networkError) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || isRetryableBuildkitAddrError(err, addr)
}
