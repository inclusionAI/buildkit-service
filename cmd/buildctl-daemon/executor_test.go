package main

import (
	"archive/zip"
	"buildctl-batch/internal/livelimits"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"buildctl-batch/compat"
	"buildctl-batch/internal/durable"
	buildkit "github.com/moby/buildkit/client"
)

// Embed the unused queue methods; these tests exercise the path after a successful claim.
type attemptTestStore struct {
	executorStore
	heartbeat    chan error
	started      chan string
	stages       []string
	completedOCI bool
	outcome      durable.ExecutionOutcome
	failure      *durable.BuildFailureInfo
	seq          int64
	routed       []string
	routeErr     error
	observe      func(context.Context, *durable.ExecutionLease, string, string) error
}

func (s *attemptTestStore) UpdateRoutedTarget(_ context.Context, _ *durable.ExecutionLease, target string) error {
	if s.routeErr != nil {
		return s.routeErr
	}
	s.routed = append(s.routed, target)
	return nil
}

func (s *attemptTestStore) RenewExecution(ctx context.Context, _ *durable.ExecutionLease, _ time.Duration) error {
	select {
	case err := <-s.heartbeat:
		return err
	default:
		return ctx.Err()
	}
}
func (s *attemptTestStore) StartSolve(_ context.Context, _ *durable.ExecutionLease, stage string) error {
	s.stages = append(s.stages, stage)
	s.started <- stage
	return nil
}
func (s *attemptTestStore) ObserveExecutionSolve(ctx context.Context, l *durable.ExecutionLease, stage, fingerprint string) error {
	return s.observe(ctx, l, stage, fingerprint)
}
func (s *attemptTestStore) CompleteExecutionOCI(context.Context, *durable.ExecutionLease) error {
	s.completedOCI = true
	return nil
}
func (s *attemptTestStore) FinishExecutionWithFailure(_ context.Context, _ *durable.ExecutionLease, out durable.ExecutionOutcome, _ string, _ time.Duration, info *durable.BuildFailureInfo) error {
	s.outcome, s.failure = out, info
	return nil
}
func (s *attemptTestStore) FinishExecutionLog(context.Context, *durable.ExecutionLease, bool) error {
	return nil
}
func (s *attemptTestStore) ReserveExecutionLog(_ context.Context, _ *durable.ExecutionLease, seq int64) (string, error) {
	if seq != s.seq {
		return "", errors.New("out-of-order reservation")
	}
	return fmt.Sprintf("log-%d", seq), nil
}
func (s *attemptTestStore) AppendExecutionLog(_ context.Context, _ *durable.ExecutionLease, seq int64, ref durable.FileRef) error {
	if seq != s.seq || ref.Key != fmt.Sprintf("log-%d", seq) {
		return errors.New("out-of-order append")
	}
	s.seq++
	return nil
}

type attemptTestRunner struct {
	*fakeRunner
	probeErr error
	progress bool
}

func (r *attemptTestRunner) probeWorker(context.Context, string) (string, error) {
	return "worker-fingerprint", r.probeErr
}
func (r *attemptTestRunner) Build(ctx context.Context, req buildRunRequest, log io.Writer) (map[string]string, error) {
	if r.progress {
		req.OnWorkerProgress()
	}
	return r.fakeRunner.Build(ctx, req, log)
}

type attemptTestFiles struct{ fixtureInputStore }

func (f attemptTestFiles) PutLogChunk(_ context.Context, key string, r io.Reader, n int64) (durable.FileRef, error) {
	size, err := io.Copy(io.Discard, r)
	if err == nil && (size != n || size > executorLogChunk) {
		err = errors.New("invalid log chunk")
	}
	return durable.FileRef{Key: key, Bytes: size}, err
}
func newAttemptFixture(t *testing.T) (*buildExecutor, *durable.ExecutionLease, *attemptTestStore, *fakeRunner) {
	t.Helper()
	root := t.TempDir()
	lock, err := openExecutorSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lock.Close() })
	zip := compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\n"})
	store := &attemptTestStore{started: make(chan string, 2), heartbeat: make(chan error, 1)}
	runner := &fakeRunner{}
	x := &buildExecutor{cfg: config{WorkDir: root, InputBudget: 8 << 20, Executor: executorConfig{ttl: 120 * time.Millisecond, poll: 20 * time.Millisecond}}, store: store, files: attemptTestFiles{fixtureInputStore{archive: zip}}, runner: &attemptTestRunner{fakeRunner: runner}}
	x.logs = newExecutorLogs(4, store)
	t.Cleanup(x.logs.shutdown)
	l := &durable.ExecutionLease{Generation: 1, Owner: "owner1", Worker: durable.ExecutorWorker{UID: "pod1", Addr: "tcp://127.0.0.1:9094"}, Build: &durable.BuildRecord{ID: "b1", Image: "reg.test/a:t", ImageType: imageTypeOCI, FileBytes: int64(len(zip)), SHA256: fmt.Sprintf("%x", sha256.Sum256(zip)), DeadlineAt: time.Now().Add(3 * time.Second), Options: []byte(`{"target":"test-stage","no_cache":true,"build_args":{"KEY":"v"}}`)}}
	return x, l, store, runner
}
func TestExecutorDeadlineCancelAndLeaseLoss(t *testing.T) {
	for _, action := range []string{"deadline", "cancel", "cancel push", "lease lost", "process stop"} {
		t.Run(action, func(t *testing.T) {
			x, l, store, runner := newAttemptFixture(t)
			if action == "cancel push" {
				l.Build.Push = true
				x.publication = &registryImageChecker{}
				x.cfg.Executor.repository = "reg.test/a"
				x.cfg.Executor.tagPrefix = "t"
			}
			runner.block = make(chan struct{})
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			l.Build.DeadlineAt = time.Now().Add(2 * time.Second)
			if action == "deadline" {
				l.Build.DeadlineAt = time.Now().Add(250 * time.Millisecond)
			}
			done := make(chan error, 1)
			go func() { done <- x.execute(ctx, l, func() {}) }()
			select {
			case <-store.started:
			case <-time.After(time.Second):
				t.Fatal("solve never started")
			}
			switch action {
			case "cancel", "cancel push":
				store.heartbeat <- durable.ErrExecutionCanceled
			case "lease lost":
				store.heartbeat <- durable.ErrLeaseLost
			case "process stop":
				stop()
			}
			select {
			case err := <-done:
				switch action {
				case "process stop":
					if !errors.Is(err, context.Canceled) || store.outcome != "" {
						t.Fatalf("shutdown err=%v outcome=%s", err, store.outcome)
					}
				case "lease lost":
					if !errors.Is(err, durable.ErrLeaseLost) || store.outcome != "" {
						t.Fatalf("fence err=%v outcome=%s", err, store.outcome)
					}
				default:
					if err != nil || store.outcome != durable.ExecutionUncertain {
						t.Fatalf("worker not confirmed stopped: err=%v outcome=%s", err, store.outcome)
					}
				}
			case <-time.After(time.Second):
				t.Fatal("blocked Solve did not observe cancellation")
			}
			if x.budget.held != 0 {
				t.Fatalf("spool leak: %d", x.budget.held)
			}
		})
	}
}
func TestExecutorProcessExitUsesStageRetryBudget(t *testing.T) {
	for _, tt := range []struct {
		code string
		want durable.ExecutionOutcome
	}{
		{"4294967295", durable.ExecutionRetry},
		{"1", durable.ExecutionFailed},
		{"255", durable.ExecutionFailed},
		{"42949672950", durable.ExecutionFailed},
	} {
		t.Run(tt.code, func(t *testing.T) {
			x, l, store, runner := newAttemptFixture(t)
			l.Build.Push = true
			x.publication = &registryImageChecker{}
			x.cfg.Executor.repository = "reg.test/a"
			x.cfg.Executor.tagPrefix = "owned-"
			l.Build.Image = "reg.test/a:owned-task"
			runner.err = fmt.Errorf(`failed to solve: process "/bin/sh -c command" did not complete successfully: exit code: %s`, tt.code)
			if err := x.execute(context.Background(), l, func() {}); err != nil {
				t.Fatal(err)
			}
			if store.outcome != tt.want {
				t.Fatalf("outcome = %s, want %s", store.outcome, tt.want)
			}
		})
	}
}

func TestExecutorBothAndResume(t *testing.T) {
	for _, completed := range []bool{false, true} {
		x, l, s, runner := newAttemptFixture(t)
		l.CompletedOCI = completed
		l.Build.ImageType = imageTypeBoth
		if err := x.execute(context.Background(), l, func() {}); err != nil {
			t.Fatal(err)
		}
		stages := strings.Join(s.stages, ",")
		if completed && stages != "nydus" || !completed && (stages != "oci,nydus" || !s.completedOCI) {
			t.Fatalf("completed=%v stages=%v", completed, s.stages)
		}
		if s.outcome != durable.ExecutionSucceeded {
			t.Fatalf("outcome %v", s.outcome)
		}
		for _, req := range runner.snapshot() {
			if req.Push || req.SolveRef != l.SolveRef(req.Format) || req.Target != "test-stage" || !req.NoCache || req.BuildArgs["KEY"] != "v" {
				t.Fatalf("solve contract %+v", req)
			}
		}
	}
}
func TestExecutorRecoverableInputConsumesNoSolve(t *testing.T) {
	x, l, s, _ := newAttemptFixture(t)
	x.files = attemptTestFiles{fixtureInputStore{err: durable.ErrNoShard}}
	if err := x.execute(context.Background(), l, func() {}); err != nil || s.outcome != durable.ExecutionInputWait || len(s.stages) != 0 {
		t.Fatalf("err=%v outcome=%v stages=%v", err, s.outcome, s.stages)
	}
}

type drainTestStore struct {
	*attemptTestStore
	lease  *durable.ExecutionLease
	claims int
}

func (s *drainTestStore) PeekExecution(context.Context, string, bool) (*durable.BuildRecord, error) {
	return s.lease.Build, nil
}
func (s *drainTestStore) ClaimExecution(context.Context, string, string, string, string, []string, time.Duration) (*durable.ExecutionLease, error) {
	s.claims++
	return s.lease, nil
}
func (s *drainTestStore) ReapExecutions(context.Context, string, int) (int, error) { return 0, nil }
func TestExecutorGracefulDrain(t *testing.T) {
	for _, finish := range []bool{true, false} {
		t.Run(fmt.Sprintf("finish_%t", finish), func(t *testing.T) {
			x, l, s, r := newAttemptFixture(t)
			r.block = make(chan struct{})
			db := &drainTestStore{attemptTestStore: s, lease: l}
			x.store = db
			x.workerIDs = map[string]string{l.Worker.Addr: l.Worker.UID}
			x.pool = newAddrPool([]*buildkitAddr{{addr: l.Worker.Addr}}, 1)
			x.cfg.Executor.concurrency = 1
			x.executionSlots = livelimits.New(x.cfg.Executor.concurrency)
			x.cfg.Executor.drain = 180 * time.Millisecond
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			done := make(chan struct{})
			go func() { x.serve(ctx); close(done) }()
			select {
			case <-s.started:
			case <-time.After(time.Second):
				t.Fatal("no started solve")
			}
			stop()
			select {
			case <-done:
				t.Fatal("attempt aborted before drain timeout")
			case <-time.After(75 * time.Millisecond):
			}
			if finish {
				close(r.block)
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("executor did not drain within bound")
			}
			if db.claims != 1 || (finish && s.outcome != durable.ExecutionSucceeded) || (!finish && s.outcome != "") {
				t.Fatalf("finish=%v claims=%d outcome=%s", finish, db.claims, s.outcome)
			}
		})
	}
}
func TestExecutorUnavailableWorkerConsumesNoSolve(t *testing.T) {
	x, l, s, runner := newAttemptFixture(t)
	x.runner = &attemptTestRunner{fakeRunner: runner, probeErr: errors.New("worker offline")}
	if err := x.execute(context.Background(), l, func() {}); err != nil || s.outcome != durable.ExecutionInputWait || len(s.stages) != 0 || len(runner.snapshot()) != 0 {
		t.Fatalf("err=%v outcome=%s stages=%v", err, s.outcome, s.stages)
	}
}
func TestExecutorLogSegmentsBounded(t *testing.T) {
	x, l, s, _ := newAttemptFixture(t)
	w := x.logs.start(x.files, l)
	p := strings.Repeat("x", executorLogChunk*2+5)
	if n, err := io.WriteString(w, p); err != nil || n != len(p) {
		t.Fatalf("n=%d err=%v", n, err)
	}
	w.close()
	x.logs.wg.Wait()
	if s.seq != 3 {
		t.Fatalf("segments=%d", s.seq)
	}
}

func TestExecutorObservesOnlyWorkerProgress(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame *buildkit.SolveStatus
		want  int
	}{
		{"empty", &buildkit.SolveStatus{}, 0},
		{"warning", &buildkit.SolveStatus{Warnings: []*buildkit.VertexWarning{{Level: 1}}}, 0},
		{"vertex", &buildkit.SolveStatus{Vertexes: []*buildkit.Vertex{{Name: "COPY"}}}, 1},
		{"status", &buildkit.SolveStatus{Statuses: []*buildkit.VertexStatus{{ID: "fetch"}}}, 1},
		{"log", &buildkit.SolveStatus{Logs: []*buildkit.VertexLog{{Data: []byte("running")}}}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch := make(chan *buildkit.SolveStatus, 3)
			ch <- nil
			ch <- tc.frame
			ch <- tc.frame
			close(ch)
			calls := 0
			writeSolveStatus(io.Discard, ch, func() { calls++ })
			if calls != tc.want {
				t.Fatalf("calls=%d want=%d", calls, tc.want)
			}
		})
	}
}
func TestExecutorWorkerProgressPersistsWithRetry(t *testing.T) {
	x, l, s, r := newAttemptFixture(t)
	r.block = make(chan struct{})
	x.runner = &attemptTestRunner{fakeRunner: r, progress: true}
	calls := 0
	s.observe = func(ctx context.Context, got *durable.ExecutionLease, stage, fingerprint string) error {
		if got != l || stage != "oci" || fingerprint != "worker-fingerprint" {
			t.Errorf("invalid worker evidence lease=%p stage=%q fingerprint=%q", got, stage, fingerprint)
		}
		calls++
		if calls == 1 {
			return errors.New("temporary storage failure")
		}
		close(r.block)
		return nil
	}
	if err := x.execute(context.Background(), l, func() {}); err != nil || s.outcome != durable.ExecutionSucceeded || calls != 2 {
		t.Fatalf("err=%v outcome=%v calls=%d", err, s.outcome, calls)
	}
}
func TestExecutorMissingProgressEvidenceDoesNotChangeSolve(t *testing.T) {
	for _, progress := range []bool{false, true} {
		x, l, s, r := newAttemptFixture(t)
		x.runner = &attemptTestRunner{fakeRunner: r, progress: progress}
		calls := 0
		s.observe = func(context.Context, *durable.ExecutionLease, string, string) error {
			calls++
			return errors.New("offline")
		}
		if err := x.execute(context.Background(), l, func() {}); err != nil || s.outcome != durable.ExecutionSucceeded || (progress && calls != 1) || (!progress && calls != 0) {
			t.Fatalf("progress=%v err=%v outcome=%s calls=%d", progress, err, s.outcome, calls)
		}
	}
}

type blockedLogStore struct {
	executorLogStore
	writing chan struct{}
	release chan struct{}
	result  chan bool
	once    sync.Once
}

func (s *blockedLogStore) ReserveExecutionLog(ctx context.Context, l *durable.ExecutionLease, seq int64) (string, error) {
	s.once.Do(func() { close(s.writing) })
	select {
	case <-s.release:
		return s.executorLogStore.ReserveExecutionLog(ctx, l, seq)
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (s *blockedLogStore) FinishExecutionLog(ctx context.Context, l *durable.ExecutionLease, complete bool) error {
	err := s.executorLogStore.FinishExecutionLog(ctx, l, complete)
	s.result <- complete
	return err
}

type noisyRunner struct {
	*attemptTestRunner
	writing  <-chan struct{}
	overflow bool
}

func (r *noisyRunner) Build(ctx context.Context, req buildRunRequest, log io.Writer) (map[string]string, error) {
	data := bytes.Repeat([]byte("x"), executorLogChunk)
	// Force a shard operation while the Solve is still active.
	for range 2 {
		_, _ = log.Write(data)
	}
	select {
	case <-r.writing:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if r.overflow {
		for range 160 {
			_, _ = log.Write(data)
		}
	}
	return r.attemptTestRunner.Build(ctx, req, log)
}

func TestExecutorFinishesWhileLogStorageBlocked(t *testing.T) {
	for _, overflow := range []bool{false, true} {
		t.Run(fmt.Sprintf("overflow_%t", overflow), func(t *testing.T) {
			x, l, store, _ := newAttemptFixture(t)
			gate := &blockedLogStore{executorLogStore: store, writing: make(chan struct{}), release: make(chan struct{}), result: make(chan bool, 1)}
			x.logs.store = gate
			x.runner = &noisyRunner{x.runner.(*attemptTestRunner), gate.writing, overflow}
			done := make(chan error, 1)
			go func() { done <- x.execute(context.Background(), l, func() {}) }()
			select {
			case err := <-done:
				if err != nil || store.outcome != durable.ExecutionSucceeded {
					t.Fatalf("outcome %v, err %v", store.outcome, err)
				}
			case <-time.After(2 * time.Second):
				close(gate.release)
				t.Fatal("build waited for log storage")
			}
			close(gate.release)
			select {
			case complete := <-gate.result:
				if complete == overflow {
					t.Fatalf("complete=%v overflow=%v", complete, overflow)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("log writer did not drain")
			}
		})
	}
}

func TestWorkerExportEvidenceFromStatus(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name, detail string
		end          *time.Time
		want         string
	}{
		{"exporting to image", "failed to fetch oauth token: TLS handshake timeout", &now, durable.ExportRegistryAuthTLS},
		{"exporting to image", "registry rejected push", &now, durable.ExportFailed},
		{"exporting to image", "unexpected status from HEAD request: 502 Bad Gateway", &now, durable.ExportRegistryGateway},
		{"exporting to image", "failed to push: status code: 502", &now, durable.ExportRegistryGateway},
		{"exporting to image", "registry:502/path/to/image: denied", &now, durable.ExportFailed},
		{"RUN app", "502 Bad Gateway", &now, ""},
		{"exporting to image", "502 Bad Gateway", nil, ""},
		{"exporting to image", "failed to fetch oauth token: TLS handshake timeout", nil, ""},
		{"RUN something", "registry failure", &now, ""},
		{"exporting to image", "", &now, ""},
	} {
		ch := make(chan *buildkit.SolveStatus, 1)
		ch <- &buildkit.SolveStatus{Vertexes: []*buildkit.Vertex{{Name: tc.name, Completed: tc.end, Error: tc.detail}}}
		close(ch)
		if got := writeSolveStatus(io.Discard, ch, nil); got != tc.want {
			t.Fatalf("name=%s ended=%v got=%q want=%q", tc.name, tc.end != nil, got, tc.want)
		}
	}
}

type exportEvidenceStore struct {
	*attemptTestStore
	stage, worker, kind string
}

func (s *exportEvidenceStore) RecordExportFailure(_ context.Context, _ *durable.ExecutionLease, stage, worker, kind string, info *durable.BuildFailureInfo) error {
	s.stage, s.worker, s.kind, s.failure = stage, worker, kind, info
	return nil
}
func TestPushRecordsWorkerFailureButLeavesDroppedReplyUncertain(t *testing.T) {
	for _, observed := range []bool{true, false} {
		x, l, base, runner := newAttemptFixture(t)
		store := &exportEvidenceStore{attemptTestStore: base}
		x.store = store
		x.publication = &registryImageChecker{}
		x.cfg.Executor.repository = "reg.test/a"
		x.cfg.Executor.tagPrefix = "t"
		l.Build.Push = true
		cause := io.ErrUnexpectedEOF
		runner.err = cause
		if observed {
			runner.err = &workerExportFailure{cause, durable.ExportRegistryAuthTLS}
		}
		err := x.execute(t.Context(), l, func() {})
		if !errors.Is(err, cause) || base.outcome != "" {
			t.Fatal(err, base.outcome)
		}
		if observed && (store.kind != durable.ExportRegistryAuthTLS || store.stage != "oci" || store.worker == "") {
			t.Fatal("missing export evidence", store)
		}
		if !observed && store.kind != "" {
			t.Fatal("dropped reply falsely classified", store.kind)
		}
	}
}

func TestOwnerRetriesConfirmedExportFailureWhenPrivateTagIsAbsent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	for _, tc := range []struct {
		name  string
		cause error
		kind  string
		want  durable.ExecutionOutcome
		code  string
	}{
		{"EOF", io.ErrUnexpectedEOF, durable.ExportFailed, durable.ExecutionRetry, ""},
		{"forbidden", errors.New("failed to push: https://registry.example.test/v2/team/app?sig=private-query: 403 Forbidden"), durable.ExportFailed, durable.ExecutionRetry, "acr_http_403"},
		{"gateway", io.ErrClosedPipe, durable.ExportRegistryGateway, durable.ExecutionRegistryWait, "acr_http_502"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x, l, base, runner := newAttemptFixture(t)
			x.publication = newTestRegistryImageChecker(host, time.Second, t.TempDir())
			x.cfg.Executor.repository = host + "/pilot"
			x.cfg.Executor.tagPrefix = "test-"
			l.Build.Image = x.cfg.Executor.repository + ":test-image"
			l.Build.Push = true
			runner.err = &workerExportFailure{tc.cause, tc.kind}
			if err := x.execute(t.Context(), l, func() {}); err != nil || base.outcome != tc.want {
				t.Fatal("expected fenced retry without background recovery", err, base.outcome)
			}
			if tc.code != "" && (base.failure == nil || base.failure.Code != tc.code || base.failure.Phase != "push" || !base.failure.RegistryError) {
				t.Fatalf("lost exporter classification: %+v", base.failure)
			}
		})
	}
}

type blockedPeekStore struct {
	executorStore
	calls chan struct{}
}

func (s *blockedPeekStore) PeekExecution(ctx context.Context, _ string, _ bool) (*durable.BuildRecord, error) {
	s.calls <- struct{}{}
	<-ctx.Done()
	return nil, ctx.Err()
}
func (s *blockedPeekStore) ReapExecutions(context.Context, string, int) (int, error) { return 0, nil }

func TestIdleExecutorPollsOnceRegardlessOfCapacity(t *testing.T) {
	store := &blockedPeekStore{calls: make(chan struct{}, 32)}
	x := &buildExecutor{store: store}
	x.cfg.Executor.concurrency = cap(store.calls)
	x.executionSlots = livelimits.New(x.cfg.Executor.concurrency)
	x.cfg.Executor.poll = time.Second
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); x.serve(ctx) }()
	select {
	case <-store.calls:
	case <-time.After(time.Second):
		t.Fatal("dispatcher did not poll")
	}
	select {
	case <-store.calls:
		t.Fatal("idle capacity started a second concurrent database poll")
	case <-time.After(75 * time.Millisecond):
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("dispatcher failed to stop")
	}
}

func TestExecutorReleasesPreparationBeforeSolveCompletes(t *testing.T) {
	x, l, s, runner := newAttemptFixture(t)
	runner.block = make(chan struct{})
	defer close(runner.block)
	prepared := make(chan struct{})
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { done <- x.execute(ctx, l, func() { close(prepared) }) }()
	select {
	case <-s.started:
	case <-time.After(time.Second):
		t.Fatal("Solve did not start")
	}
	select {
	case <-prepared:
	default:
		t.Fatal("active Solve still occupies input preparation capacity")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Solve did not stop")
	}
}

// Retry transient renewal failures within the lease window. Definite lease loss or
// cancellation must still stop execution.
func TestExecutorHeartbeatTransientErrorRetries(t *testing.T) {
	x, l, store, runner := newAttemptFixture(t)
	x.cfg.Executor.ttl = 2 * time.Second // widen the lease horizon beyond scheduling jitter
	runner.block = make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- x.execute(context.Background(), l, func() {}) }()
	select {
	case <-store.started:
	case <-time.After(time.Second):
		t.Fatal("solve never started")
	}
	store.heartbeat <- errors.New("pool exhausted") // transient, not a fencing signal
	select {
	case err := <-done:
		t.Fatalf("transient heartbeat error stopped the build: err=%v outcome=%s", err, store.outcome)
	case <-time.After(800 * time.Millisecond):
	}
	close(runner.block)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("build did not complete after transient heartbeat error")
	}
	if store.outcome != durable.ExecutionSucceeded {
		t.Fatalf("outcome = %s, want Succeeded", store.outcome)
	}
}

// Both entry paths must hash the same extracted context so the executor pins the same registry
// before Solve.
func TestExecutorRoutesRoutedModeFromSourceContext(t *testing.T) {
	x, l, store, runner := newAttemptFixture(t)
	modes, err := parseBuildModes(`{"routed_mode":{"concurrency":1,"routingEnabled":true}}`, "routed_mode", 0)
	if err != nil {
		t.Fatal(err)
	}
	router, err := parseACRRoutingTargets(`["reg-a.test/example","reg-b.test/example"]`)
	if err != nil {
		t.Fatal(err)
	}
	x.modes, x.router = modes, router
	l.Build.Mode = "routed_mode"
	l.Build.Push = false

	// v1 parity: compute the digest exactly as the v1 submission path does
	// (shared extractZip, findBuildContext, sourceContextContentHash) on the
	// same archive bytes and derive the expected rendezvous target from it.
	zipBytes := compat.ZipBytes(map[string]string{"Dockerfile": "FROM alpine\nRUN cat <<EOF > script.sh\necho ok1\nEOF\n"})
	x.files = attemptTestFiles{fixtureInputStore{archive: zipBytes}}
	l.Build.FileBytes = int64(len(zipBytes))
	l.Build.SHA256 = fmt.Sprintf("%x", sha256.Sum256(zipBytes))
	reader, err := zip.NewReader(bytes.NewReader(zipBytes), int64(len(zipBytes)))
	if err != nil {
		t.Fatal(err)
	}
	v1Dir := t.TempDir()
	if err := extractZip(reader, v1Dir); err != nil {
		t.Fatal(err)
	}
	v1Context, err := findBuildContext(v1Dir)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := sourceContextContentHash(v1Context)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := router.Route("reg.test/a:t", strings.TrimPrefix(digest, "source:"))
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- x.execute(context.Background(), l, func() {}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("execute did not finish")
	}
	if len(store.routed) != 1 || store.routed[0] != expected {
		t.Fatalf("persisted routed=%v want [%s]", store.routed, expected)
	}
	if l.Build.RoutedTarget != expected {
		t.Fatalf("lease target=%s want %s", l.Build.RoutedTarget, expected)
	}
	if len(runner.requests) != 1 || runner.requests[0].Image != expected {
		t.Fatalf("solve image=%v want %s", runner.requests, expected)
	}
	if store.outcome != durable.ExecutionSucceeded {
		t.Fatalf("outcome=%s", store.outcome)
	}
}

func TestExecutorUsesConfiguredDefaultForStoredBuild(t *testing.T) {
	modes, err := parseBuildModes("", "former", 0)
	if err != nil {
		t.Fatal(err)
	}
	x := &buildExecutor{modes: modes}
	lease := &durable.ExecutionLease{Build: &durable.BuildRecord{Mode: "former", Image: "registry.example.com/team/app:one"}}
	if route, err := x.routeBuild(t.Context(), lease, nil); err != nil || route != "" {
		t.Fatalf("expected existing non-routed mode to remain unrouted, got %q, %v", route, err)
	}
}

// Recovery must honor an existing target even if routing configuration has changed.
func TestExecutorReusesPersistedRoutedTarget(t *testing.T) {
	x, l, store, runner := newAttemptFixture(t)
	modes, err := parseBuildModes(`{"routed_mode":{"concurrency":1,"routingEnabled":true}}`, "routed_mode", 0)
	if err != nil {
		t.Fatal(err)
	}
	x.modes = modes
	l.Build.Mode = "routed_mode"
	l.Build.Push = false
	l.Build.RoutedTarget = "reg-z.test/example/img:t"
	done := make(chan error, 1)
	go func() { done <- x.execute(context.Background(), l, func() {}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("execute did not finish")
	}
	if len(store.routed) != 0 {
		t.Fatalf("re-routed: %v", store.routed)
	}
	if len(runner.requests) != 1 || runner.requests[0].Image != "reg-z.test/example/img:t" {
		t.Fatalf("solve image=%v", runner.requests)
	}
}

// Worker inventories can be inline JSON or files mounted from a ConfigMap.
func TestExecutorInventoryReadsWorkersFile(t *testing.T) {
	payload := `[{"uid":"pod1","node":"n1","addr":"tcp://10.0.0.1:9094","node_ip":"10.0.0.1","node_limit":2,"worker_limit":1}]`
	dir := t.TempDir()
	file := filepath.Join(dir, "workers.json")
	if err := os.WriteFile(file, []byte(payload), 0o644); err != nil {
		t.Fatal(err)
	}
	pool, ids, err := executorInventory("pool", file, 1)
	if err != nil {
		t.Fatalf("file path inventory: %v", err)
	}
	if len(pool.Workers) != 1 || ids["tcp://10.0.0.1:9094"] != "pod1" {
		t.Fatalf("pool=%v ids=%v", pool.Workers, ids)
	}
	if _, _, err := executorInventory("pool", filepath.Join(dir, "missing.json"), 1); err == nil || !strings.Contains(err.Error(), "read executor workers file") {
		t.Fatalf("missing file err=%v", err)
	}
	if _, _, err := executorInventory("pool", payload, 1); err != nil {
		t.Fatalf("literal inventory: %v", err)
	}
}

// Let recovery retry transient routing writes. Only deterministic configuration errors should
// terminate the job.
func TestExecutorRouteBuildErrorClassification(t *testing.T) {
	modes, err := parseBuildModes(`{"routed_mode":{"concurrency":1,"routingEnabled":true}}`, "routed_mode", 0)
	if err != nil {
		t.Fatal(err)
	}
	router, err := parseACRRoutingTargets(`["reg-a.test/example","reg-b.test/example"]`)
	if err != nil {
		t.Fatal(err)
	}
	x, l, store, _ := newAttemptFixture(t)
	x.modes, x.router = modes, router
	store.routeErr = errors.New("connection refused")
	l.Build.Mode = "routed_mode"
	done := make(chan error, 1)
	go func() { done <- x.execute(context.Background(), l, func() {}) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "connection refused") {
			t.Fatalf("transient route error must propagate: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("execute did not finish")
	}
	if store.outcome != "" {
		t.Fatalf("transient route error must not end the build: outcome=%s", store.outcome)
	}
	if len(store.routed) != 0 {
		t.Fatalf("routed=%v", store.routed)
	}

	x2, l2, store2, _ := newAttemptFixture(t)
	x2.modes = modes
	l2.Build.Mode = "routed_mode"
	done2 := make(chan error, 1)
	go func() { done2 <- x2.execute(context.Background(), l2, func() {}) }()
	select {
	case err := <-done2:
		// A terminal failure returns nil after FinishExecution records the outcome.
		if err != nil {
			t.Fatalf("terminal failure returned unexpectedly: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("execute did not finish")
	}
	if store2.outcome != durable.ExecutionFailed {
		t.Fatalf("config error outcome=%s", store2.outcome)
	}
}

// A pinned target may equal the original image. Equality does not imply that routing is
// pending.
func TestExecutorReusesPinnedTargetEqualToImage(t *testing.T) {
	x, l, store, runner := newAttemptFixture(t)
	modes, err := parseBuildModes(`{"routed_mode":{"concurrency":1,"routingEnabled":true}}`, "routed_mode", 0)
	if err != nil {
		t.Fatal(err)
	}
	x.modes = modes
	l.Build.Mode = "routed_mode"
	l.Build.Push = false
	l.Build.RoutedTarget = l.Build.Image
	done := make(chan error, 1)
	go func() { done <- x.execute(context.Background(), l, func() {}) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("execute: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("execute did not finish")
	}
	if len(store.routed) != 0 {
		t.Fatalf("re-routed: %v", store.routed)
	}
	if len(runner.requests) != 1 || runner.requests[0].Image != l.Build.Image {
		t.Fatalf("solve image=%v", runner.requests)
	}
}

func TestLegacyCompletedOCIResumesAtCheckpointTarget(t *testing.T) {
	x, l, store, _ := newAttemptFixture(t)
	l.Build.Push = true
	l.CompletedOCI = true
	l.OCITarget = "original.test/image:oci-tag"
	got, err := x.routeBuild(t.Context(), l, nil)
	if err != nil || got != l.OCITarget || l.Build.RoutedTarget != got || len(store.routed) != 1 {
		t.Fatalf("route=%q persisted=%v err=%v", got, store.routed, err)
	}
}

func TestRegistryUploadEvidence(t *testing.T) {
	now := time.Now()
	const put = "error: failed commit on ref \"layer-sha256:abc\": unexpected status from PUT request to https://reg.test/v2/a/blobs/uploads/x: 500 Internal Server Error\n"
	const pipe = "image export stage: export default image: failed to copy: io: read/write on closed pipe"
	for _, tc := range []struct {
		name                 string
		other                bool
		data, terminal, want string
	}{
		{"same exporter", false, put, pipe, durable.ExportRegistryInternal},
		{"RUN stderr", true, put, pipe, durable.ExportFailed},
		{"success", false, put, "", ""},
		{"different failure", false, put, "denied", durable.ExportFailed},
		{"no evidence", false, "", pipe, durable.ExportFailed},
		{"timeout", false, strings.Replace(put, "500 Internal Server Error", "504 Gateway Time-out", 1), pipe, durable.ExportRegistryTimeout},
		{"timeout status", false, "", "status code: 504", durable.ExportRegistryTimeout},
		{"timeout plain", false, "", "504 Gateway Timeout", durable.ExportRegistryTimeout},
		{"timeout port", false, "", "registry:504/path denied", durable.ExportFailed},
		{"gateway", false, strings.Replace(put, "500 Internal Server Error", "502 Bad Gateway", 1), pipe, durable.ExportRegistryGateway},
		{"explicit", false, "", put, durable.ExportRegistryInternal},
		{"port", false, "", "registry:500/path denied", durable.ExportFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch := make(chan *buildkit.SolveStatus, 3)
			ch <- &buildkit.SolveStatus{Vertexes: []*buildkit.Vertex{{Name: "exporting to image", Digest: "export"}}}
			log := &buildkit.VertexLog{Vertex: "export", Stream: 2, Data: []byte(tc.data)}
			if tc.other {
				log.Vertex = "run"
			}
			ch <- &buildkit.SolveStatus{Logs: []*buildkit.VertexLog{log}}
			ch <- &buildkit.SolveStatus{Vertexes: []*buildkit.Vertex{{Name: "exporting to image", Digest: "export", Completed: &now, Error: tc.terminal}}}
			close(ch)
			if got := writeSolveStatus(io.Discard, ch, nil); got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
		})
	}
}
