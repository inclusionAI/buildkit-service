package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func executorBuild(t *testing.T, s *Store, scope, kind string, push bool, retry int) string {
	t.Helper()
	id := newBuildID(t)
	_, c := reservePayload(t, s, mustFleet(t, mustShard(t, "test-files", t.TempDir())), id, []byte("input"))
	c.EntryScope, c.ImageType, c.Push = scope, kind, push
	c.Options = json.RawMessage(fmt.Sprintf(`{"retry":%d,"retry_interval_seconds":0}`, retry))
	if _, err := s.CommitUpload(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	return id
}

func claimExecutor(t *testing.T, s *Store, scope, id, owner string, workers ...string) *ExecutionLease {
	t.Helper()
	l, err := s.ClaimExecution(t.Context(), scope, id, owner, "pool", workers, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return l
}
func executorWorker(uid, node string, workerSlots, nodeSlots int) ExecutorWorker {
	return ExecutorWorker{UID: uid, Node: node, Addr: "tcp://" + uid + ":1234", WorkerLimit: workerSlots, NodeLimit: nodeSlots}
}
func registerExecutors(t *testing.T, s *Store, slots int, ws ...ExecutorWorker) {
	t.Helper()
	if err := s.RegisterExecutorPool(t.Context(), ExecutorPool{Name: "pool", Limit: slots, Workers: ws}); err != nil {
		t.Fatal(err)
	}
}

// A stale generation must never overwrite the target pinned by the current lease owner.
func TestUpdateRoutedTargetFencesGeneration(t *testing.T) {
	store := openTestStore(t, testDSN(t))
	scope := t.Name()
	id := executorBuild(t, store, scope, "", false, 2)
	registerExecutors(t, store, 2, executorWorker("w1", "n1", 2, 2))
	l := claimExecutor(t, store, scope, id, "owner1", "w1")
	if err := store.UpdateRoutedTarget(t.Context(), l, "reg-a.test/example/img:t"); err != nil {
		t.Fatalf("update routed target: %v", err)
	}
	var got string
	if err := store.pool.QueryRow(t.Context(), "SELECT routed_target FROM builds WHERE id=$1", id).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "reg-a.test/example/img:t" {
		t.Fatalf("routed_target=%q", got)
	}
	execSQL(t, store, "UPDATE builds SET execution_generation=execution_generation+1 WHERE id=$1", id)
	if err := store.UpdateRoutedTarget(t.Context(), l, "reg-b.test/example/img:t"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale lease update: %v", err)
	}
}

// A replacement Pod can reuse an address with a new UID. Retire the previous membership and
// its quota.
func TestRegisterExecutorPoolReplacesRecreatedWorker(t *testing.T) {
	ctx := t.Context()
	store := openTestStore(t, testDSN(t))
	old := []ExecutorWorker{{UID: "old", Node: "n1", Addr: "tcp://10.0.0.1:1234", NodeLimit: 2, WorkerLimit: 1}}
	registerExecutors(t, store, 2, old...)
	id := executorBuild(t, store, "scope", "oci", false, 0)
	oldLease, err := store.ClaimExecution(ctx, "scope", id, "o1", "pool", []string{"old"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	recreated := []ExecutorWorker{{UID: "new", Node: "n1", Addr: "tcp://10.0.0.1:1234", NodeLimit: 2, WorkerLimit: 1}}
	if err := store.RegisterExecutorPool(ctx, ExecutorPool{Name: "pool", Limit: 2, Workers: recreated}); err != nil {
		t.Fatal(err)
	}
	var stale int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM executor_pool_workers WHERE pool='pool' AND worker='old'").Scan(&stale); err != nil || stale != 0 {
		t.Fatalf("stale member kept: n=%d err=%v", stale, err)
	}
	id2 := executorBuild(t, store, "scope", "oci", false, 0)
	if _, err := store.ClaimExecution(ctx, "scope", id2, "o2", "pool", []string{"new"}, time.Minute); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("reused address has live lease: %v", err)
	}
	if err := store.FinishExecution(ctx, oldLease, ExecutionFailed, "test completed", 0); err != nil {
		t.Fatal(err)
	}
	l, err := store.ClaimExecution(ctx, "scope", id2, "o2", "pool", []string{"new"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if l.Worker.UID != "new" || l.Worker.Addr != "tcp://10.0.0.1:1234" {
		t.Fatalf("recreated worker claim: %+v", l.Worker)
	}
}

func TestReapRetainsSuspectUntilWorkerRetirement(t *testing.T) {
	ctx := t.Context()
	store := openTestStore(t, testDSN(t))
	registerExecutors(t, store, 6,
		executorWorker("w1", "n1", 1, 6), executorWorker("w2", "n1", 1, 6), executorWorker("w3", "n1", 1, 6))
	seed := func(t *testing.T, owner, worker string) (string, *ExecutionLease) {
		t.Helper()
		id := executorBuild(t, store, "scope", "oci", false, 0)
		l := claimExecutor(t, store, "scope", id, owner, worker)
		if err := store.StartSolve(ctx, l, "oci"); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(ctx, `INSERT INTO execution_suspects(build_id,generation,stage,pool,node,worker,addr,solve_ref)
			VALUES($1,$2,'oci','pool','n1',$3,$4,$5)`, id, l.Generation, worker, "tcp://"+worker+":1234", "solve-"+id); err != nil {
			t.Fatal(err)
		}
		return id, l
	}
	healthy, _ := seed(t, "o1", "w1")
	if _, err := store.ReapExecutions(ctx, "scope", 8); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM execution_suspects WHERE build_id=$1", healthy).Scan(&n); err != nil || n != 1 {
		t.Fatalf("healthy suspect reaped: n=%d err=%v", n, err)
	}
	terminal, terminalLease := seed(t, "o2", "w2")
	if err := store.FinishExecution(ctx, terminalLease, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	expired, _ := seed(t, "o3", "w3")
	execSQL(t, store, "UPDATE builds SET deadline_at=clock_timestamp()-interval '1 second' WHERE id=$1", expired)
	if _, err := store.ReapExecutions(ctx, "scope", 8); err != nil {
		t.Fatal(err)
	}
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM execution_suspects WHERE build_id=$1", terminal).Scan(&n); err != nil || n != 1 {
		t.Fatalf("terminal suspect lost: n=%d err=%v", n, err)
	}
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM execution_suspects WHERE build_id=$1", expired).Scan(&n); err != nil || n != 1 {
		t.Fatalf("deadline-expired suspect lost: n=%d err=%v", n, err)
	}
	replacement := executorWorker("new", "n1", 1, 6)
	replacement.Addr = executorWorker("w2", "n1", 1, 6).Addr
	registerExecutors(t, store, 6, replacement)
	next := executorBuild(t, store, "scope", "oci", false, 0)
	if _, err := store.ClaimExecution(ctx, "scope", next, "new-owner", "pool", []string{"new"}, time.Minute); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("reassigned address must wait for retirement: %v", err)
	}
	// Membership already changed. A later terminal snapshot must still
	// retire the old UID without fencing its same-address replacement.
	for range 2 {
		if err := store.DiscoverPool(ctx, "pool", func(context.Context) (int, WorkerSnapshot, error) {
			return 6, WorkerSnapshot{Ready: []ExecutorWorker{replacement}, EvictedUIDs: []string{"w2", "unregistered"}}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.DiscoverWorkers(ctx, "pool", 6, func(context.Context) ([]ExecutorWorker, error) {
		return []ExecutorWorker{replacement, executorWorker("w2", "n1", 1, 6)}, nil
	}); err != nil {
		t.Fatal(err)
	}
	p, err := store.CurrentExecutorPool(ctx, "pool")
	if err != nil || len(p.Workers) != 1 || p.Workers[0].UID != "new" {
		t.Fatalf("stale refresh: %+v %v", p, err)
	}
	if _, err := store.ReapExecutions(ctx, "scope", 8); err != nil {
		t.Fatal(err)
	}
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM execution_suspects WHERE build_id=$1", terminal).Scan(&n); err != nil || n != 0 {
		t.Fatalf("retired suspect=%d err=%v", n, err)
	}
	claimExecutor(t, store, "scope", next, "new-owner", "new")
}
func execSQL(t *testing.T, s *Store, sql string, args ...any) {
	t.Helper()
	if _, err := s.pool.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func TestExecutorBalancesNodeAndWorkerOccupancyBeforeAffinity(t *testing.T) {
	store := openTestStore(t, testDSN(t))
	registerExecutors(t, store, 12,
		executorWorker("a", "small", 4, 4),
		executorWorker("b", "large", 2, 8),
		executorWorker("c", "large", 6, 8))
	// All requests prefer the same address. Once each node has work, the
	// larger node should accept more, with its own workers balanced by capacity.
	for i, want := range []string{"a", "b", "c", "c", "a", "c", "a", "b", "c"} {
		id := executorBuild(t, store, "balance", "oci", false, 0)
		l := claimExecutor(t, store, "balance", id, "owner", "a", "b", "c")
		if l.Worker.UID != want {
			t.Fatalf("claim %d chose %s, want %s", i+1, l.Worker.UID, want)
		}
	}
}

func TestExecutorSharedQuotasAcrossProcesses(t *testing.T) {
	ctx := t.Context()
	dsn := testDSN(t)
	a, b := openTestStore(t, dsn), openTestStore(t, dsn)
	ws := []ExecutorWorker{executorWorker("w1", "n1", 1, 2), executorWorker("w2", "n1", 2, 2), executorWorker("w3", "n2", 2, 2)}
	registerExecutors(t, a, 3, ws...)
	registerExecutors(t, b, 3, ws...)
	// Restarting with a different inventory must reconcile membership and capacity.
	if err := b.RegisterExecutorPool(ctx, ExecutorPool{Name: "pool", Limit: 3, Workers: []ExecutorWorker{ws[0], executorWorker("w4", "n1", 1, 2)}}); err != nil {
		t.Fatal(err)
	}
	var stale int
	if err := b.pool.QueryRow(ctx, "SELECT count(*) FROM executor_pool_workers WHERE pool='pool' AND worker='w3'").Scan(&stale); err != nil || stale != 0 {
		t.Fatalf("removed member kept: n=%d err=%v", stale, err)
	}
	registerExecutors(t, b, 3, ws...)
	const scope = "claims"
	blocked := executorBuild(t, a, scope, "oci", true, 0)
	if _, err := a.PeekExecution(ctx, scope, true); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("publishing task eligible for non-publishing executor: %v", err)
	}
	if _, err := a.ClaimExecution(ctx, scope, blocked, "bad", "pool", []string{"w1"}, time.Minute); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("direct claim of push=true: %v", err)
	}
	ids := make([]string, 12)
	for i := range ids {
		ids[i] = executorBuild(t, a, scope, "oci", false, 0)
	}
	type result struct {
		l   *ExecutionLease
		err error
	}
	results := make(chan result, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store := []*Store{a, b}[i%2]
			l, err := store.ClaimExecution(ctx, scope, id, fmt.Sprint("owner", i), "pool", []string{"w1", "w2", "w3"}, time.Minute)
			results <- result{l, err}
		}()
	}
	wg.Wait()
	close(results)
	usage := map[string]int{}
	var leases []*ExecutionLease
	for r := range results {
		if errors.Is(r.err, ErrNoExecution) {
			continue
		}
		if r.err != nil {
			t.Fatal(r.err)
		}
		leases = append(leases, r.l)
		usage[r.l.Worker.UID]++
	}
	if len(leases) != 3 || usage["w1"] != 1 || usage["w2"] != 1 || usage["w3"] != 1 {
		t.Fatalf("open leases=%d, worker distribution=%v", len(leases), usage)
	}
	for _, l := range leases {
		if _, err := a.RequestCancel(ctx, scope, l.Build.ID); err != nil {
			t.Fatal(err)
		}
		if err := b.StartSolve(ctx, l, "oci"); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("canceled preparation started: %v", err)
		}
	}
	var open int
	if err := a.pool.QueryRow(ctx, "SELECT count(*) FROM execution_attempts WHERE finished_at IS NULL").Scan(&open); err != nil || open != 0 {
		t.Fatalf("leaked preparing slots=%d: %v", open, err)
	}
}

func TestExecutorOneOwnerAndSuccessfulRelease(t *testing.T) {
	ctx := t.Context()
	dsn := testDSN(t)
	a, b := openTestStore(t, dsn), openTestStore(t, dsn)
	registerExecutors(t, a, 4, executorWorker("w", "n", 4, 4))
	id := executorBuild(t, a, "scope", "oci", false, 0)
	type result struct {
		lease *ExecutionLease
		err   error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	for _, s := range []*Store{a, b} {
		go func() {
			<-start
			l, err := s.ClaimExecution(ctx, "scope", id, "even-the-same-owner", "pool", []string{"w"}, time.Minute)
			results <- result{l, err}
		}()
	}
	close(start)
	var winner *ExecutionLease
	for i := 0; i < 2; i++ {
		r := <-results
		if errors.Is(r.err, ErrNoExecution) {
			continue
		}
		if r.err != nil || winner != nil {
			t.Fatalf("concurrent claim: %+v, %v", r, winner)
		}
		winner = r.lease
	}
	if winner == nil || winner.Generation != 1 {
		t.Fatalf("unexpected winner: %+v", winner)
	}
	if err := b.StartSolve(ctx, winner, "oci"); err != nil {
		t.Fatal(err)
	}
	if err := a.StartSolve(ctx, winner, "oci"); err == nil {
		t.Fatal("issued a second Solve in the same generation")
	}
	if err := a.FinishExecution(ctx, winner, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	rec, err := b.GetBuild(ctx, "scope", id)
	if err != nil || rec.State != "succeeded" || rec.StartedAt == nil || rec.FinishedAt == nil || rec.WorkerAddr != winner.Worker.Addr {
		t.Fatalf("shared final state: %+v %v", rec, err)
	}
	var open int
	if err := b.pool.QueryRow(ctx, "SELECT count(*) FROM execution_attempts WHERE finished_at IS NULL").Scan(&open); err != nil || open != 0 {
		t.Fatalf("open attempts=%d %v", open, err)
	}
}

func TestExecutionRecoveryFenceAndSuspectQuota(t *testing.T) {
	ctx := t.Context()
	dsn := testDSN(t)
	a, b := openTestStore(t, dsn), openTestStore(t, dsn)
	registerExecutors(t, a, 1, executorWorker("w1", "n1", 1, 1))
	id := executorBuild(t, a, "scope", "oci", false, 1)
	first := claimExecutor(t, a, "scope", id, "owner", "w1")
	if err := a.StartSolve(ctx, first, "oci"); err != nil {
		t.Fatal(err)
	}
	if err := a.RenewExecution(ctx, first, time.Minute); err != nil {
		t.Fatal(err)
	}
	seq, err := a.ReserveExecutionLog(ctx, first, 0)
	if err != nil {
		t.Fatal(err)
	}
	fleet := mustFleet(t, mustShard(t, "logs", t.TempDir()))
	ref, err := fleet.Put(ctx, seq, bytes.NewBufferString("old log"), 7)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, b, "UPDATE builds SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1", id)
	if n, err := b.ReapExecutions(ctx, "scope", 8); err != nil || n != 1 {
		t.Fatalf("reap=%d: %v", n, err)
	}
	if _, err := b.ClaimExecution(ctx, "scope", id, "owner", "pool", []string{"w1"}, time.Minute); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("reused suspect slot: %v", err)
	}
	for _, err := range []error{a.RenewExecution(ctx, first, time.Minute), a.AppendExecutionLog(ctx, first, 0, ref), a.FinishExecution(ctx, first, ExecutionSucceeded, "", 0)} {
		if !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("late write not fenced: %v", err)
		}
	}
	qs, err := b.SuspectSolves(ctx, "pool", 8)
	if err != nil || len(qs) != 1 || qs[0].Ref != first.SolveRef("oci") {
		t.Fatalf("suspects=%+v: %v", qs, err)
	}
	if err := a.ReleaseSuspectSolve(ctx, qs[0]); err != nil {
		t.Fatal(err)
	}
	second := claimExecutor(t, b, "scope", id, "owner", "w1")
	if second.Generation <= first.Generation {
		t.Fatalf("generation reused: %#v", second)
	}
	if err := a.StartSolve(ctx, first, "oci"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("same owner string bypassed fence: %v", err)
	}
	if err := b.StartSolve(ctx, second, "oci"); err != nil {
		t.Fatal(err)
	}
	if err := b.FinishExecution(ctx, second, ExecutionRetry, "worker failed", 0); err != nil {
		t.Fatal(err)
	}
	rec, err := a.GetBuild(ctx, "scope", id)
	if err != nil || rec.State != "failed" || rec.FinishedAt == nil {
		t.Fatalf("retry budget rec=%#v err=%v", rec, err)
	}
	// The unindexed old-generation upload is discoverable after process loss.
	execSQL(t, a, "UPDATE uploads SET expires_at=clock_timestamp()-interval '1 second' WHERE log_build_id=$1", id)
	ad := Admission{Store: b, Fleet: fleet, EntryScope: "scope"}
	if _, err := ad.ReapOne(ctx); err != nil {
		t.Fatal(err)
	}
	if err := fleet.VerifyContext(ctx, ref); err == nil {
		t.Fatal("orphan log survived cleanup")
	}
}

func TestExecutionObservedWorkerMigrationAndFence(t *testing.T) {
	ctx := t.Context()
	dsn := testDSN(t)
	old := openTestStore(t, dsn)
	// Recreate the state of a 006 installation with an outstanding debt.
	execSQL(t, old, "ALTER TABLE execution_solves DROP COLUMN observed_worker")
	execSQL(t, old, "DELETE FROM schema_migrations WHERE version=7")
	registerExecutors(t, old, 2, executorWorker("w", "n", 2, 2))
	oldID := executorBuild(t, old, "scope", "oci", false, 1)
	legacy := claimExecutor(t, old, "scope", oldID, "old", "w")
	if err := old.StartSolve(ctx, legacy, "oci"); err != nil {
		t.Fatal(err)
	}
	execSQL(t, old, "UPDATE builds SET lease_until=now()-interval '1 second' WHERE id=$1", oldID)
	if n, err := old.ReapExecutions(ctx, "scope", 4); err != nil || n != 1 {
		t.Fatalf("legacy recovery=%d, %v", n, err)
	}

	s := openTestStore(t, dsn)
	id := executorBuild(t, s, "scope", "oci", false, 1)
	l := claimExecutor(t, s, "scope", id, "current", "w")
	const worker = "worker-instance-1"
	if err := s.ObserveExecutionSolve(ctx, l, "oci", worker); err == nil {
		t.Fatal("recorded progress before any Solve")
	}
	if err := s.StartSolve(ctx, l, "oci"); err != nil {
		t.Fatal(err)
	}
	if err := s.ObserveExecutionSolve(ctx, l, "nydus", worker); err == nil {
		t.Fatal("wrong stage was allowed")
	}
	if err := s.ObserveExecutionSolve(ctx, l, "oci", ""); err == nil {
		t.Fatal("empty observation was allowed")
	}
	for i := 0; i < 2; i++ {
		if err := s.ObserveExecutionSolve(ctx, l, "oci", worker); err != nil {
			t.Fatalf("observation %d: %v", i, err)
		}
	}
	if err := s.ObserveExecutionSolve(ctx, l, "oci", "other-worker"); err == nil {
		t.Fatal("observed identity overwritten")
	}
	execSQL(t, s, "UPDATE builds SET lease_until=now()-interval '1 second' WHERE id=$1", id)
	if err := s.ObserveExecutionSolve(ctx, l, "oci", worker); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expired owner may write: %v", err)
	}
	if n, err := s.ReapExecutions(ctx, "scope", 4); err != nil || n != 1 {
		t.Fatalf("current recovery=%d, %v", n, err)
	}
	qs, err := s.SuspectSolves(ctx, "pool", 4)
	if err != nil || len(qs) != 2 {
		t.Fatalf("suspects=%+v, %v", qs, err)
	}
	found := map[string]string{}
	for _, q := range qs {
		found[q.Ref] = q.ObservedWorker
	}
	if fingerprint, ok := found[legacy.SolveRef("oci")]; !ok || fingerprint != "" {
		t.Fatalf("old debt invented evidence: %v", found)
	}
	if found[l.SolveRef("oci")] != worker {
		t.Fatalf("lost confirmed identity: %v", found)
	}
	if _, err := s.ClaimExecution(ctx, "scope", id, "replacement", "pool", []string{"w"}, time.Minute); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("probing released capacity without reconciliation: %v", err)
	}
}

func TestExecutorInputBackoffSurvivesOwnerChange(t *testing.T) {
	ctx := t.Context()
	dsn := testDSN(t)
	a, b := openTestStore(t, dsn), openTestStore(t, dsn)
	registerExecutors(t, a, 1, executorWorker("worker", "node", 1, 1))
	id := executorBuild(t, a, "scope", "oci", false, 1)
	other := executorBuild(t, a, "scope", "oci", false, 0)
	checkWait := func(s *Store, generation int, requested, minDelay, maxDelay time.Duration, expectedSolves int64) {
		t.Helper()
		// Advance only the previous wait, keeping attempts and the original deadline intact.
		execSQL(t, s, "UPDATE builds SET next_run_at=clock_timestamp() WHERE id=$1", id)
		l := claimExecutor(t, s, "scope", id, fmt.Sprintf("process-%d", generation), "worker")
		var before time.Time
		if err := s.pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&before); err != nil {
			t.Fatal(err)
		}
		if err := s.FinishExecution(ctx, l, ExecutionInputWait, "shard offline", requested); err != nil {
			t.Fatal(err)
		}
		var next, after time.Time
		var solves int64
		if err := s.pool.QueryRow(ctx, "SELECT next_run_at,clock_timestamp(),solve_count FROM builds WHERE id=$1", id).Scan(&next, &after, &solves); err != nil {
			t.Fatal(err)
		}
		if next.Before(before.Add(minDelay)) || next.After(after.Add(maxDelay)) || solves != expectedSolves {
			t.Fatalf("attempt %d next=%v before=%v after=%v want delay %v..%v and solves=%d, got %d", generation, next, before, after, minDelay, maxDelay, expectedSolves, solves)
		}
	}
	for i, seconds := range []int{1, 2, 4, 8, 16, 30, 30} {
		minimum := time.Duration(seconds) * time.Second
		maximum := minimum + 250*time.Millisecond
		if seconds == 30 {
			minimum -= 250 * time.Millisecond
			maximum = 30 * time.Second
		}
		checkWait([]*Store{a, b}[i%2], i+1, 250*time.Millisecond, minimum, maximum, 0)
		if i == 0 {
			ready, err := b.PeekExecution(ctx, "scope", true)
			if err != nil || ready.ID != other {
				t.Fatalf("delayed job blocked ready peer: %+v %v", ready, err)
			}
			otherLease := claimExecutor(t, b, "scope", other, "unrelated", "worker")
			if err := b.StartSolve(ctx, otherLease, "oci"); err != nil {
				t.Fatal(err)
			}
			if err := b.FinishExecution(ctx, otherLease, ExecutionSucceeded, "", 0); err != nil {
				t.Fatal(err)
			}
		}
	}
	checkWait(a, 8, 45*time.Second, 45*time.Second, 45*time.Second, 0)

	// A real failed Solve breaks the input-wait streak and spends exactly one attempt.
	execSQL(t, b, "UPDATE builds SET next_run_at=now() WHERE id=$1", id)
	l := claimExecutor(t, b, "scope", id, "solver", "worker")
	if err := b.StartSolve(ctx, l, "oci"); err != nil {
		t.Fatal(err)
	}
	if err := b.FinishExecution(ctx, l, ExecutionRetry, "worker failure", 0); err != nil {
		t.Fatal(err)
	}
	checkWait(a, 10, 250*time.Millisecond, time.Second, time.Second+250*time.Millisecond, 1)
	execSQL(t, b, "UPDATE builds SET next_run_at=now(),deadline_at=now()+interval '5 seconds' WHERE id=$1", id)
	l = claimExecutor(t, b, "scope", id, "last", "worker")
	if err := b.FinishExecution(ctx, l, ExecutionInputWait, "shard offline", time.Hour); err != nil {
		t.Fatal(err)
	}
	var next, deadline time.Time
	if err := b.pool.QueryRow(ctx, "SELECT next_run_at,deadline_at FROM builds WHERE id=$1", id).Scan(&next, &deadline); err != nil || !next.Equal(deadline) || !deadline.Equal(l.Build.DeadlineAt) {
		t.Fatalf("next=%v deadline=%v original=%v err=%v", next, deadline, l.Build.DeadlineAt, err)
	}
}

func TestExecutorInputWaitAndPerStageBudget(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	registerExecutors(t, s, 2, executorWorker("a", "n", 1, 2), executorWorker("b", "n", 1, 2))
	id := executorBuild(t, s, "scope", "both", false, 0)
	l := claimExecutor(t, s, "scope", id, "x", "a", "b")
	if err := s.FinishExecution(ctx, l, ExecutionInputWait, "shard offline", time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PeekExecution(ctx, "scope", true); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("early retry: %v", err)
	}
	execSQL(t, s, "UPDATE builds SET next_run_at=now() WHERE id=$1", id)
	l = claimExecutor(t, s, "scope", id, "x", "a", "b")
	if l.Worker.UID != "b" {
		t.Fatalf("failed preflight worker reused: %v", l.Worker)
	}
	if err := s.StartSolve(ctx, l, "oci"); err != nil {
		t.Fatal(err)
	}
	if err := s.CompleteExecutionOCI(ctx, l); err != nil {
		t.Fatal(err)
	}
	execSQL(t, s, "UPDATE builds SET lease_until=now()-interval '1 second' WHERE id=$1", id)
	if _, err := s.ReapExecutions(ctx, "scope", 1); err != nil {
		t.Fatal(err)
	}
	execSQL(t, s, "UPDATE builds SET next_run_at=now() WHERE id=$1", id)
	l = claimExecutor(t, s, "scope", id, "y", "a", "b")
	if !l.CompletedOCI {
		t.Fatal("lost OCI completion on restart")
	}
	if err := s.StartSolve(ctx, l, "oci"); err == nil {
		t.Fatal("duplicate OCI solve")
	}
	if err := s.StartSolve(ctx, l, "nydus"); err != nil {
		t.Fatal(err)
	}
	key, err := s.ReserveExecutionLog(ctx, l, 0)
	if err != nil {
		t.Fatal(err)
	}
	ref := FileRef{StoreID: "logs", Key: key, Bytes: 4, SHA256: strings.Repeat("a", 64)}
	if err := s.AppendExecutionLog(ctx, l, 0, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RequestCancel(ctx, "scope", id); err != nil {
		t.Fatal(err)
	}
	if err := s.RenewExecution(ctx, l, time.Minute); !errors.Is(err, ErrExecutionCanceled) {
		t.Fatalf("cancel not observed: %v", err)
	}
	if err := s.FinishExecution(ctx, l, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	rec, err := s.GetBuild(ctx, "scope", id)
	if err != nil || rec.State != "canceled" || rec.WorkerAddr != l.Worker.Addr {
		t.Fatalf("cancel race: %+v %v", rec, err)
	}
}

func TestAsyncLogDrainAfterWorkerRelease(t *testing.T) {
	ctx := t.Context()
	store := openTestStore(t, testDSN(t))
	logs, err := store.OpenDedicatedPool(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	registerExecutors(t, store, 1, executorWorker("worker", "node", 1, 1))
	id := executorBuild(t, store, "scope", "oci", false, 0)
	lease := claimExecutor(t, store, "scope", id, "owner", "worker")
	status := func(want string) {
		t.Helper()
		got, err := store.HTTPLogStatus(ctx, "scope", id)
		if err != nil || got != want {
			t.Fatalf("log status=%q err=%v want=%q", got, err, want)
		}
	}
	status("partial")
	if err = store.StartSolve(ctx, lease, "oci"); err != nil {
		t.Fatal(err)
	}
	// Hold the same read lock as a log writer throughout the worker handoff.
	// Neither heartbeat nor a successful Finish may wait for this transaction.
	tx, err := logs.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err = authorizeLogWrite(ctx, tx, lease); err != nil {
		t.Fatal(err)
	}
	op, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err = store.RenewExecution(op, lease, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err = store.FinishExecution(op, lease, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	status("partial")
	stranger := *lease
	stranger.Owner = "another owner"
	if _, err = logs.ReserveExecutionLog(ctx, &stranger, 0); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("foreign log writer: %v", err)
	}
	key, err := logs.ReserveExecutionLog(ctx, lease, 0)
	if err != nil {
		t.Fatal(err)
	}
	ref := FileRef{StoreID: "logs", Key: key, Bytes: 4, SHA256: strings.Repeat("a", 64)}
	for range 2 {
		if err = logs.AppendExecutionLog(ctx, lease, 0, ref); err != nil {
			t.Fatal(err)
		}
	}
	refs, size, err := store.HTTPLogTail(ctx, "scope", id, 1024)
	if err != nil || size != 4 || len(refs) != 1 || refs[0] != ref {
		t.Fatalf("tail=%v size=%d err=%v", refs, size, err)
	}
	for range 2 {
		if err = logs.FinishExecutionLog(ctx, lease, true); err != nil {
			t.Fatal(err)
		}
	}
	status("complete")
	if _, err = logs.ReserveExecutionLog(ctx, lease, 1); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("reopened complete log: %v", err)
	}
	execSQL(t, store, "UPDATE execution_attempts SET log_state=NULL WHERE build_id=$1", id)
	status("unknown")
}

func TestRegistryRetryOnSameBuildAndWorkerCapacity(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	s.EnablePushExecution()
	// A separate uncertain attempt still holds one physical slot on this worker.
	registerExecutors(t, s, 2, executorWorker("w", "n", 2, 2))
	debt := executorBuild(t, s, "other", "oci", false, 0)
	lost := claimExecutor(t, s, "other", debt, "lost", "w")
	if err := s.StartSolve(ctx, lost, "oci"); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishExecution(ctx, lost, ExecutionUncertain, "lost connection", 0); err != nil {
		t.Fatal(err)
	}
	execSQL(t, s, "UPDATE execution_suspects SET suspect_since=now()-interval '2 minutes' WHERE build_id=$1", debt)
	id := executorBuild(t, s, "test", "oci", true, 1)
	if _, err := s.PeekExecution(ctx, "test", false); !errors.Is(err, ErrNoExecution) {
		t.Fatal("push returned without export capacity", err)
	}
	for attempt := 0; attempt <= 8; attempt++ {
		lease := claimExecutor(t, s, "test", id, "owner", "w")
		if err := s.StartSolve(ctx, lease, "oci"); err != nil {
			t.Fatal(err)
		}
		if attempt < 2 {
			kind := []string{ExportRegistryGateway, ExportRegistryInternal}[attempt]
			if err := s.RecordExportFailure(ctx, lease, "oci", "fp", kind, nil); err != nil {
				t.Fatal(err)
			}
			pick, err := s.ExpiredPush(ctx, "test")
			if err != nil {
				t.Fatal(err)
			}
			if err = s.RecoverMissingPush(ctx, pick, false); err != nil {
				t.Fatal(err)
			}
		} else if err := s.FinishExecution(ctx, lease, ExecutionRegistryWait, ExportRegistryGateway, 0); err != nil {
			t.Fatal(err)
		}
		var state string
		var wait float64
		if err := s.pool.QueryRow(ctx, "SELECT state,extract(epoch from next_run_at-clock_timestamp()) FROM builds WHERE id=$1", id).Scan(&state, &wait); err != nil {
			t.Fatal(err)
		}
		if attempt == 8 {
			if state != "failed" {
				t.Fatalf("budget exhausted: %s", state)
			}
			break
		}
		if state != "queued" || wait < 4 || wait > 121 {
			t.Fatalf("retry %d: state=%s wait=%f", attempt, state, wait)
		}
		execSQL(t, s, "UPDATE builds SET next_run_at=clock_timestamp() WHERE id=$1", id)
	}
}

// An asynchronous close can arrive while the attempt is still open and its lease is valid.
func TestFinishExecutionLogSealsOpenAttemptWithLiveLease(t *testing.T) {
	ctx := t.Context()
	store := openTestStore(t, testDSN(t))
	logs, err := store.OpenDedicatedPool(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	registerExecutors(t, store, 1, executorWorker("worker", "node", 1, 1))
	id := executorBuild(t, store, "scope", "oci", false, 0)
	lease := claimExecutor(t, store, "scope", id, "owner", "worker")
	if err := store.StartSolve(ctx, lease, "oci"); err != nil {
		t.Fatal(err)
	}
	key, err := logs.ReserveExecutionLog(ctx, lease, 0)
	if err != nil {
		t.Fatal(err)
	}
	ref := FileRef{StoreID: "logs", Key: key, Bytes: 4, SHA256: strings.Repeat("a", 64)}
	if err := logs.AppendExecutionLog(ctx, lease, 0, ref); err != nil {
		t.Fatal(err)
	}
	if err := logs.FinishExecutionLog(ctx, lease, true); err != nil {
		t.Fatalf("seal open attempt: %v", err)
	}
	if err := store.FinishExecution(ctx, lease, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	if got, err := store.HTTPLogStatus(ctx, "scope", id); err != nil || got != "complete" {
		t.Fatalf("log status=%q err=%v want=complete", got, err)
	}
}

func TestAddressChangeWhileLeaseIsActive(t *testing.T) {
	s := openTestStore(t, testDSN(t))
	ctx := t.Context()
	w := executorWorker("stable", "node", 1, 1)
	registerExecutors(t, s, 1, w)
	id := executorBuild(t, s, "scope", "oci", false, 0)
	lease := claimExecutor(t, s, "scope", id, "one", w.UID)
	previous := w
	old := w.Addr
	w.AddressRevision++
	w.Addr = "tcp://stable:4321"
	w.WorkerLimit = 2
	w.NodeLimit = 2
	registerExecutors(t, s, 2, w)
	if err := s.StartSolve(ctx, lease, "oci"); err != nil {
		t.Fatal(err)
	}
	rec, err := s.GetBuild(ctx, "scope", id)
	if err != nil || rec.WorkerAddr != old {
		t.Fatalf("old endpoint: %+v %v", rec, err)
	}
	next := executorBuild(t, s, "scope", "oci", false, 0)
	if _, err := s.ClaimExecution(ctx, "scope", next, "two", "pool", []string{w.UID}, time.Minute); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("new endpoint bypassed draining lease: %v", err)
	}
	if err := s.FinishExecution(ctx, lease, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterExecutorPool(ctx, ExecutorPool{Name: "pool", Limit: 1, Workers: []ExecutorWorker{previous}}); err == nil {
		t.Fatal("accepted stale inventory")
	}
	if _, err := s.pool.Exec(ctx, "UPDATE executor_workers SET addr=$1 WHERE uid=$2", old, w.UID); err == nil {
		t.Fatal("unversioned binary restored stale address")
	}
	got := claimExecutor(t, s, "scope", next, "two", w.UID)
	if got.Worker.Addr != w.Addr || got.Worker.WorkerLimit != 2 {
		t.Fatalf("replacement: %+v", got.Worker)
	}
}

func TestClaimBatchRollsBackUnusedScopeBinding(t *testing.T) {
	ctx := t.Context()
	store := openTestStore(t, testDSN(t))
	registerExecutors(t, store, 2, executorWorker("w1", "node", 2, 2), executorWorker("w2", "node", 2, 2))
	scope := t.Name()
	id := executorBuild(t, store, scope, "oci", false, 0)
	for _, probe := range []struct {
		id      string
		workers []string
	}{
		{"missing", []string{"w1"}},
		{id, []string{"missing"}},
	} {
		if _, err := store.ClaimExecution(ctx, scope, probe.id, "owner", "pool", probe.workers, time.Minute); !errors.Is(err, ErrNoExecution) {
			t.Fatalf("failed claim returned %v", err)
		}
		var bindings, attempts, generation int
		if err := store.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM executor_scope_pools WHERE scope=$1),
			(SELECT count(*) FROM execution_attempts WHERE build_id=$2), execution_generation FROM builds WHERE id=$2`, scope, id).Scan(&bindings, &attempts, &generation); err != nil {
			t.Fatal(err)
		}
		if bindings != 0 || attempts != 0 || generation != 0 {
			t.Fatalf("failed claim left bindings=%d attempts=%d generation=%d", bindings, attempts, generation)
		}
	}
	l := claimExecutor(t, store, scope, id, "owner", "w2", "w1", "w2")
	if l.Worker.UID != "w2" || l.Generation != 1 {
		t.Fatalf("unexpected lease after rollback: %+v", l)
	}
}

func TestSharedRetiredWorkerRolloutAndStaleReplay(t *testing.T) {
	for _, first := range []string{"production", "canary"} {
		t.Run(first, func(t *testing.T) {
			ctx := t.Context()
			s := openTestStore(t, testDSN(t))
			old := executorWorker("old", "node", 1, 2)
			fresh := old
			fresh.UID = "new"
			reg := func(pool string, w ExecutorWorker) error {
				return s.RegisterExecutorPool(ctx, ExecutorPool{Name: pool, Limit: 2, Workers: []ExecutorWorker{w}})
			}
			second := "production"
			if first == "production" {
				second = "canary"
			}
			for _, pool := range []string{first, second} {
				if err := reg(pool, old); err != nil {
					t.Fatal(err)
				}
			}
			moved := old
			moved.Addr = "tcp://127.0.0.1:4321"
			if err := reg(first, moved); err == nil {
				t.Fatal("accepted address change without UID replacement")
			}
			if _, err := s.pool.Exec(ctx, "insert into executor_retired_workers(uid) values ($1)", old.UID); err != nil {
				t.Fatal(err)
			}
			for _, pool := range []string{first, second} {
				if err := reg(pool, fresh); err != nil {
					t.Fatal(err)
				}
				if err := reg(pool, old); err == nil {
					t.Fatal("accepted retired inventory")
				}
			}
			for _, pool := range []string{first, second} {
				id := executorBuild(t, s, pool, "oci", false, 0)
				l, err := s.ClaimExecution(ctx, pool, id, "owner", pool, []string{fresh.UID}, time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				if err = s.FinishExecution(ctx, l, ExecutionFailed, "done", 0); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
