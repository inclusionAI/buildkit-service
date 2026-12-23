package durable

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerDiscovery(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	a := ExecutorWorker{UID: "a", Addr: "tcp://10.0.0.1:9094", Node: "node", NodeIP: "10.0.1.1", WorkerLimit: 1, NodeLimit: 3}
	b := a
	b.UID = "b"
	b.Addr = "tcp://10.0.0.2:9094"
	sync := func(ws ...ExecutorWorker) {
		t.Helper()
		if err := s.DiscoverWorkers(ctx, "pool", 4, func(context.Context) ([]ExecutorWorker, error) { return ws, nil }); err != nil {
			t.Fatal(err)
		}
		p, err := s.CurrentExecutorPool(ctx, "pool")
		if err != nil || p.Limit != 4 || len(p.Workers) != len(ws) {
			t.Fatalf("pool=%+v err=%v", p, err)
		}
	}
	sync(a)
	id := executorBuild(t, s, "scope", "oci", false, 0)
	lease, err := s.ClaimExecution(ctx, "scope", id, "owner", "pool", []string{"a"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	sync(a, b)
	// An unchanged snapshot must not need the admission lock.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err = lockExecutionCapacity(ctx, tx); err != nil {
		t.Fatal(err)
	}
	sync(b, a)
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	c := a
	c.UID = "c"
	sync(b, c)
	id2 := executorBuild(t, s, "scope", "oci", false, 0)
	if _, err = s.ClaimExecution(ctx, "scope", id2, "owner", "pool", []string{"a", "c"}, time.Minute); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("old UID or reused address leaked quota: %v", err)
	}
	if _, err = s.ClaimExecution(ctx, "scope", id2, "owner2", "pool", []string{"b"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err = s.DiscoverWorkers(ctx, "pool", 4, func(context.Context) ([]ExecutorWorker, error) { return nil, errors.New("API unavailable") }); err == nil {
		t.Fatal("failed list accepted")
	}
	p, err := s.CurrentExecutorPool(ctx, "pool")
	if err != nil || len(p.Workers) != 2 {
		t.Fatal(p, err)
	}
	sync()
	if err = s.RenewExecution(ctx, lease, time.Minute); err != nil {
		t.Fatal(err)
	}
	sync(b)
}

func TestDiscoverySingleWriterAndClaimIsolation(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	a := ExecutorWorker{UID: "one", Addr: "tcp://10.0.0.1:9094", Node: "n", WorkerLimit: 1, NodeLimit: 1}
	registerExecutors(t, s, 1, a)
	id := executorBuild(t, s, "scope", "oci", false, 0)
	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- s.DiscoverWorkers(ctx, "pool", 1, func(ctx context.Context) ([]ExecutorWorker, error) {
			close(started)
			select {
			case <-release:
				return []ExecutorWorker{a}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not start")
	}
	err := s.DiscoverWorkers(ctx, "pool", 1, func(context.Context) ([]ExecutorWorker, error) { return nil, errors.New("concurrent writer") })
	if err != nil {
		t.Error(err)
	}
	// A blocked Pod LIST may not stall scheduling.
	if _, err = s.ClaimExecution(ctx, "scope", id, "owner", "pool", []string{"one"}, time.Minute); err != nil {
		t.Error(err)
	}
	close(release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func TestLivePoolShrinkRetainsLeases(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	change := func(pool, node, worker int) {
		t.Helper()
		err := s.DiscoverPool(ctx, "pool", func(context.Context) (int, WorkerSnapshot, error) {
			return pool, WorkerSnapshot{Ready: []ExecutorWorker{{UID: "a", Addr: "tcp://10.0.0.1:9094", Node: "node", NodeIP: "10.0.1.1", WorkerLimit: worker, NodeLimit: node}}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	claim := func(id string) (*ExecutionLease, error) {
		return s.ClaimExecution(ctx, "scope", id, "owner", "pool", []string{"a"}, time.Minute)
	}
	change(3, 3, 3)
	var active []*ExecutionLease
	for range 2 {
		l, err := claim(executorBuild(t, s, "scope", "oci", false, 0))
		if err != nil {
			t.Fatal(err)
		}
		active = append(active, l)
	}
	id := executorBuild(t, s, "scope", "oci", false, 0)
	for _, limits := range [][3]int{{1, 3, 3}, {3, 1, 3}, {3, 3, 1}} {
		change(limits[0], limits[1], limits[2])
		if _, err := claim(id); !errors.Is(err, ErrNoExecution) {
			t.Fatal("shrink did not fence next claim", err)
		}
		for _, l := range active {
			if err := s.RenewExecution(ctx, l, time.Minute); err != nil {
				t.Fatal(err)
			}
		}
	}
	change(3, 3, 3)
	if _, err := claim(id); err != nil {
		t.Fatal(err)
	}
}

func TestSharedNodeLimits(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	a := ExecutorWorker{UID: "a", Addr: "tcp://10.0.0.1:9094", Node: "shared", NodeIP: "10.0.1.1", WorkerLimit: 3, NodeLimit: 1}
	b := a
	b.UID, b.Addr, b.NodeLimit = "b", "tcp://10.0.0.2:9094", 4
	register := func(w ExecutorWorker) error {
		return s.RegisterExecutorPool(ctx, ExecutorPool{Name: w.UID, Limit: 5, Workers: []ExecutorWorker{w}})
	}
	discover := func(w ExecutorWorker) error {
		return s.DiscoverWorkers(ctx, w.UID, 5, func(context.Context) ([]ExecutorWorker, error) { return []ExecutorWorker{w}, nil })
	}
	if err := register(a); err != nil {
		t.Fatal(err)
	}
	for _, update := range []func(ExecutorWorker) error{discover, register} {
		if err := update(b); err == nil {
			t.Fatal("conflicting second pool admitted")
		}
	}
	b.NodeLimit = 1
	if err := discover(b); err != nil {
		t.Fatal(err)
	}
	a.NodeLimit = 4
	for _, update := range []func(ExecutorWorker) error{register, discover} {
		if err := update(a); err == nil {
			t.Fatal("shared limit overwritten")
		}
		for _, name := range []string{"a", "b"} {
			p, err := s.CurrentExecutorPool(ctx, name)
			if err != nil || len(p.Workers) != 1 || p.Workers[0].NodeLimit != 1 {
				t.Fatal(name, p, err)
			}
		}
	}
	if err := s.DiscoverWorkers(ctx, "b", 5, func(context.Context) ([]ExecutorWorker, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if err := discover(a); err != nil {
		t.Fatal(err)
	}
}

func TestDiscoveryColdStartFollowers(t *testing.T) {
	t.Run("commit", func(t *testing.T) { testColdStart(t, false) })
	t.Run("rollback", func(t *testing.T) { testColdStart(t, true) })
}

func testColdStart(t *testing.T, rollback bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	s, err := Open(ctx, testDSN(t), 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	w := executorWorker("w", "n", 1, 1)
	id := executorBuild(t, s, "scope", "oci", false, 0)
	started, release := make(chan struct{}), make(chan struct{})
	leader := make(chan error, 1)
	failed := errors.New("first LIST failed")
	var takeovers atomic.Int32
	go func() {
		leader <- s.DiscoverWorkers(ctx, "pool", 1, func(ctx context.Context) ([]ExecutorWorker, error) {
			close(started)
			select {
			case <-release:
				if rollback {
					return nil, failed
				}
				return []ExecutorWorker{w}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
	}()
	select {
	case <-started:
	case err := <-leader:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	const n = 3
	followers := make(chan error, n)
	for range n {
		go func() {
			followers <- s.DiscoverWorkers(ctx, "pool", 99, func(context.Context) ([]ExecutorWorker, error) {
				takeovers.Add(1)
				return []ExecutorWorker{w}, nil
			})
		}()
	}
	// Wait for all followers to actually be blocked on this pool, not merely scheduled.
	for {
		select {
		case err := <-followers:
			t.Fatalf("follower returned before registration: %v", err)
		default:
		}
		var waiting int
		err := s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=1204437222
 AND objid=hashtext('pool')::oid AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND NOT granted`).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting >= n {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	// No committed pool means startup must not proceed to a claim.
	if p, err := s.CurrentExecutorPool(ctx, "pool"); err != nil || p.Limit != 0 || len(p.Workers) != 0 {
		t.Fatal(p, err)
	}
	close(release)
	if err := <-leader; (rollback && !errors.Is(err, failed)) || (!rollback && err != nil) {
		t.Fatal("unexpected leader result", err)
	}
	for range n {
		if err := <-followers; err != nil {
			t.Fatal(err)
		}
	}
	expected, limit := int32(0), 1
	if rollback {
		expected, limit = 1, 99
	}
	if takeovers.Load() != expected {
		t.Fatalf("unexpected duplicate LIST count: %d", takeovers.Load())
	}
	p, err := s.CurrentExecutorPool(ctx, "pool")
	if err != nil || p.Limit != limit || len(p.Workers) != 1 || p.Workers[0].UID != "w" {
		t.Fatal(p, err)
	}
	claimExecutor(t, s, "scope", id, "ready", "w")
}

func TestDiscoveryColdStartTimeout(t *testing.T) {
	s := openTestStore(t, testDSN(t))
	tx, err := s.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(t.Context(), "SELECT pg_advisory_xact_lock(1204437222,hashtext('cold'))"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	err = s.DiscoverWorkers(ctx, "cold", 1, func(context.Context) ([]ExecutorWorker, error) {
		t.Fatal("LIST while another writer holds the lock")
		return nil, nil
	})
	if err == nil || !strings.Contains(err.Error(), "wait for initial worker pool") || ctx.Err() == nil {
		t.Fatalf("missing registration timeout: %v", err)
	}
	if p, err := s.CurrentExecutorPool(t.Context(), "cold"); err != nil || p.Limit != 0 {
		t.Fatal(p, err)
	}
}
