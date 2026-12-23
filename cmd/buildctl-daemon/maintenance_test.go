package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"buildctl-batch/compat"
	"buildctl-batch/internal/durable"
	"buildctl-batch/internal/livelimits"
)

func TestMaintenanceClaimFence(t *testing.T) {
	s := &blockedPeekStore{calls: make(chan struct{}, 1)}
	x := &buildExecutor{store: s, logs: newExecutorLogs(1, nil)}
	defer x.logs.shutdown()
	x.cfg.WorkDir = t.TempDir()
	x.cfg.Executor.directPush = true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); _, _ = x.admitClaim(ctx, true) }()
	select {
	case <-s.calls:
	case <-time.After(time.Second):
		t.Fatal("claim did not start")
	}
	marker := filepath.Join(x.cfg.WorkDir, ".maintenance")
	if err := os.WriteFile(marker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	status := func() bool {
		w := httptest.NewRecorder()
		x.drainStatus(w, httptest.NewRequest("GET", "/drain-status", nil))
		var v struct{ Draining, Replaceable bool }
		if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil || !v.Draining {
			t.Fatal(v, err)
		}
		return v.Replaceable
	}
	if status() {
		t.Fatal("in-flight claim invisible")
	}
	cancel()
	<-done
	if _, err := x.admitClaim(t.Context(), true); !errors.Is(err, durable.ErrNoExecution) {
		t.Fatal(err)
	}
	if _, _, err := x.publishNext(t.Context(), nil); !errors.Is(err, durable.ErrNoExecution) {
		t.Fatal("background publication bypassed maintenance", err)
	}
	if err := x.recoverAttempt(t.Context(), nil, nil); !errors.Is(err, durable.ErrNoExecution) {
		t.Fatal("attempt recovery bypassed maintenance", err)
	}
	if !x.logs.streams.Try() || status() {
		t.Fatal("pending log flush invisible")
	}
	x.logs.streams.Release()
	if !status() {
		t.Fatal("executor never drained")
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if _, err := x.admitClaim(ctx, true); !errors.Is(err, context.Canceled) {
		t.Fatal("did not resume", err)
	}
}

func TestMaintenanceEntryAndInventory(t *testing.T) {
	f := newDurableHTTPFixture(t)
	f.server.cfg.WorkDir = t.TempDir()
	ctx := t.Context()
	if _, err := f.admin.Exec(ctx, "set search_path to "+f.schema); err != nil {
		t.Fatal(err)
	}
	w := durable.ExecutorWorker{UID: "a", Node: "n", WorkerLimit: 2, NodeLimit: 4, Addr: "tcp://10.0.0.1:9094"}
	if err := f.store.RegisterExecutorPool(ctx, durable.ExecutorPool{Name: "pool", Limit: 8, Workers: []durable.ExecutorWorker{w}}); err != nil {
		t.Fatal(err)
	}
	check := func(kind, key string) map[string]int64 {
		v, err := inventoryStatus(ctx, f.admin, kind, key)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	if check("worker", "a")["memberships"] != 1 || check("pool", "pool")["pool"] != 8 {
		t.Fatal("inventory")
	}
	marker := filepath.Join(f.server.cfg.WorkDir, ".maintenance")
	if err := os.WriteFile(marker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	submit := func(code int) {
		resp, body, msg := compat.CreateBuild(f.client, compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\n"}), map[string]string{"image": "registry.example.test/compat/maintenance:t", "push": "false"})
		if resp == nil || resp.StatusCode != code {
			t.Fatal(resp, string(body), msg)
		}
	}
	submit(503)
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	submit(202)
	if check("shard", "a")["inputs"] != 1 {
		t.Fatal("missing input reference")
	}
	if err := f.store.DiscoverWorkers(ctx, "pool", 8, func(context.Context) ([]durable.ExecutorWorker, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if v := check("worker", "a"); v["memberships"] != 0 || v["known"] != 1 {
		t.Fatal(v)
	}
	t.Setenv("BUILDKIT_OPS_UID", "new")
	if err := maintenanceCommand([]string{"old", "drain"}); err == nil {
		t.Fatal("accepted stale pod command")
	}
}

func TestMaintenanceKeepsRunningSolve(t *testing.T) {
	x, l, s, r := newAttemptFixture(t)
	r.block = make(chan struct{})
	db := &drainTestStore{attemptTestStore: s, lease: l}
	x.store = db
	x.workerIDs = map[string]string{l.Worker.Addr: l.Worker.UID}
	x.pool = newAddrPool([]*buildkitAddr{{addr: l.Worker.Addr}}, 1)
	x.cfg.Executor.concurrency = 1
	x.executionSlots = livelimits.New(1)
	x.cfg.Executor.directPush = true
	x.cfg.Executor.drain = 50 * time.Millisecond
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); x.serve(ctx) }()
	defer func() { stop(); <-done }()
	select {
	case <-s.started:
	case <-time.After(time.Second):
		t.Fatal("no started solve")
	}
	if err := os.WriteFile(filepath.Join(x.cfg.WorkDir, ".maintenance"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	// Proactive maintenance does not start the SIGTERM timeout.
	time.Sleep(2 * x.cfg.Executor.ttl)
	if x.active.Load() == 0 {
		t.Fatal("attempt cancelled during maintenance")
	}
	close(r.block)
	end := time.Now().Add(time.Second)
	for x.active.Load() != 0 && time.Now().Before(end) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(3 * x.cfg.Executor.poll)
	stop()
	<-done
	if db.claims != 1 || s.outcome != durable.ExecutionSucceeded {
		t.Fatalf("claims=%d outcome=%s", db.claims, s.outcome)
	}
}
