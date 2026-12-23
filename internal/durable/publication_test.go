package durable

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestPublicationHandoffAndQuarantine(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	s.EnablePushExecution()
	registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
	const scope = "publication"
	digest := "sha256:" + strings.Repeat("a", 64)
	pick := func(id string) Publication {
		t.Helper()
		execSQL(t, s, "UPDATE builds SET next_run_at=clock_timestamp() WHERE id=$1", id)
		p, err := s.NextPublication(ctx, scope)
		if err != nil || p.ID != id {
			t.Fatalf("pick %s: %+v %v", id, p, err)
		}
		return p
	}
	build := func(kind string) string {
		id := executorBuild(t, s, scope, kind, true, 0)
		l := claimExecutor(t, s, scope, id, "first", "w")
		stages := []string{"oci"}
		if kind == "both" {
			stages = append(stages, "nydus")
		}
		for _, stage := range stages {
			if err := s.StartSolve(ctx, l, stage); err != nil {
				t.Fatal(err)
			}
			if err := s.SealOutput(ctx, l, Publication{Stage: stage, Source: l.SolveRef(stage), Target: stage, Digest: digest}); err != nil {
				t.Fatal(err)
			}
			if kind == "both" && stage == "oci" {
				execSQL(t, s, "UPDATE builds SET lease_until=clock_timestamp() WHERE id=$1", id)
				if _, err := s.ReapExecutions(ctx, scope, 1); err != nil {
					t.Fatal(err)
				}
				execSQL(t, s, "UPDATE builds SET next_run_at=clock_timestamp() WHERE id=$1", id)
				newer := claimExecutor(t, s, scope, id, "second", "w")
				if newer.OCISource != l.SolveRef(stage) || newer.OCIDigest != digest || newer.OCITarget != stage {
					t.Fatal("lost OCI checkpoint")
				}
				if err := s.SealOutput(ctx, l, Publication{Stage: stage}); !errors.Is(err, ErrLeaseLost) {
					t.Fatalf("late checkpoint: %v", err)
				}
				l = newer
			}
		}
		return id
	}
	first := build("both")
	p := pick(first)
	row, err := s.RequestCancel(ctx, scope, first)
	if err != nil || row.CancelRequested != nil || row.State != "running" {
		t.Fatalf("cancel after selection: %+v %v", row, err)
	}
	if ok, err := s.AdvancePublication(ctx, p, false); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if ok, err := s.AdvancePublication(ctx, p, false); err != nil || ok {
		t.Fatal("duplicate sender", ok, err)
	}
	second := build("oci")
	if _, err := s.NextPublication(ctx, scope); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("second writer: %v", err)
	}
	sending := pick(first)
	if sending.Phase != "sending" {
		t.Fatal(sending)
	}
	for i := 0; i < 3; i++ {
		if ok, err := s.AdvancePublication(ctx, sending, false); ok || err != nil {
			t.Fatalf("overlapping retry: %v %v", ok, err)
		}
		execSQL(t, s, "UPDATE execution_outputs SET send_after=clock_timestamp() WHERE build_id=$1", first)
		ok, err := s.AdvancePublication(ctx, sending, false)
		if err != nil || ok != (i < 2) {
			t.Fatalf("retry %d: %v %v", i, ok, err)
		}
	}
	if ok, err := s.AdvancePublication(ctx, sending, true); !ok || err != nil {
		t.Fatal(ok, err)
	}
	p = pick(first)
	if p.Stage != "nydus" {
		t.Fatal(p)
	}
	if ok, err := s.AdvancePublication(ctx, p, true); !ok || err != nil {
		t.Fatal(ok, err)
	}
	row, err = s.GetBuild(ctx, scope, first)
	if err != nil || row.State != "succeeded" {
		t.Fatal(row, err)
	}
	p = pick(second)
	if ok, err := s.AdvancePublication(ctx, p, false); !ok || err != nil {
		t.Fatal(ok, err)
	}
	execSQL(t, s, "UPDATE builds SET deadline_at=clock_timestamp(),next_run_at=clock_timestamp() WHERE id=$1", second)
	p = pick(second)
	if !p.ReconcileOnly || p.Phase != "sending" {
		t.Fatal("expected read-only confirmation of the in-flight write", p)
	}
	if ok, err := s.AdvancePublication(ctx, p, false); err != nil || ok {
		t.Fatal("deadline allowed another PUT", ok, err)
	}
	row, err = s.GetBuild(ctx, scope, second)
	if err != nil || row.State != "running" {
		t.Fatal("premature terminal state", row, err)
	}
	if ok, err := s.AdvancePublication(ctx, p, true); err != nil || !ok {
		t.Fatal("digest confirmation in grace window", ok, err)
	}
	row, err = s.GetBuild(ctx, scope, second)
	if err != nil || row.State != "succeeded" {
		t.Fatal("confirmed delivery did not reach the waiting caller", row, err)
	}
	second = build("oci")
	p = pick(second)
	if ok, err := s.AdvancePublication(ctx, p, false); !ok || err != nil {
		t.Fatal(ok, err)
	}
	execSQL(t, s, "UPDATE builds SET deadline_at=clock_timestamp()-interval '46 seconds',next_run_at=clock_timestamp() WHERE id=$1", second)
	if _, err = s.NextPublication(ctx, scope); !errors.Is(err, ErrNoExecution) {
		t.Fatal(err)
	}
	row, err = s.GetBuild(ctx, scope, second)
	if err != nil || row.State != "failed" || !strings.Contains(row.Error, "quarantined") {
		t.Fatal(row, err)
	}
	third := build("oci")
	if _, err = s.NextPublication(ctx, scope); !errors.Is(err, ErrNoExecution) {
		t.Fatal("quarantined target writable", third, err)
	}
	execSQL(t, s, "UPDATE builds SET next_run_at=clock_timestamp() WHERE id=$1", second)
	p = pick(second)
	if !p.ReconcileOnly {
		t.Fatal("missing read-only reconciliation")
	}
	if ok, err := s.AdvancePublication(ctx, p, false); err != nil || ok {
		t.Fatal("late PUT authorized", ok, err)
	}
	if ok, err := s.AdvancePublication(ctx, p, true); err != nil || !ok {
		t.Fatal("late receipt rejected", ok, err)
	}
	if p = pick(third); p.Phase != "selected" {
		t.Fatal(p)
	}

}

func TestAdoptOnlyCurrentOrphanedAttempt(t *testing.T) {
	s := openTestStore(t, testDSN(t))
	s.EnablePushExecution()
	registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
	ctx := t.Context()
	id := executorBuild(t, s, "adopt", "oci", true, 0)
	l := claimExecutor(t, s, "adopt", id, "owner", "w")
	if err := s.StartSolve(ctx, l, "oci"); err != nil {
		t.Fatal(err)
	}
	execSQL(t, s, "UPDATE builds SET lease_until=clock_timestamp() WHERE id=$1", id)
	if n, err := s.ReapExecutions(ctx, "adopt", 1); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	p, err := s.ExpiredPush(ctx, "adopt")
	if err != nil || p.Ref != l.SolveRef("oci") {
		t.Fatal(p, err)
	}
	if err = s.RecoverPush(ctx, p, nil); err != nil {
		t.Fatal(err)
	}
	row, err := s.GetBuild(ctx, "adopt", id)
	if err != nil || row.State != "running" {
		t.Fatal(row, err)
	}
	out := Publication{Stage: "oci", Source: "private", Target: "final", Digest: "sha256:" + strings.Repeat("b", 64)}
	stale := p
	stale.Generation++
	if err = s.RecoverPush(ctx, stale, &out); !errors.Is(err, ErrLeaseLost) {
		t.Fatal("accepted stale proof", err)
	}
	if err = s.RecoverPush(ctx, p, &out); err != nil {
		t.Fatal(err)
	}
	if err = s.RecoverPush(ctx, p, &out); !errors.Is(err, ErrLeaseLost) {
		t.Fatal("duplicate adoption", err)
	}
	var solves, debt int
	if err = s.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM execution_solves WHERE build_id=$1),(SELECT count(*) FROM execution_suspects WHERE build_id=$1)", id).Scan(&solves, &debt); err != nil || solves != 1 || debt != 1 {
		t.Fatal(solves, debt, err)
	}
}

func TestReportedExportFailureRecovery(t *testing.T) {
	for _, scenario := range []string{"missing", "retry", "late manifest", "deadline"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			s := openTestStore(t, testDSN(t))
			s.EnablePushExecution()
			registerExecutors(t, s, 1, executorWorker("w", "node", 1, 1))
			retry := 0
			if scenario == "retry" {
				retry = 1
			}
			id := executorBuild(t, s, "scope", "both", true, retry)
			l := claimExecutor(t, s, "scope", id, "owner", "w")
			if err := s.StartSolve(ctx, l, "oci"); err != nil {
				t.Fatal(err)
			}
			if err := s.ObserveExecutionSolve(ctx, l, "oci", "original"); err != nil {
				t.Fatal(err)
			}
			if err := s.RecordExportFailure(ctx, l, "oci", "replaced", ExportFailed, nil); !errors.Is(err, ErrLeaseLost) {
				t.Fatal("wrong worker", err)
			}
			info := &BuildFailureInfo{Code: "acr_transport", Phase: "push", RegistryError: true}
			if err := s.RecordExportFailure(ctx, l, "oci", "original", ExportRegistryAuthTLS, info); err != nil {
				t.Fatal(err)
			}
			if err := s.RenewExecution(ctx, l, time.Minute); !errors.Is(err, ErrLeaseLost) {
				t.Fatal("old lease renewed", err)
			}
			pick := func() ExpiredPush {
				t.Helper()
				execSQL(t, s, "UPDATE builds SET next_run_at=clock_timestamp() WHERE id=$1", id)
				p, err := s.ExpiredPush(ctx, "scope")
				if err != nil || p.ID != id || p.Ref != l.SolveRef("oci") || p.ObservedWorker != "original" {
					t.Fatal(p, err)
				}
				return p
			}
			p := pick()
			if err := s.RecoverMissingPush(ctx, p, true); err != nil {
				t.Fatal(err)
			}
			expect := func(state string) {
				t.Helper()
				b, err := s.GetBuild(ctx, "scope", id)
				if err != nil || b.State != state {
					t.Fatal(b, err)
				}
				if state == "failed" {
					if b.FailureInfo == nil || *b.FailureInfo != *info {
						t.Fatalf("missing failure evidence: %+v", b.FailureInfo)
					}
				} else if b.FailureInfo != nil {
					t.Fatalf("exposed tentative failure while %s", state)
				}
			}
			expect("running")
			if pick().CheckWorker {
				t.Fatal("window ended before grace")
			}
			execSQL(t, s, "UPDATE execution_solves SET manifest_missing_since=clock_timestamp()-interval '16 seconds' WHERE build_id=$1", id)
			p = pick()
			if p.RetiredWorker {
				t.Fatal("live worker marked retired")
			}
			execSQL(t, s, "INSERT INTO executor_retired_workers(uid) VALUES ($1)", l.Worker.UID)
			if !pick().RetiredWorker {
				t.Fatal("retirement not attributed to original attempt")
			}
			if !p.CheckWorker {
				t.Fatal("ended window was ignored")
			}
			if err := s.RecoverMissingPush(ctx, p, false); err != nil {
				t.Fatal(err)
			}
			expect("running")
			stale := p
			stale.Ref = "other"
			if err := s.RecoverMissingPush(ctx, stale, true); !errors.Is(err, ErrLeaseLost) {
				t.Fatal("stale ref accepted", err)
			}
			switch scenario {
			case "missing", "retry":
				if err := s.RecoverMissingPush(ctx, p, true); err != nil {
					t.Fatal(err)
				}
				var remaining int
				if err := s.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM execution_attempts WHERE build_id=$1 AND finished_at IS NULL)+(SELECT count(*) FROM execution_suspects WHERE build_id=$1)", id).Scan(&remaining); err != nil || remaining != 0 {
					t.Fatal("worker capacity", remaining, err)
				}
				if retry == 0 {
					expect("failed")
					b, _ := s.GetBuild(ctx, "scope", id)
					if b.Error != "oci export: "+ExportRegistryAuthTLS {
						t.Fatal(b.Error)
					}
				} else {
					expect("queued")
					worker := executorWorker("replacement", "node", 1, 1)
					worker.Addr = l.Worker.Addr
					registerExecutors(t, s, 1, worker)
					next := claimExecutor(t, s, "scope", id, "next", worker.UID)
					if next.Generation != l.Generation+1 {
						t.Fatal(next)
					}
					if err := s.StartSolve(ctx, next, "oci"); err != nil {
						t.Fatal(err)
					}
				}
			case "late manifest":
				out := Publication{Stage: "oci", Source: p.Ref, Target: "final", Digest: "sha256:" + strings.Repeat("a", 64)}
				if err := s.RecoverPush(ctx, p, &out); err != nil {
					t.Fatal(err)
				}
				if err := s.RecoverMissingPush(ctx, p, true); !errors.Is(err, ErrLeaseLost) {
					t.Fatal("late negative raced checkpoint", err)
				}
				expect("queued")
				var n int
				if err := s.pool.QueryRow(ctx, "SELECT count(*) FROM execution_outputs WHERE build_id=$1 AND digest=$2", id, out.Digest).Scan(&n); err != nil || n != 1 {
					t.Fatal(n, err)
				}
			case "deadline":
				execSQL(t, s, "UPDATE builds SET deadline_at=clock_timestamp() WHERE id=$1", id)
				if _, err := s.ReapExecutions(ctx, "scope", 1); err != nil {
					t.Fatal(err)
				}
				b, err := s.GetBuild(ctx, "scope", id)
				if err != nil || b.State != "canceled" || b.FailureInfo != nil || !strings.Contains(b.Error, ExportRegistryAuthTLS) {
					t.Fatal(b, err)
				}
			}
		})
	}
}

func TestDirectPublicationFencesGenerationAndRecoversSending(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	s.EnablePushExecution()
	registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
	const scope = "direct"
	seal := func() *ExecutionLease {
		id := executorBuild(t, s, scope, "both", true, 0)
		l := claimExecutor(t, s, scope, id, "exec", "w")
		for _, stage := range []string{"oci", "nydus"} {
			if err := s.StartSolve(ctx, l, stage); err != nil {
				t.Fatal(err)
			}
			if err := s.SealOutput(ctx, l, Publication{Stage: stage, Source: l.SolveRef(stage), Target: stage, Digest: "sha256:" + strings.Repeat("a", 64)}); err != nil {
				t.Fatal(err)
			}
		}
		// Recovery polls cannot pick this build. Its own executor can publish immediately.
		execSQL(t, s, "UPDATE builds SET next_run_at=deadline_at WHERE id=$1", id)
		return l
	}
	first := seal()
	if _, err := s.NextPublication(ctx, scope); !errors.Is(err, ErrNoExecution) {
		t.Fatal(err)
	}
	stale := *first
	stale.Generation--
	if _, err := s.PublicationForExecution(ctx, &stale); !errors.Is(err, ErrNoExecution) {
		t.Fatal(err)
	}
	oci, err := s.PublicationForExecution(ctx, first)
	if err != nil || oci.Stage != "oci" {
		t.Fatal(oci, err)
	}
	if send, err := s.AdvancePublication(ctx, oci, false); err != nil || !send {
		t.Fatal(send, err)
	}

	// A second build can already use the only worker, but targets remain reserved as a set.
	second := seal()
	if _, err := s.PublicationForExecution(ctx, second); !errors.Is(err, ErrNoExecution) {
		t.Fatal(err)
	}
	execSQL(t, s, "UPDATE builds SET next_run_at=clock_timestamp() WHERE id=$1", first.Build.ID)
	armed, err := s.NextPublication(ctx, scope)
	if err != nil || armed.ID != first.Build.ID || armed.Phase != "sending" {
		t.Fatal(armed, err)
	}
	if send, err := s.AdvancePublication(ctx, oci, false); err != nil || send {
		t.Fatal("duplicate send", send, err)
	}
	if ok, err := s.AdvancePublication(ctx, armed, true); err != nil || !ok {
		t.Fatal(ok, err)
	}
	nydus, err := s.PublicationForExecution(ctx, first)
	if err != nil || nydus.Stage != "nydus" {
		t.Fatal(nydus, err)
	}
	if ok, err := s.AdvancePublication(ctx, nydus, true); err != nil || !ok {
		t.Fatal(ok, err)
	}
	row, err := s.GetBuild(ctx, scope, first.Build.ID)
	if err != nil || row.State != "succeeded" {
		t.Fatal(row, err)
	}
	if _, err := s.PublicationForExecution(ctx, second); err != nil {
		t.Fatal(err)
	}
}

func TestPublicationLockOnlyBlocksIntersectingTargets(t *testing.T) {
	ctx := t.Context()
	store := openTestStore(t, testDSN(t))
	store.EnablePushExecution()
	registerExecutors(t, store, 1, executorWorker("w", "n", 1, 1))
	seal := func(target string) *ExecutionLease {
		t.Helper()
		id := executorBuild(t, store, "targets", "oci", true, 0)
		l := claimExecutor(t, store, "targets", id, "owner", "w")
		if err := store.StartSolve(ctx, l, "oci"); err != nil {
			t.Fatal(err)
		}
		if err := store.SealOutput(ctx, l, Publication{Stage: "oci", Source: l.SolveRef("oci"), Target: target, Digest: "sha256:" + strings.Repeat("a", 64)}); err != nil {
			t.Fatal(err)
		}
		return l
	}
	a, b := seal("independent"), seal("contended")
	holder, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback(ctx)
	if _, err := holder.Exec(ctx, "SELECT pg_advisory_xact_lock_shared(1204437221,4)"); err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('contended',0))"); err != nil {
		t.Fatal(err)
	}
	if p, err := store.PublicationForExecution(ctx, a); err != nil || p.ID != a.Build.ID {
		t.Fatal(p, err)
	}
	expectWait := func(l *ExecutionLease) {
		t.Helper()
		op, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		defer cancel()
		if _, err := store.PublicationForExecution(op, l); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected a conflicting reservation to wait, got %v", err)
		}
	}
	expectWait(b)
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Existing single-lock publishers remain exclusive during a rolling deployment.
	older, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer older.Rollback(ctx)
	if _, err := older.Exec(ctx, "SELECT pg_advisory_xact_lock(1204437221,4)"); err != nil {
		t.Fatal(err)
	}
	expectWait(b)
	if err := older.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if p, err := store.PublicationForExecution(ctx, b); err != nil || p.ID != b.Build.ID {
		t.Fatal(p, err)
	}
}

// An expired owner is distinct from a failed command. Only a confirmed ended
// Solve with a persistently missing private tag may recover once at retry=0.
func TestAbandonedPushRecoveryBound(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	s.EnablePushExecution()
	registerExecutors(t, s, 1, executorWorker("w", "node", 1, 1))
	id := executorBuild(t, s, "scope", "nydus", true, 0)
	for i := 0; i < 2; i++ {
		l := claimExecutor(t, s, "scope", id, "owner", "w")
		if err := s.StartSolve(ctx, l, "nydus"); err != nil {
			t.Fatal(err)
		}
		if err := s.ObserveExecutionSolve(ctx, l, "nydus", "original"); err != nil {
			t.Fatal(err)
		}
		execSQL(t, s, "UPDATE builds SET lease_until=now()-interval '1 second', next_run_at=now() WHERE id=$1", id)
		p, err := s.ExpiredPush(ctx, "scope")
		if err != nil || p.CheckWorker {
			t.Fatal(p, err)
		}
		if err = s.RecoverMissingPush(ctx, p, true); err != nil {
			t.Fatal(err)
		}
		execSQL(t, s, "UPDATE execution_solves SET manifest_missing_since=now()-interval '16 seconds' WHERE build_id=$1 AND finished_at IS NULL", id)
		execSQL(t, s, "UPDATE builds SET next_run_at=now() WHERE id=$1", id)
		p, err = s.ExpiredPush(ctx, "scope")
		if err != nil || !p.CheckWorker {
			t.Fatal(p, err)
		}
		if err = s.RecoverMissingPush(ctx, p, false); err != nil {
			t.Fatal(err)
		}
		b, err := s.GetBuild(ctx, "scope", id)
		if err != nil || b.State != "running" {
			t.Fatal(b, err)
		}
		if err = s.RecoverMissingPush(ctx, p, true); err != nil {
			t.Fatal(err)
		}
		b, err = s.GetBuild(ctx, "scope", id)
		if err != nil || b.State != []string{"queued", "failed"}[i] {
			t.Fatal(b, err)
		}
		if err = s.RecoverMissingPush(ctx, p, true); !errors.Is(err, ErrLeaseLost) {
			t.Fatal(err)
		}
	}
}
