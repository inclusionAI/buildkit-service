package durable

import (
	"errors"
	"strings"
	"testing"
)

func TestDirectPushTakeover(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	s.EnableDirectPushExecution()
	registerExecutors(t, s, 3, executorWorker("w", "n", 3, 3))
	const scope = "direct"
	id := executorBuild(t, s, scope, "both", true, 0)
	l := claimExecutor(t, s, scope, id, "first", "w")
	if err := s.StartSolve(ctx, l, "oci"); err != nil {
		t.Fatal(err)
	}
	const target = "reg.test/a:t"
	p := Publication{Stage: "oci", Source: target, Target: target, Digest: "sha256:" + strings.Repeat("a", 64)}
	if err := s.SealOutput(ctx, l, p); err != nil {
		t.Fatal(err)
	}
	if err := s.StartSolve(ctx, l, "nydus"); err != nil {
		t.Fatal(err)
	}
	execSQL(t, s, "UPDATE builds SET lease_until=clock_timestamp() WHERE id=$1", id)
	if n, err := s.ReapExecutions(ctx, scope, 4); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if err := s.FinishExecution(ctx, l, ExecutionSucceeded, "", 0); !errors.Is(err, ErrLeaseLost) {
		t.Fatal(err)
	}
	next := claimExecutor(t, s, scope, id, "second", "w")
	if !next.CompletedOCI || next.OCISource != target || next.OCIDigest != p.Digest {
		t.Fatal(next)
	}
	if err := s.StartSolve(ctx, next, "nydus"); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishExecution(ctx, next, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	var ok bool
	if err := s.pool.QueryRow(ctx, "SELECT state='succeeded' AND NOT publishing AND NOT publication_unknown AND NOT EXISTS(SELECT 1 FROM publication_targets WHERE build_id=$1) FROM builds WHERE id=$1", id).Scan(&ok); err != nil || !ok {
		t.Fatal(ok, err)
	}
}

func TestDirectPushCancelAfterSolve(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	s.EnableDirectPushExecution()
	registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
	id := executorBuild(t, s, "direct", "oci", true, 1)
	l := claimExecutor(t, s, "direct", id, "owner", "w")
	if err := s.StartSolve(ctx, l, "oci"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RequestCancel(ctx, "direct", id); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishExecution(ctx, l, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	b, err := s.GetBuild(ctx, "direct", id)
	if err != nil || b.State != "canceled" {
		t.Fatal(err, b)
	}
}

func TestDirectPushNoQuarantineOrEndlessTakeover(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	s.EnableDirectPushExecution()
	registerExecutors(t, s, 4, executorWorker("w", "n", 4, 4))
	id := executorBuild(t, s, "direct", "nydus", true, 0)
	for i := 0; i < 2; i++ {
		l := claimExecutor(t, s, "direct", id, "owner", "w")
		if err := s.StartSolve(ctx, l, "nydus"); err != nil {
			t.Fatal(err)
		}
		execSQL(t, s, "UPDATE builds SET lease_until=clock_timestamp() WHERE id=$1", id)
		if n, err := s.ReapExecutions(ctx, "direct", 1); n != 1 || err != nil {
			t.Fatal(n, err)
		}
	}
	b, err := s.GetBuild(ctx, "direct", id)
	if err != nil || b.State != "failed" {
		t.Fatal(b, err)
	}
	// A historical lock on the same tag must not block fresh delivery.
	execSQL(t, s, "INSERT INTO publication_targets(target,build_id) SELECT image,id FROM builds WHERE id=$1", id)
	next := executorBuild(t, s, "direct", "nydus", true, 0)
	execSQL(t, s, "UPDATE builds SET image=(SELECT image FROM builds WHERE id=$1) WHERE id=$2", id, next)
	l := claimExecutor(t, s, "direct", next, "other", "w")
	if err := s.StartSolve(ctx, l, "nydus"); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishExecution(ctx, l, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	b, err = s.GetBuild(ctx, "direct", next)
	if err != nil || b.State != "succeeded" {
		t.Fatal(b, err)
	}
}

func TestDirectPushRegistryRetry(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	s.EnableDirectPushExecution()
	registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
	for _, retry := range []int{0, 1} {
		id := executorBuild(t, s, "direct", "oci", true, retry)
		lease := claimExecutor(t, s, "direct", id, "first", "w")
		if err := s.StartSolve(ctx, lease, "oci"); err != nil {
			t.Fatal(err)
		}
		if err := s.FinishExecution(ctx, lease, ExportRetryOutcome(ExportRegistryInternal), "oci export: "+ExportRegistryInternal, 0); err != nil {
			t.Fatal(err)
		}
		b, err := s.GetBuild(ctx, "direct", id)
		if err != nil {
			t.Fatal(err)
		}
		if retry == 0 {
			if b.State != "failed" {
				t.Fatal(b.State)
			}
			continue
		}
		if b.State != "queued" {
			t.Fatal(b.State)
		}
		execSQL(t, s, "UPDATE builds SET next_run_at=clock_timestamp() WHERE id=$1", id)
		next := claimExecutor(t, s, "direct", id, "second", "w")
		if err := s.StartSolve(ctx, next, "oci"); err != nil {
			t.Fatal(err)
		}
		if err := s.FinishExecution(ctx, next, ExecutionSucceeded, "", 0); err != nil {
			t.Fatal(err)
		}
		if b, err := s.GetBuild(ctx, "direct", id); err != nil || b.State != "succeeded" {
			t.Fatal(err, b)
		}
	}
}
