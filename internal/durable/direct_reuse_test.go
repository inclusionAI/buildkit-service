package durable

import (
	"strings"
	"sync"
	"testing"
)

func TestDirectReuse(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	s.EnableDirectPushExecution()
	registerExecutors(t, s, 20, executorWorker("w", "n", 20, 20))
	const scope = "reuse"
	makeLease := func() *ExecutionLease {
		id := executorBuild(t, s, scope, "oci", true, 0)
		execSQL(t, s, "UPDATE builds SET image='reg.test/a:t',routed_target='reg.test/a:t' WHERE id=$1", id)
		return claimExecutor(t, s, scope, id, id, "w")
	}
	a, b, c, d, e := makeLease(), makeLease(), makeLease(), makeLease(), makeLease()
	var wg sync.WaitGroup
	var first, second DirectReceipt
	for l, p := range map[*ExecutionLease]*DirectReceipt{a: &first, b: &second} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var err error
			*p, err = s.JoinDirect(ctx, l, "key")
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if first.ID == "" || first.ID != second.ID {
		t.Fatal(first, second)
	}
	if first.ID == b.Build.ID {
		a, b = b, a
	}
	if err := s.StartSolve(ctx, a, "oci"); err != nil {
		t.Fatal(err)
	}
	r := first
	r.Digest = "sha256:" + strings.Repeat("a", 64)
	if err := s.RecordDirect(ctx, r, r.Digest); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.FinishDirectReuse(ctx, b, r); err != nil || ok {
		t.Fatal("uncommitted leader", ok, err)
	}
	if err := s.FinishExecution(ctx, a, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	if got, err := s.DirectStatus(ctx, r); err != nil || got != r.Digest {
		t.Fatal(got, err)
	}
	bad := r
	bad.Digest += "0"
	if ok, err := s.FinishDirectReuse(ctx, b, bad); err != nil || ok {
		t.Fatal("digest mismatch", ok, err)
	}
	if ok, err := s.FinishDirectReuse(ctx, b, r); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if result, err := s.GetBuild(ctx, scope, b.Build.ID); err != nil || result.State != "succeeded" || result.FinishedAt == nil {
		t.Fatal(result, err)
	}
	if _, err := s.RequestCancel(ctx, scope, c.Build.ID); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.FinishDirectReuse(ctx, c, r); ok || err == nil {
		t.Fatal("cancel", ok, err)
	}
	execSQL(t, s, "UPDATE builds SET routed_target='other.test/a:t' WHERE id=$1", d.Build.ID)
	if ok, err := s.FinishDirectReuse(ctx, d, r); ok || err != nil {
		t.Fatal("wrong route", ok, err)
	}
	if err := s.StartSolve(ctx, d, "oci"); err != nil {
		t.Fatal(err)
	}
	execSQL(t, s, "UPDATE builds SET lease_until=clock_timestamp() WHERE id=$1", e.Build.ID)
	if ok, err := s.FinishDirectReuse(ctx, e, r); ok || err == nil {
		t.Fatal("expired", ok, err)
	}
	late := makeLease()
	if got, err := s.JoinDirect(ctx, late, "key"); err != nil || got.ID != late.Build.ID {
		t.Fatal("historical reuse", got, err)
	}
	if err := s.FinishExecution(ctx, late, ExecutionFailed, "failed", 0); err != nil {
		t.Fatal(err)
	}
	retry := makeLease()
	if got, err := s.JoinDirect(ctx, retry, "key"); err != nil || got.ID != retry.Build.ID {
		t.Fatal("failed leader", got, err)
	}
}
