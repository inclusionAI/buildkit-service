package durable

import "testing"

func TestScopeWorkDistinguishesDurableDrainFromPodReplacement(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
	id := executorBuild(t, s, "trial", "oci", false, 0)
	executorBuild(t, s, "other", "oci", false, 0)
	check := func(want ScopeWork) {
		t.Helper()
		got, err := s.ScopeWork(ctx, "trial")
		if err != nil || got != want || got.Idle() != (want == (ScopeWork{})) {
			t.Fatal(got, want, err)
		}
	}
	check(ScopeWork{Queued: 1})
	l := claimExecutor(t, s, "trial", id, "owner", "w")
	if err := s.StartSolve(ctx, l, "oci"); err != nil {
		t.Fatal(err)
	}
	check(ScopeWork{Running: 1})
	if err := s.FinishExecution(ctx, l, ExecutionUncertain, "disconnected", 0); err != nil {
		t.Fatal(err)
	}
	check(ScopeWork{SuspectSolves: 1})
	execSQL(t, s, "DELETE FROM execution_suspects WHERE build_id=$1", id)
	check(ScopeWork{})
	execSQL(t, s, "UPDATE builds SET state='running',publishing=true WHERE id=$1", id)
	check(ScopeWork{Publishing: 1})
	execSQL(t, s, "UPDATE builds SET state='failed',publishing=false,publication_unknown=true WHERE id=$1", id)
	check(ScopeWork{UnknownPublications: 1})
}
