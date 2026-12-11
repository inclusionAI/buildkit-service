package durable

import (
	"context"
	"testing"
	"time"
)

// A crashed waiter may be discovered after an executor already claimed or
// finished its build. Only a queued build can be finalized by the HTTP service.
func TestHTTPWaitExpiryFencesOwnerAndPreservesExecutorResult(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, testDSN(t))
	files := mustFleet(t, mustShard(t, "wait-test", t.TempDir()))
	for _, state := range []string{"queued", "running", "succeeded"} {
		_, commit := reservePayload(t, store, files, newBuildID(t), []byte("sync"))
		commit.SyncWaitToken = newBuildID(t)
		commit.SyncWaitTTL = time.Minute
		record, err := store.CommitUpload(ctx, commit)
		if err != nil {
			t.Fatal(err)
		}
		renew, err := store.RenewHTTPWait(ctx, record.ID, "other-owner", time.Minute)
		if err != nil || renew {
			t.Fatalf("unrelated owner was able to renew: %v, %v", renew, err)
		}
		if state != "queued" {
			_, err = store.pool.Exec(ctx, `UPDATE builds SET state=$2,
				finished_at=CASE WHEN $2='succeeded' THEN now() ELSE NULL END WHERE id=$1`, record.ID, state)
			if err != nil {
				t.Fatal(err)
			}
		}
		_, err = store.pool.Exec(ctx, `UPDATE builds SET sync_wait_expires_at=clock_timestamp()-interval '1 second'
			WHERE id=$1 AND sync_wait_token IS NOT NULL`, record.ID)
		if err != nil {
			t.Fatal(err)
		}
		renew, err = store.RenewHTTPWait(ctx, record.ID, commit.SyncWaitToken, time.Minute)
		if err != nil || renew {
			t.Fatalf("expired or terminal lease renewed: %v, %v", renew, err)
		}
		_, err = store.ExpireHTTPWaits(ctx, 64)
		if err != nil {
			t.Fatal(err)
		}
		got, err := store.GetBuild(ctx, "compat-test", record.ID)
		if err != nil {
			t.Fatal(err)
		}
		want := state
		if state == "queued" {
			want = "canceled"
		}
		if got.State != want || !record.DeadlineAt.Equal(got.DeadlineAt) || (got.CancelRequested != nil) != (state != "succeeded") {
			t.Fatalf("state=%s result=%+v", state, got)
		}
	}
}

func TestTerminalWaitSurvivesZeroRetentionGC(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	files := mustFleet(t, mustShard(t, "wait", t.TempDir()))
	_, c := reservePayload(t, s, files, newBuildID(t), []byte("x"))
	c.SyncWaitToken = newBuildID(t)
	c.SyncWaitTTL = time.Minute
	b, err := s.CommitUpload(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.pool.Exec(ctx, "update builds set keep_for=interval '0',state='succeeded',finished_at=now() where id=$1", b.ID); err != nil {
		t.Fatal(err)
	}
	if id, err := s.retireOne(ctx, b.EntryScope); err != nil || id != "" {
		t.Fatalf("retired %q: %v", id, err)
	}
	if _, err = s.GetBuild(ctx, b.EntryScope, b.ID); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err = s.GetHTTPWaitBuild(ctx, b.EntryScope, b.ID, "other"); err != ErrNotFound {
		t.Fatal(err)
	}
	got, err := s.GetHTTPWaitBuild(ctx, b.EntryScope, b.ID, c.SyncWaitToken)
	if err != nil || got.State != "succeeded" {
		t.Fatalf("terminal read %v %v", got, err)
	}
}
