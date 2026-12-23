package durable

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

func TestQueueBudgetAcrossIntakeServers(t *testing.T) {
	ctx := context.Background()
	first, files := openAdmission(t)
	first.MaxQueuedBuilds, first.MaxQueuedBytes, first.MaxUploadBytes = 2, 19, 12
	other := *first
	other.Store = openTestStore(t, first.Store.pool.Config().ConnConfig.ConnString())
	r, w := io.Pipe()
	defer w.Close()
	done := make(chan error, 1)
	var firstRecord *BuildRecord
	go func() {
		var err error
		firstRecord, _, err = first.Submit(ctx, SubmitRequest{Zip: r, ZipBytes: -1})
		done <- err
	}()
	if _, err := w.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	submit := func(body string) (*BuildRecord, error) {
		rec, _, err := other.Submit(ctx, SubmitRequest{Zip: strings.NewReader(body), ZipBytes: int64(len(body))})
		return rec, err
	}
	if _, err := submit("12345678"); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("unknown length must reserve 12 bytes: %v", err)
	}
	w.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	second, err := submit("12345678")
	if err != nil {
		t.Fatalf("actual 3 bytes must replace reservation: %v", err)
	}
	if _, err := submit("x"); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("two queued builds should fill count: %v", err)
	}
	if _, err := other.Store.RequestCancel(ctx, first.EntryScope, firstRecord.ID); err != nil {
		t.Fatal(err)
	}
	// Cancel releases queue capacity immediately, even while ZIP is retained.
	if err := files.Verify(FileRef{StoreID: firstRecord.FileStoreID, Key: firstRecord.ObjectKey, Bytes: firstRecord.FileBytes, SHA256: firstRecord.SHA256}); err != nil {
		t.Fatal(err)
	}
	if _, err := submit("x"); err != nil {
		t.Fatal(err)
	}
	if _, err := other.Store.pool.Exec(ctx, "UPDATE builds SET state='running' WHERE id=$1", second.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := submit("y"); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("executor handoff must preserve the reservation: %v", err)
	}
}

func TestAdmissionRetainsCapacityThroughExecutionAndRetry(t *testing.T) {
	ctx := t.Context()
	a, _ := openAdmission(t)
	a.MaxQueuedBuilds, a.MaxQueuedBytes = 1, 3
	other := *a
	other.Store = openTestStore(t, a.Store.pool.Config().ConnConfig.ConnString())
	registerExecutors(t, other.Store, 1, executorWorker("w", "n", 1, 1))
	submit := func(server *Admission) (*BuildRecord, error) {
		rec, _, err := server.Submit(ctx, SubmitRequest{Zip: strings.NewReader("zip"), ZipBytes: 3, ImageType: "oci", Options: []byte(`{"retry":1,"retry_interval_seconds":0}`)})
		return rec, err
	}
	job, err := submit(a)
	if err != nil {
		t.Fatal(err)
	}
	checkFull := func(phase string) {
		t.Helper()
		if _, err := submit(&other); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("admitted another job while %s: %v", phase, err)
		}
		if err := other.Store.QueueReady(ctx, 1, 0); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("count while %s: %v", phase, err)
		}
		if err := other.Store.QueueReady(ctx, 0, 3); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("bytes while %s: %v", phase, err)
		}
	}
	first := claimExecutor(t, other.Store, a.EntryScope, job.ID, "first", "w")
	if err := other.Store.StartSolve(ctx, first, "oci"); err != nil {
		t.Fatal(err)
	}
	checkFull("running")
	if err := other.Store.FinishExecution(ctx, first, ExecutionRetry, "transient failure", 0); err != nil {
		t.Fatal(err)
	}
	checkFull("requeued")
	second := claimExecutor(t, a.Store, a.EntryScope, job.ID, "second", "w")
	if err := a.Store.StartSolve(ctx, second, "oci"); err != nil {
		t.Fatal(err)
	}
	if err := a.Store.FinishExecution(ctx, second, ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(&other); err != nil {
		t.Fatalf("terminal job still held capacity: %v", err)
	}
}

func TestConcurrentQueueReservationsAreAtomic(t *testing.T) {
	ctx := context.Background()
	a, _ := openAdmission(t)
	a.MaxQueuedBuilds, a.MaxQueuedBytes = 2, 2
	start := make(chan struct{})
	results := make(chan error, 12)
	for i := 0; i < cap(results); i++ {
		go func() {
			<-start
			_, _, err := a.Submit(ctx, SubmitRequest{Zip: strings.NewReader("a"), ZipBytes: 1})
			results <- err
		}()
	}
	close(start)
	n := 0
	for i := 0; i < cap(results); i++ {
		err := <-results
		if err == nil {
			n++
		} else if !errors.Is(err, ErrQueueFull) {
			t.Fatal(err)
		}
	}
	if n != 2 {
		t.Fatalf("accepted %d, want 2", n)
	}
}

type unavailableCleanup struct{ ObjectStore }

func (unavailableCleanup) DeleteCommitted(context.Context, FileRef) error {
	return errors.New("storage unavailable")
}

func TestTerminalRetentionRecoversCleanupAfterCrash(t *testing.T) {
	ctx := context.Background()
	a, files := openAdmission(t)
	a.KeepTTL = time.Hour
	task, zip, err := a.Submit(ctx, SubmitRequest{Zip: strings.NewReader("zip"), ZipBytes: 3})
	if err != nil {
		t.Fatal(err)
	}
	logRef, err := files.Put(ctx, "log-"+task.ID, strings.NewReader("log"), 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Store.pool.Exec(ctx, `INSERT INTO build_log_chunks VALUES($1,1,1,$2,$3,$4,$5)`, task.ID, logRef.StoreID, logRef.Key, logRef.Bytes, logRef.SHA256); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Store.RequestCancel(ctx, a.EntryScope, task.ID); err != nil {
		t.Fatal(err)
	}
	if id, err := a.GCOne(ctx); id != "" || err != nil {
		t.Fatalf("premature GC: %q %v", id, err)
	}
	if _, err := a.Store.pool.Exec(ctx, "UPDATE builds SET finished_at=now()-interval '2 hours' WHERE id=$1", task.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Store.GetBuild(ctx, a.EntryScope, task.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired task still visible: %v", err)
	}
	if rows, err := a.Store.ListBuilds(ctx, a.EntryScope, 10); err != nil || len(rows) != 0 {
		t.Fatalf("expired list: %v %v", rows, err)
	}

	// Local metadata retirement and both object references must survive loss
	// of the collector before it attempts any remote deletion.
	if id, err := a.Store.retireOne(ctx, a.EntryScope); id != task.ID || err != nil {
		t.Fatalf("retire: %q %v", id, err)
	}
	restarted := *a
	restarted.Store = openTestStore(t, a.Store.pool.Config().ConnConfig.ConnString())
	restarted.Fleet = unavailableCleanup{a.Fleet}
	if _, err := restarted.GCOne(ctx); err == nil {
		t.Fatal("expected failed deletion")
	}
	if _, err := a.Store.pool.Exec(ctx, "UPDATE durable_file_gc SET next_try_at=now() WHERE build_id=$1", task.ID); err != nil {
		t.Fatal(err)
	}
	restarted.Fleet = files
	for i := 0; i < 2; i++ {
		if id, err := restarted.GCOne(ctx); id != task.ID || err != nil {
			t.Fatalf("retry: %q %v", id, err)
		}
	}
	for _, ref := range []FileRef{zip, logRef} {
		if err := files.Verify(ref); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("retired file survived: %s %v", ref.Key, err)
		}
	}
	for _, table := range []string{"uploads", "builds", "build_log_chunks", "durable_file_gc"} {
		var count int
		if err := a.Store.pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&count); err != nil || count != 0 {
			t.Fatalf("%s records: %d %v", table, count, err)
		}
	}
}

func TestUnclaimedDeadlineReleasesQueue(t *testing.T) {
	ctx := context.Background()
	a, _ := openAdmission(t)
	a.KeepTTL = time.Hour
	a.MaxQueuedBuilds = 1
	task, _, err := a.Submit(ctx, SubmitRequest{ZipBytes: 1, Zip: strings.NewReader("1")})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Store.QueueReady(ctx, 1, 0); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("queue unexpectedly ready: %v", err)
	}
	if _, err := a.Store.pool.Exec(ctx, "UPDATE builds SET deadline_at=now()-interval '1 second' WHERE id=$1", task.ID); err != nil {
		t.Fatal(err)
	}
	if id, err := a.GCOne(ctx); id != task.ID || err != nil {
		t.Fatalf("expire queued %q: %v", id, err)
	}
	if err := a.Store.QueueReady(ctx, 1, 0); err != nil {
		t.Fatalf("did not release queue: %v", err)
	}
	rec, err := a.Store.GetBuild(ctx, a.EntryScope, task.ID)
	if err != nil || rec.State != "canceled" || rec.Error != "context deadline exceeded" {
		t.Fatalf("timeout record: %+v %v", rec, err)
	}
}

func TestSucceededInputRemovedBeforeStateAndLogs(t *testing.T) {
	ctx := context.Background()
	a, files := openAdmission(t)
	a.KeepTTL = 30 * time.Minute
	task, input, err := a.Submit(ctx, SubmitRequest{Zip: strings.NewReader("zip"), ZipBytes: 3})
	if err != nil {
		t.Fatal(err)
	}
	logRef, err := files.Put(ctx, "log-"+task.ID, strings.NewReader("log"), 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Store.pool.Exec(ctx, "INSERT INTO build_log_chunks VALUES($1,1,1,$2,$3,$4,$5)", task.ID, logRef.StoreID, logRef.Key, logRef.Bytes, logRef.SHA256); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Store.pool.Exec(ctx, "UPDATE builds SET state='succeeded',finished_at=now() WHERE id=$1", task.ID); err != nil {
		t.Fatal(err)
	}
	other := *a
	other.EntryScope = "other-fleet"
	other.Fleet = mustFleet(t, mustShard(t, input.StoreID, t.TempDir()))
	if id, err := other.GCOne(ctx); err != nil || id != "" {
		t.Fatalf("foreign fleet claimed deletion: id=%s err=%v", id, err)
	}
	if err := files.Verify(input); err != nil {
		t.Fatal(err)
	}
	if id, err := a.GCOne(ctx); id != task.ID || err != nil {
		t.Fatalf("source cleanup: %q %v", id, err)
	}
	if err := files.Verify(input); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected deleted input: %v", err)
	}
	if _, err := a.Store.GetBuild(ctx, a.EntryScope, task.ID); err != nil {
		t.Fatal(err)
	}
	if err := files.Verify(logRef); err != nil {
		t.Fatal(err)
	}
}
