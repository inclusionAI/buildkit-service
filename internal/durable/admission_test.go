package durable

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func openAdmission(t *testing.T) (*Admission, *Fleet) {
	t.Helper()
	store := openTestStore(t, testDSN(t))
	fleet := mustFleet(t,
		mustShard(t, "store-a", t.TempDir()),
		mustShard(t, "store-b", t.TempDir()))
	admission := &Admission{
		Store:       store,
		Fleet:       fleet,
		EntryScope:  "compat-test",
		UploadTTL:   5 * time.Minute,
		MaxDeadline: 30 * time.Minute,
	}
	return admission, fleet
}

func TestAdmissionSubmitQueuesBuild(t *testing.T) {
	admission, local := openAdmission(t)
	local.Shards()[0].SetHealthy(false)
	payload := []byte("FROM scratch\n")

	rec, ref, err := admission.Submit(context.Background(), SubmitRequest{
		Image:      "registry.example.test/compat/ns:submitted",
		Push:       false,
		TimeoutSec: 900,
		Zip:        bytes.NewReader(payload),
		ZipBytes:   int64(len(payload)),
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if rec.State != "queued" || rec.Image != "registry.example.test/compat/ns:submitted" {
		t.Fatalf("unexpected record: %+v", rec)
	}
	if ref.StoreID != "store-b" || ref.StoreID != rec.FileStoreID || ref.SHA256 != rec.SHA256 {
		t.Fatalf("file reference drifted from the committed build: %+v", ref)
	}
	// An accepted ID must already be queryable with a recoverable input.
	got, err := admission.Store.GetBuild(context.Background(), "compat-test", rec.ID)
	if err != nil {
		t.Fatalf("get submitted build: %v", err)
	}
	if got.ID != rec.ID {
		t.Fatalf("id mismatch: %+v", got)
	}
	// Treat IDs in other entry scopes as unknown for reads and cancellation.
	if _, err := admission.Store.GetBuild(context.Background(), "other-scope", rec.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-scope read must be unknown: %v", err)
	}
	if _, err := admission.Store.RequestCancel(context.Background(), "other-scope", rec.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-scope cancel must be unknown: %v", err)
	}
	rebuilt := mustFleet(t, mustShard(t, "store-a", local.Shards()[0].Dir()), mustShard(t, "store-b", local.Shards()[1].Dir()))
	if err := rebuilt.Verify(FileRef{StoreID: got.FileStoreID, Key: got.ObjectKey, Bytes: got.FileBytes, SHA256: got.SHA256}); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionSubmitRejectsOversizeDeadline(t *testing.T) {
	admission, _ := openAdmission(t)
	_, _, err := admission.Submit(context.Background(), SubmitRequest{
		Image:      "registry.example.test/compat/ns:toolarge",
		Zip:        strings.NewReader("x"),
		ZipBytes:   1,
		TimeoutSec: 99999, // Exceeds MaxDeadline.
	})
	if err == nil || errors.Is(err, ErrUploadGone) {
		t.Fatalf("want deadline rejection, got %v", err)
	}
}

// A failed commit must leave no visible job. The reaper must find the orphan even if placement
// changed.
func TestAdmissionReapCleansOrphanKeyAcrossShards(t *testing.T) {
	admission, local := openAdmission(t)
	id := newBuildID(t)
	payload := []byte("orphan from interrupted commit")
	err := admission.Store.ReserveUpload(context.Background(), UploadReservation{EntryScope: admission.EntryScope,
		BuildID: id, StoreID: "store-orphan-intent", ObjectKey: id,
		ReservedBytes: int64(len(payload)), Image: "r.test/ns:orphan",
		Mode: DefaultBuildMode, ImageType: "nydus", Push: false,
		ExpiresIn: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admission.Fleet.Put(context.Background(), id, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if _, err := admission.Store.pool.Exec(context.Background(),
		`UPDATE uploads SET expires_at = now() - interval '1 second' WHERE build_id = $1`, id); err != nil {
		t.Fatal(err)
	}

	reaped, err := admission.ReapOne(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if reaped != id {
		t.Fatalf("reaped %q, want %q", reaped, id)
	}
	for _, shard := range local.Shards() {
		if removed, err := local.DeleteKey(id); err != nil || removed {
			t.Fatalf("object survived reaping on %s: removed=%v err=%v", shard.ID(), removed, err)
		}
	}
	if _, err := admission.Store.CommitUpload(context.Background(), UploadCommit{BuildID: id}); !errors.Is(err, ErrUploadGone) {
		t.Fatalf("late commit after reap must fail, got %v", err)
	}
}

func TestReaperReclaimsAbandonedLease(t *testing.T) {
	a, local := openAdmission(t)
	ctx := context.Background()
	id := newBuildID(t)
	if err := a.Store.ReserveUpload(ctx, UploadReservation{EntryScope: a.EntryScope, BuildID: id, ObjectKey: id, StoreID: "one", ExpiresIn: time.Minute}); err != nil {
		t.Fatal(err)
	}
	path := local.Shards()[0].pendingPath(id)
	if err := os.WriteFile(path, []byte("interrupted"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Store.pool.Exec(ctx, "UPDATE uploads SET expires_at=now()-interval '1 second' WHERE build_id=$1", id); err != nil {
		t.Fatal(err)
	}
	items, err := a.Store.ReapExpiredUploads(ctx, a.EntryScope, 1)
	if err != nil || len(items) != 1 || items[0].BuildID != id {
		t.Fatalf("claim %s: %+v %v", id, items, err)
	}
	// Simulate process loss immediately after the claim; nothing called Ack.
	if _, err := a.Store.pool.Exec(ctx, "UPDATE uploads SET reap_after=now()-interval '1 second' WHERE build_id=$1", id); err != nil {
		t.Fatal(err)
	}
	got, err := a.ReapOne(ctx)
	if got != id || err != nil {
		t.Fatalf("retry claim %s: %q %v", id, got, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphan pending file: %v", err)
	}
}

func TestMalformedUploadStorageIsReleasedBeforeDeadline(t *testing.T) {
	a, local := openAdmission(t)
	a.UploadTTL = time.Hour
	ctx := context.Background()
	var ref FileRef
	rejected := errors.New("invalid trailing field")
	_, _, err := a.Submit(ctx, SubmitRequest{Zip: strings.NewReader("x"), ZipBytes: 1, Finalize: func(_ context.Context, stored FileRef, _ *SubmitRequest) error { ref = stored; return rejected }})
	if !errors.Is(err, rejected) {
		t.Fatalf("finalize: %v", err)
	}
	if err := local.Verify(ref); err != nil {
		t.Fatalf("expected stored upload: %v", err)
	}
	id, err := a.ReapOne(ctx)
	if err != nil || id == "" {
		t.Fatalf("early reap: %q %v", id, err)
	}
	if err := local.Verify(ref); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("aborted object retained: %v", err)
	}
	var waiting bool
	if err := a.Store.pool.QueryRow(ctx, "SELECT state='reaping' AND reap_after>now() FROM uploads WHERE build_id=$1", id).Scan(&waiting); err != nil || !waiting {
		t.Fatalf("missing final sweep: %t %v", waiting, err)
	}
}

func TestDefaultDeadlineRespectsServiceCap(t *testing.T) {
	admission, _ := openAdmission(t)
	admission.MaxDeadline = 7 * time.Second
	rec, _, err := admission.Submit(t.Context(), SubmitRequest{
		Image: "example.test/local:item", Zip: strings.NewReader("zip"), ZipBytes: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if duration := rec.DeadlineAt.Sub(rec.CreatedAt); duration != 7*time.Second {
		t.Fatalf("deadline = %v", duration)
	}
}

// Without a caller timeout the service maximum bounds both waiting and execution.
func TestAdmissionDefaultDeadlineFollowsMaxDeadline(t *testing.T) {
	admission, _ := openAdmission(t)
	rec, _, err := admission.Submit(context.Background(), SubmitRequest{Zip: strings.NewReader("payload"), ZipBytes: 7})
	if err != nil {
		t.Fatal(err)
	}
	if span := rec.DeadlineAt.Sub(rec.CreatedAt); span < 29*time.Minute || span > 31*time.Minute {
		t.Fatalf("default deadline span=%v, want MaxDeadline(30m)±1m", span)
	}
}

// Pagination must preserve ordering across page boundaries and isolate entry scopes.
func TestListBuildPageCoversScopeInOrder(t *testing.T) {
	admission, _ := openAdmission(t)
	var expected []string
	for _, body := range []string{"aaa", "bbb", "ccc"} {
		rec, _, err := admission.Submit(context.Background(), SubmitRequest{Zip: strings.NewReader(body), ZipBytes: 3})
		if err != nil {
			t.Fatal(err)
		}
		expected = append(expected, rec.ID)
	}
	seen := make(map[string]bool)
	var ordered []string
	end, err := admission.Store.ListBuildEnd(t.Context(), admission.EntryScope)
	if err != nil {
		t.Fatal(err)
	}
	var after BuildCursor
	for {
		page, err := admission.Store.ListBuildPage(context.Background(), admission.EntryScope, after, end, 2)
		if err != nil {
			t.Fatal(err)
		}
		for _, rec := range page {
			if seen[rec.ID] {
				t.Fatalf("duplicate row across pages: %s", rec.ID)
			}
			seen[rec.ID] = true
			ordered = append(ordered, rec.ID)
		}
		if len(page) < 2 {
			break
		}
		last := page[len(page)-1]
		after = BuildCursor{Created: last.CreatedAt, ID: last.ID}
		if _, _, err := admission.Submit(t.Context(), SubmitRequest{Zip: strings.NewReader("new"), ZipBytes: 3}); err != nil {
			t.Fatal(err)
		}
	}
	if len(ordered) != len(expected) {
		t.Fatalf("paged list missed rows: got %v want %v", ordered, expected)
	}
	for _, id := range expected {
		if !seen[id] {
			t.Fatalf("missing build %s in pages: %v", id, ordered)
		}
	}
	page, err := admission.Store.ListBuildPage(context.Background(), "other-scope", BuildCursor{}, end, 10)
	if err != nil || len(page) != 0 {
		t.Fatalf("cross-scope page must be empty: %v %v", page, err)
	}
}

func TestCommitWarningDoesNotAcknowledgeVisibleRow(t *testing.T) {
	a, fleet := openAdmission(t)
	execSQL(t, a.Store, `CREATE FUNCTION warn_commit() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE WARNING 'simulated synchronous wait cancellation' USING ERRCODE='57014'; RETURN NEW; END $$`)
	execSQL(t, a.Store, `CREATE CONSTRAINT TRIGGER warn_commit AFTER INSERT ON builds DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION warn_commit()`)
	b, _, err := a.Submit(t.Context(), SubmitRequest{Image: "example.test/i:t", Zip: strings.NewReader("zip"), ZipBytes: 3})
	if b != nil || !errors.Is(err, errCommitUncertain) {
		t.Fatal(b, err)
	}
	var ref FileRef
	if err := a.Store.pool.QueryRow(t.Context(), "SELECT file_store_id,object_key,actual_bytes,sha256 FROM uploads WHERE state='committed'").Scan(&ref.StoreID, &ref.Key, &ref.Bytes, &ref.SHA256); err != nil {
		t.Fatal(err)
	}
	if err := fleet.Verify(ref); err != nil {
		t.Fatal(err)
	}
}

type failKeyStore struct {
	ObjectStore
	key string
}

func (f failKeyStore) DeleteAbandoned(ctx context.Context, item ReapedUpload) error {
	if item.ObjectKey == f.key {
		return ErrNoShard
	}
	return f.ObjectStore.DeleteAbandoned(ctx, item)
}

func TestReapContinuesAfterObjectFailure(t *testing.T) {
	a, fleet := openAdmission(t)
	refs := map[string]FileRef{}
	for _, key := range []string{"a", "b", "c"} {
		ref, err := fleet.Put(t.Context(), key, strings.NewReader("x"), 1)
		if err != nil {
			t.Fatal(err)
		}
		refs[key] = ref
		_, err = a.Store.pool.Exec(t.Context(), "INSERT INTO uploads(build_id,state,file_store_id,file_scope,object_key,reserved_bytes,reserved_at,expires_at) VALUES($1,'staging','store-a',$2,$1,1,now()-interval '1 hour',now()-interval '1 minute')", key, a.EntryScope)
		if err != nil {
			t.Fatal(err)
		}
	}
	a.Fleet = failKeyStore{fleet, "a"}
	for i, want := range []string{"a", "b", "c"} {
		if i > 0 {
			execSQL(t, a.Store, "UPDATE uploads SET reap_after=now()-interval '1 second' WHERE build_id='a'")
		}
		id, err := a.ReapOne(t.Context())
		if id != want || (i == 0 && !errors.Is(err, ErrGCObjectDeferred)) || (i > 0 && err != nil) {
			t.Fatal(id, err)
		}
	}
	if err := fleet.Verify(refs["a"]); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"b", "c"} {
		if err := fleet.Verify(refs[key]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unreaped %s: %v", key, err)
		}
	}
	a.Fleet = fleet
	execSQL(t, a.Store, "UPDATE uploads SET reap_after=now() WHERE build_id='a'")
	if id, err := a.ReapOne(t.Context()); err != nil || id != "a" {
		t.Fatal(id, err)
	}
}
