package durable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"testing"
	"time"
)

func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("DURABLE_TEST_DATABASE")
	if dsn == "" {
		t.Skip("set DURABLE_TEST_DATABASE (e.g. postgres://127.0.0.1:55432/durable_test) to run store integration tests")
	}
	// A pool restart must see the same schema while other test cases can
	// expire and reap reservations independently.
	schema := "durable_test_" + newBuildID(t)[:24]
	admin, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(context.Background(), "CREATE SCHEMA "+name); err != nil {
		admin.Close(context.Background())
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer admin.Close(context.Background())
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		params := u.Query()
		params.Set("search_path", schema)
		u.RawQuery = params.Encode()
		return u.String()
	}
	return dsn + " search_path=" + schema
}

func openTestStore(t *testing.T, dsn string) *Store {
	t.Helper()
	store, err := Open(context.Background(), dsn, 0)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(store.Close)
	return store
}

func newBuildID(t *testing.T) string {
	t.Helper()
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())))
	return hex.EncodeToString(sum[:])
}

func reservePayload(t *testing.T, store *Store, fleet *Fleet, id string, payload []byte) (FileRef, UploadCommit) {
	t.Helper()
	err := store.ReserveUpload(context.Background(), UploadReservation{
		BuildID:       id,
		StoreID:       fleet.Shards()[0].ID(),
		ObjectKey:     id,
		ReservedBytes: int64(len(payload)),
		Image:         "registry.example.test/compat/ns:" + id[:12],
		Mode:          DefaultBuildMode,
		ImageType:     "nydus",
		Push:          false,
		ExpiresIn:     5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("reserve upload: %v", err)
	}
	ref, err := fleet.Put(context.Background(), id, bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatalf("put zip: %v", err)
	}
	return ref, UploadCommit{
		BuildID:      id,
		StoreID:      ref.StoreID,
		ActualBytes:  ref.Bytes,
		SHA256:       ref.SHA256,
		Image:        "registry.example.test/compat/ns:" + id[:12],
		RoutedTarget: "registry.example.test/compat/ns:" + id[:12],
		Mode:         DefaultBuildMode,
		ImageType:    "nydus",
		Push:         false,
		EntryScope:   "compat-test",
		Deadline:     20 * time.Minute,
	}
}

func TestMigrationIsIdempotent(t *testing.T) {
	dsn := testDSN(t)
	first := openTestStore(t, dsn)
	first.Close()
	second := openTestStore(t, dsn)
	second.Close()
}

func TestCommitUploadWaitsForTransientContention(t *testing.T) {
	store := openTestStore(t, testDSN(t))
	fleet := mustFleet(t, mustShard(t, "store-a", t.TempDir()))
	id := newBuildID(t)
	_, upload := reservePayload(t, store, fleet, id, []byte("context"))

	lock, err := store.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(context.Background())
	if _, err := lock.Exec(t.Context(), "SELECT build_id FROM uploads WHERE build_id=$1 FOR UPDATE", id); err != nil {
		t.Fatal(err)
	}

	type result struct {
		record *BuildRecord
		err    error
	}
	done := make(chan result, 1)
	go func() {
		record, err := store.CommitUpload(t.Context(), upload)
		done <- result{record, err}
	}()
	time.Sleep(5500 * time.Millisecond)
	if err := lock.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil || r.record == nil || r.record.ID != id {
		t.Fatalf("commit after contention: record=%v err=%v", r.record, r.err)
	}
}

func TestCommitUploadHappyPath(t *testing.T) {
	store := openTestStore(t, testDSN(t))
	fleet := mustFleet(t, mustShard(t, "store-a", t.TempDir()))
	id := newBuildID(t)
	_, commit := reservePayload(t, store, fleet, id, []byte("FROM scratch\n"))
	commit.EntryScope = id

	rec, err := store.CommitUpload(context.Background(), commit)
	if err != nil {
		t.Fatalf("commit upload: %v", err)
	}
	if rec.ID != id || rec.State != "queued" || rec.FileStoreID != "store-a" {
		t.Fatalf("unexpected build record: %+v", rec)
	}
	got, err := store.GetBuild(context.Background(), id, id)
	if err != nil {
		t.Fatalf("get build: %v", err)
	}
	if got.Image != rec.Image || got.SHA256 != commit.SHA256 || got.FinishedAt != nil {
		t.Fatalf("get mismatch: %+v", got)
	}

	canceled, err := store.RequestCancel(context.Background(), id, id)
	if err != nil {
		t.Fatal(err)
	}
	if canceled.State != "canceled" || canceled.FinishedAt == nil {
		t.Fatalf("queued cancel must reach terminal state: %+v", canceled)
	}
	again, err := store.RequestCancel(context.Background(), id, id)
	if err != nil {
		t.Fatal(err)
	}
	if again.State != "canceled" {
		t.Fatalf("repeat cancel must stay terminal: %+v", again)
	}

	list, err := store.ListBuilds(context.Background(), id, 10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, item := range list {
		if item.ID == id {
			found = true
		}
	}
	if !found {
		t.Fatalf("committed build missing from entry list")
	}
	other, err := store.ListBuilds(context.Background(), "other-entry", 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range other {
		if item.ID == id {
			t.Fatalf("entry scope leaked to another entry")
		}
	}
}

// An interrupted upload may leave only a reservation. Reaping must fence any late commit.
func TestWindowUploadInterrupted(t *testing.T) {
	store := openTestStore(t, testDSN(t))
	fleet := mustFleet(t, mustShard(t, "store-a", t.TempDir()))
	id := newBuildID(t)

	err := store.ReserveUpload(context.Background(), UploadReservation{
		BuildID: id, StoreID: "store-a", ObjectKey: id,
		ReservedBytes: 1 << 20, Image: "r.test/ns:" + id[:6], Mode: DefaultBuildMode,
		ImageType: "nydus", Push: false, ExpiresIn: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(context.Background(),
		`UPDATE uploads SET expires_at = now() - interval '1 second' WHERE build_id = $1`, id); err != nil {
		t.Fatal(err)
	}

	reaped, err := store.ReapExpiredUploads(context.Background(), "", 10)
	if err != nil {
		t.Fatal(err)
	}
	hit := false
	var item ReapedUpload
	for _, item = range reaped {
		if item.BuildID == id {
			hit = true
			break
		}
	}
	if !hit {
		t.Fatalf("expired staging upload not claimed for reaping")
	}
	if err := fleet.Delete(FileRef{StoreID: item.FileStoreID, Key: item.ObjectKey}); err != nil {
		t.Fatalf("delete missing file must be tolerated: %v", err)
	}
	if err := store.AckReapedUploads(context.Background(), []string{id}); err != nil {
		t.Fatal(err)
	}

	if _, err := store.CommitUpload(context.Background(), UploadCommit{BuildID: id}); !errors.Is(err, ErrUploadGone) {
		t.Fatalf("late commit must be rejected, got %v", err)
	}
	if _, err := store.GetBuild(context.Background(), "", id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("interrupted upload must not produce a build: %v", err)
	}
}

// A crash after the file write but before commit leaves an orphan and no accepted job.
func TestWindowFileWrittenThenCommitInterrupted(t *testing.T) {
	store := openTestStore(t, testDSN(t))
	fleet := mustFleet(t, mustShard(t, "store-a", t.TempDir()))
	id := newBuildID(t)
	payload := []byte("FROM scratch\n# orphan zip")
	commit := UploadCommit{}

	err := store.ReserveUpload(context.Background(), UploadReservation{
		BuildID: id, StoreID: "store-a", ObjectKey: id,
		ReservedBytes: int64(len(payload)), Image: "r.test/ns:" + id[:6],
		Mode: DefaultBuildMode, ImageType: "nydus", Push: false, ExpiresIn: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := fleet.Put(context.Background(), id, bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	if err := fleet.Verify(ref); err != nil {
		t.Fatalf("orphan file must be intact before reaping: %v", err)
	}
	_ = commit

	if _, err := store.pool.Exec(context.Background(),
		`UPDATE uploads SET expires_at = now() - interval '1 second' WHERE build_id = $1`, id); err != nil {
		t.Fatal(err)
	}
	reaped, err := store.ReapExpiredUploads(context.Background(), "", 10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, item := range reaped {
		if item.BuildID == id {
			found = true
			if item.FileStoreID != "store-a" || item.ObjectKey != id {
				t.Fatalf("reaping item lost the file reference: %+v", item)
			}
		}
	}
	if !found {
		t.Fatalf("written-but-uncommitted upload not reaped")
	}
	if err := fleet.Delete(ref); err != nil {
		t.Fatalf("delete orphan object: %v", err)
	}
	if err := fleet.Verify(ref); err == nil {
		t.Fatalf("orphan object must be gone after reaping")
	}
	if err := store.AckReapedUploads(context.Background(), []string{id}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetBuild(context.Background(), "", id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("uncommitted upload must never surface as a build: %v", err)
	}
}

// After commit, a new process must recover the input by the original build ID.
func TestWindowCommitThenRestart(t *testing.T) {
	dsn := testDSN(t)
	store := openTestStore(t, dsn)
	dir := t.TempDir()
	fleet := mustFleet(t, mustShard(t, "store-a", dir))
	id := newBuildID(t)
	payload := []byte("FROM scratch\n# durable zip\n")
	_, commit := reservePayload(t, store, fleet, id, payload)

	rec, err := store.CommitUpload(context.Background(), commit)
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	store.Close()

	restarted := openTestStore(t, dsn)
	defer restarted.Close()

	got, err := restarted.GetBuild(context.Background(), "compat-test", id)
	if err != nil {
		t.Fatalf("get after restart: %v", err)
	}
	if got.ID != rec.ID || got.SHA256 != rec.SHA256 || got.State != "queued" {
		t.Fatalf("record drifted across restart: %+v", got)
	}
	rebuilt := mustFleet(t, mustShard(t, "store-a", dir))
	if err := rebuilt.Verify(FileRef{
		StoreID: got.FileStoreID, Key: got.ObjectKey,
		Bytes: got.FileBytes, SHA256: got.SHA256,
	}); err != nil {
		t.Fatalf("input lost across instance restart: %v", err)
	}
}

func TestGetBuildUnknownID(t *testing.T) {
	store := openTestStore(t, testDSN(t))
	if _, err := store.GetBuild(context.Background(), "compat-test", "ffffffffffffffffffffffffffffffff"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestConcurrentFirstMigration(t *testing.T) {
	dsn := testDSN(t)
	start := make(chan struct{})
	results := make(chan error, 4)
	for i := 0; i < cap(results); i++ {
		go func() {
			<-start
			st, err := Open(context.Background(), dsn, 0)
			if st != nil {
				st.Close()
			}
			results <- err
		}()
	}
	close(start)
	for i := 0; i < cap(results); i++ {
		if err := <-results; err != nil {
			t.Errorf("concurrent migration: %v", err)
		}
	}
}

func TestTaskCommitRetriesReadOnlyTransaction(t *testing.T) {
	ctx := context.Background()
	base := openTestStore(t, testDSN(t))
	fleet := mustFleet(t, mustShard(t, "s", t.TempDir()))
	id := newBuildID(t)

	var acquires atomic.Int32
	cfg := base.pool.Config()
	cfg.BeforeAcquire = func(ctx context.Context, conn *pgx.Conn) bool {
		if acquires.Add(1) == 2 {
			_, _ = conn.Exec(ctx, "SET default_transaction_read_only = on")
		}
		return true
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := &Store{pool: pool}

	_, c := reservePayload(t, s, fleet, id, []byte("test input"))
	rec, err := s.CommitUpload(ctx, c)
	if err != nil {
		t.Fatalf("commit after read-only retry: %v", err)
	}
	if rec == nil || rec.ID != id {
		t.Fatalf("unexpected record: %+v", rec)
	}
	if got := acquires.Load(); got < 3 {
		t.Fatalf("acquires=%d, want >=3 (reserve, commit, retry)", got)
	}
	if _, err := s.GetBuild(ctx, "compat-test", id); err != nil {
		t.Fatalf("committed build not visible: %v", err)
	}
}

func TestReserveUploadRetriesReadOnlyTransaction(t *testing.T) {
	ctx := context.Background()
	base := openTestStore(t, testDSN(t))

	var acquires atomic.Int32
	cfg := base.pool.Config()
	cfg.BeforeAcquire = func(ctx context.Context, conn *pgx.Conn) bool {
		if acquires.Add(1) == 1 {
			_, _ = conn.Exec(ctx, "SET default_transaction_read_only = on")
		}
		return true
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := &Store{pool: pool}

	id := newBuildID(t)
	err = s.ReserveUpload(ctx, UploadReservation{
		BuildID: id, StoreID: "s", ObjectKey: id, ReservedBytes: 4,
		Image: "registry.example.test/compat/ns:" + id[:12], Mode: DefaultBuildMode,
		ImageType: "nydus", ExpiresIn: 5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("reserve after read-only retry: %v", err)
	}
	if got := acquires.Load(); got < 2 {
		t.Fatalf("acquires=%d, want >=2 (reserve, retry)", got)
	}
}

func TestRetryReadOnlyDoesNotRetryUncertainCommit(t *testing.T) {
	var calls atomic.Int32
	s := &Store{}
	err := s.retryReadOnly(context.Background(), func(context.Context) error {
		calls.Add(1)
		return errors.Join(errCommitUncertain, &pgconn.PgError{Code: "25006"})
	})
	if calls.Load() != 1 {
		t.Fatalf("retryReadOnly retried an uncertain commit: calls=%d", calls.Load())
	}
	if !errors.Is(err, errCommitUncertain) {
		t.Fatalf("errCommitUncertain lost: %v", err)
	}
}

func TestIsReadOnlyTransaction(t *testing.T) {
	if !isReadOnlyTransaction(&pgconn.PgError{Code: "25006"}) {
		t.Fatal("read-only SQLSTATE not detected")
	}
	if !isReadOnlyTransaction(fmt.Errorf("commit: %w", &pgconn.PgError{Code: "25006"})) {
		t.Fatal("wrapped read-only SQLSTATE not detected")
	}
	if isReadOnlyTransaction(&pgconn.PgError{Code: "23505"}) {
		t.Fatal("unrelated SQLSTATE treated as read-only")
	}
	if isReadOnlyTransaction(errors.New("network error")) {
		t.Fatal("non-PostgreSQL error treated as read-only")
	}
}

// A zero connection limit preserves the driver default.
func TestOpenCapsMaxConns(t *testing.T) {
	dsn := testDSN(t)
	capped, err := Open(context.Background(), dsn, 3)
	if err != nil {
		t.Fatal(err)
	}
	if got := capped.pool.Config().MaxConns; got != 3 {
		capped.Close()
		t.Fatalf("MaxConns=%d want explicit cap 3", got)
	}
	capped.Close()
	def, err := Open(context.Background(), dsn, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer def.Close()
	if got := def.pool.Config().MaxConns; got <= 3 {
		t.Fatalf("default MaxConns=%d must stay above an explicit cap of 3", got)
	}
}

func TestCommitUploadLargeByteCount(t *testing.T) {
	s := openTestStore(t, testDSN(t))
	for _, size := range []int64{1<<31 - 1, 1 << 31, 16 << 30} {
		id := newBuildID(t)
		image := "registry.example.test/n/r:t"
		if err := s.ReserveUpload(t.Context(), UploadReservation{BuildID: id, ObjectKey: id, ReservedBytes: size, Image: image, Mode: "test", ImageType: "oci", ExpiresIn: time.Hour}); err != nil {
			t.Fatal(err)
		}
		r, err := s.CommitUpload(t.Context(), UploadCommit{BuildID: id, StoreID: "a", ActualBytes: size, SHA256: id, Image: image, RoutedTarget: image, Mode: "test", ImageType: "oci", EntryScope: "test", Deadline: time.Hour})
		if err != nil {
			t.Fatalf("commit %d bytes: %v", size, err)
		}
		if r.FileBytes != size {
			t.Fatalf("file bytes %d want %d", r.FileBytes, size)
		}
	}
}
