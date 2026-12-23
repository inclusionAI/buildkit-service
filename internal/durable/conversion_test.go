package durable

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opencontainers/go-digest"
)

func nativeRequest(image string) SubmitRequest {
	return SubmitRequest{
		Image: image, RoutedTarget: image, ImageType: "nydus", Push: true, Conversion: true,
		Zip: strings.NewReader("zip"), ZipBytes: 3, Options: json.RawMessage(`{"conversion":true,"retry":1}`),
	}
}

// The duplicate locks a row but does not UPDATE it, so a deferred SQL trigger
// cannot inject a warning for this path. Deliver the same notice at COMMIT
// without changing replication settings on a shared test server.
type canceledSyncWait struct{ enabled atomic.Bool }

func (w *canceledSyncWait) TraceQueryStart(ctx context.Context, c *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if w.enabled.Load() && strings.EqualFold(q.SQL, "COMMIT") {
		c.Config().OnNotice(c.PgConn(), &pgconn.Notice{Severity: "WARNING", Code: "57014", Message: "canceling wait for synchronous replication"})
	}
	return ctx
}

func (*canceledSyncWait) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestConversionCommitWarningRejectsFirstAndDuplicate(t *testing.T) {
	a, fleet := openAdmission(t)
	ctx := t.Context()
	cfg := a.Store.pool.Config()
	w := new(canceledSyncWait)
	cfg.ConnConfig.Tracer = w
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	a.Store = &Store{pool: pool}
	a.MaxQueuedBuilds = 1
	const image = "registry.example.org/team/app:v1"
	req := nativeRequest(image)
	req.Finalize = func(context.Context, FileRef, *SubmitRequest) error {
		w.enabled.Store(true) // After staging, before the build admission.
		return nil
	}
	for _, request := range []SubmitRequest{req, nativeRequest(image)} {
		rec, _, err := a.Submit(ctx, request)
		if rec != nil || !errors.Is(err, errCommitUncertain) {
			t.Fatalf("unconfirmed admission returned %v, %v", rec, err)
		}
	}
	var id string
	if err := pool.QueryRow(ctx, "SELECT id FROM builds WHERE image=$1", image).Scan(&id); err != nil {
		t.Fatal(err)
	}
	w.enabled.Store(false)
	rec, ref, err := a.Submit(ctx, nativeRequest(image))
	if err != nil || rec == nil || rec.ID != id {
		t.Fatalf("confirmed duplicate did not reuse %s: %v, %v", id, rec, err)
	}
	if err := fleet.Verify(ref); err != nil {
		t.Fatal(err)
	}
}

func TestConversionReservationAcrossEntries(t *testing.T) {
	const repo = "registry.example.org/team/test"
	t.Run("tag", func(t *testing.T) { testConversionReservation(t, repo+":v1") })
	t.Run("digest", func(t *testing.T) { testConversionReservation(t, repo+"@"+digest.FromString("source").String()) })
}

func testConversionReservation(t *testing.T, image string) {
	a, _ := openAdmission(t)
	a.MaxQueuedBuilds, a.MaxQueuedBytes = 1, 256
	b := *a
	b.Store = openTestStore(t, a.Store.pool.Config().ConnConfig.ConnString())
	type reply struct {
		rec *BuildRecord
		err error
	}
	ch := make(chan reply, 8)
	for i := range cap(ch) {
		go func() {
			entry := []*Admission{a, &b}[i%2]
			rec, _, err := entry.Submit(t.Context(), nativeRequest(image))
			ch <- reply{rec, err}
		}()
	}
	id := ""
	for range cap(ch) {
		item := <-ch
		if item.err != nil {
			t.Fatal(item.err)
		}
		if id != "" && item.rec.ID != id {
			t.Fatalf("multiple live conversions: %s, %s", id, item.rec.ID)
		}
		id = item.rec.ID
	}
	if _, _, err := a.Submit(t.Context(), nativeRequest(image+"other")); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	if _, err := b.Store.RequestCancel(t.Context(), b.EntryScope, id); err != nil {
		t.Fatal(err)
	}
	next, _, err := a.Submit(t.Context(), nativeRequest(image))
	if err != nil || next.ID == id {
		t.Fatal("canceled turn reused", err)
	}
	b.EntryScope = "other"
	b.MaxQueuedBuilds = 2
	other, _, err := b.Submit(t.Context(), nativeRequest(image))
	if err != nil || other.ID == next.ID {
		t.Fatal("cross scope reuse", err)
	}
}

func TestConversionAbandonedReservation(t *testing.T) {
	a, _ := openAdmission(t)
	a.MaxQueuedBuilds = 1
	r := UploadReservation{BuildID: newBuildID(t)[:32], EntryScope: a.EntryScope, Image: "registry.example.org/t:a", ReservedBytes: 3, ExpiresIn: time.Minute}
	if rec, err := a.Store.reserveConversion(t.Context(), &r); rec != nil || err != nil {
		t.Fatal(rec, err)
	}
	if _, err := a.Store.pool.Exec(t.Context(), "UPDATE uploads SET expires_at=now() WHERE build_id=$1", r.BuildID); err != nil {
		t.Fatal(err)
	}
	rec, _, err := a.Submit(t.Context(), nativeRequest(r.Image))
	if err != nil || rec.ID == r.BuildID {
		t.Fatal("stale reservation not replaced", err)
	}
	if _, err = a.Store.CommitUpload(t.Context(), UploadCommit{BuildID: r.BuildID}); !errors.Is(err, ErrUploadGone) {
		t.Fatal(err)
	}
}

func TestConversionLeaseAndDigest(t *testing.T) {
	a, _ := openAdmission(t)
	ctx := t.Context()
	a.KeepTTL = time.Hour
	s := a.Store
	s.EnableDirectPushExecution()
	registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
	const image = "registry.example.org/team/test:v1"
	rec, _, err := a.Submit(ctx, nativeRequest(image))
	if err != nil {
		t.Fatal(err)
	}
	l := claimExecutor(t, s, a.EntryScope, rec.ID, "owner", "w")
	pinned := digest.FromString("source").String()
	if err = s.PinConversionSource(ctx, l, pinned); err != nil {
		t.Fatal(err)
	}
	if err = s.PinConversionSource(ctx, l, digest.FromString("changed").String()); err == nil {
		t.Fatal("source tag moved")
	}
	if err = s.FinishExecution(ctx, l, ExecutionInputWait, "restart", 0); err != nil {
		t.Fatal(err)
	}
	if _, err = s.pool.Exec(ctx, "UPDATE builds SET next_run_at=now() WHERE id=$1", rec.ID); err != nil {
		t.Fatal(err)
	}
	replacement := claimExecutor(t, s, a.EntryScope, rec.ID, "new", "w")
	if !strings.Contains(string(replacement.Build.Options), pinned) {
		t.Fatal("digest missing after retry")
	}
	if err = s.FinishExecution(ctx, l, ExecutionConversionSkipped, "", 0); !errors.Is(err, ErrLeaseLost) {
		t.Fatal("stale generation accepted", err)
	}
	if err = s.FinishExecution(ctx, replacement, ExecutionConversionSkipped, "", 0); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetBuild(ctx, a.EntryScope, rec.ID)
	if err != nil || got.State != "succeeded" {
		t.Fatal(got, err)
	}
	plain := executorBuild(t, s, a.EntryScope, "nydus", true, 1)
	normal := claimExecutor(t, s, a.EntryScope, plain, "normal", "w")
	if err = s.FinishExecution(ctx, normal, ExecutionConversionSkipped, "", 0); err == nil {
		t.Fatal("ordinary build skipped")
	}
}

func TestConversionMigrationUpgrade(t *testing.T) {
	ctx := t.Context()
	dsn := testDSN(t)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err = conn.Exec(ctx, "CREATE TABLE schema_migrations(version int PRIMARY KEY,applied_at timestamptz NOT NULL DEFAULT now())"); err != nil {
		t.Fatal(err)
	}
	for _, m := range migrationFiles {
		if m.version >= 20 {
			break
		}
		if _, err = conn.Exec(ctx, m.sql); err != nil {
			t.Fatal(err)
		}
		if _, err = conn.Exec(ctx, "INSERT INTO schema_migrations(version) VALUES($1)", m.version); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err = Migrate(ctx, conn); err != nil {
			t.Fatal(err)
		}
		if _, err = conn.Exec(ctx, "SELECT entry_scope,image,upload_id FROM conversion_requests"); err != nil {
			t.Fatal(err)
		}
		if _, err = conn.Exec(ctx, "SELECT failure_info FROM builds LIMIT 0"); err != nil {
			t.Fatal(err)
		}
		if _, err = conn.Exec(ctx, "SELECT export_failure_info FROM execution_solves LIMIT 0"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConversionPublicationDoesNotOverwrite(t *testing.T) {
	for _, armed := range []bool{false, true} {
		t.Run(map[bool]string{false: "before PUT", true: "PUT already armed"}[armed], func(t *testing.T) {
			a, _ := openAdmission(t)
			a.KeepTTL = time.Hour
			ctx := t.Context()
			s := a.Store
			s.EnablePushExecution()
			registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
			const image = "registry.example.org/team/test:late"
			rec, _, err := a.Submit(ctx, nativeRequest(image))
			if err != nil {
				t.Fatal(err)
			}
			l := claimExecutor(t, s, a.EntryScope, rec.ID, "owner", "w")
			if err = s.PinConversionSource(ctx, l, digest.FromString("source").String()); err != nil {
				t.Fatal(err)
			}
			if err = s.StartSolve(ctx, l, "nydus"); err != nil {
				t.Fatal(err)
			}
			out := Publication{Stage: "nydus", Source: l.SolveRef("nydus"), Target: image + "_nydus_v3", Digest: digest.FromString("output").String()}
			if err = s.SealOutput(ctx, l, out); err != nil {
				t.Fatal(err)
			}
			p, err := s.PublicationForExecution(ctx, l)
			if err != nil || !p.Conversion {
				t.Fatal(p, err)
			}
			if armed {
				if ok, err := s.AdvancePublication(ctx, p, false); err != nil || !ok {
					t.Fatal("arm", ok, err)
				}
			}
			changed, err := s.SkipConversionPublication(ctx, p)
			if err != nil || changed == armed {
				t.Fatal("skip", changed, err)
			}
			got, err := s.GetBuild(ctx, a.EntryScope, rec.ID)
			if err != nil || (got.State == "succeeded") == armed {
				t.Fatal(got, err)
			}
			if ok, err := s.AdvancePublication(ctx, p, false); err != nil || ok {
				t.Fatal("stale publisher allowed", err)
			}
		})
	}
}

// Separate scopes can each run a solve, but the registry has one referrer
// namespace. A lost PUT response must not release the subject to another job.
func TestDigestConversionPublicationAcrossScopes(t *testing.T) {
	ctx := t.Context()
	a, _ := openAdmission(t)
	store := a.Store
	store.EnableDirectPushExecution()
	registerExecutors(t, store, 1, executorWorker("w", "n", 1, 1))
	image := "registry.example.org/team/test@" + digest.FromString("source").String()
	build := func(scope string) *ExecutionLease {
		t.Helper()
		entry := *a
		entry.EntryScope = scope
		rec, _, err := entry.Submit(ctx, nativeRequest(image))
		if err != nil {
			t.Fatal(err)
		}
		l := claimExecutor(t, store, scope, rec.ID, "owner", "w")
		if err = store.PinConversionSource(ctx, l, strings.Split(image, "@")[1]); err != nil {
			t.Fatal(err)
		}
		if err = store.StartSolve(ctx, l, "nydus"); err != nil {
			t.Fatal(err)
		}
		out := Publication{Stage: "nydus", Source: l.SolveRef("nydus"), Target: image, Digest: digest.FromString(scope).String()}
		if err = store.SealOutput(ctx, l, out); err != nil {
			t.Fatal(err)
		}
		return l
	}
	first, second := build("first"), build("second")
	p, err := store.PublicationForExecution(ctx, first)
	if err != nil || p.Target != image {
		t.Fatal(p, err)
	}
	if ok, err := store.AdvancePublication(ctx, p, false); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, err := store.PublicationForExecution(ctx, second); !errors.Is(err, ErrNoExecution) {
		t.Fatalf("second writer: %v", err)
	}
	execSQL(t, store, "UPDATE builds SET next_run_at=now() WHERE id=$1", p.ID)
	p, err = store.NextPublication(ctx, "first")
	if err != nil || p.Phase != "sending" || p.Target != image {
		t.Fatal(p, err)
	}
	if ok, err := store.AdvancePublication(ctx, p, true); err != nil || !ok {
		t.Fatal(ok, err)
	}
	q, err := store.PublicationForExecution(ctx, second)
	if err != nil || q.Target != image {
		t.Fatal(q, err)
	}
	if ok, err := store.SkipConversionPublication(ctx, q); err != nil || !ok {
		t.Fatal(ok, err)
	}
}
