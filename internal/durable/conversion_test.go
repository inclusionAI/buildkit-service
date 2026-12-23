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
		Image: image, RoutedTarget: image, ImageType: "nydus", Push: true, ConversionKey: image,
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
	if !errors.Is(err, ErrConversionActive) || other != nil {
		t.Fatal("cross scope reuse", err)
	}
}

func TestConversionAbandonedReservation(t *testing.T) {
	a, _ := openAdmission(t)
	a.MaxQueuedBuilds = 1
	r := UploadReservation{BuildID: newBuildID(t)[:32], EntryScope: a.EntryScope, Image: "registry.example.org/t:a", ReservedBytes: 3, ExpiresIn: time.Minute}
	if rec, err := a.Store.reserveConversion(t.Context(), &r, r.Image); rec != nil || err != nil {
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

func TestExpiredConversionWithoutOriginalScope(t *testing.T) {
	for _, phase := range []string{"queued", "preparing", "solving", "selected", "sending"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			a, _ := openAdmission(t)
			a.MaxQueuedBuilds, a.KeepTTL = 1, time.Hour
			s := a.Store
			s.EnablePushExecution()
			registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
			source := digest.FromString("source").String()
			image := "registry.example.org/team/test@" + source
			old, _, err := a.Submit(ctx, nativeRequest(image))
			if err != nil {
				t.Fatal(err)
			}
			var lease *ExecutionLease
			var p Publication
			if phase != "queued" {
				lease = claimExecutor(t, s, a.EntryScope, old.ID, "owner", "w")
				if err = s.PinConversionSource(ctx, lease, source); err != nil {
					t.Fatal(err)
				}
				if phase != "preparing" {
					if err = s.StartSolve(ctx, lease, "nydus"); err != nil {
						t.Fatal(err)
					}
				}
			}
			if phase == "selected" || phase == "sending" {
				out := Publication{Stage: "nydus", Source: lease.SolveRef("nydus"), Target: image, Digest: digest.FromString("attempt").String()}
				if err = s.SealOutput(ctx, lease, out); err != nil {
					t.Fatal(err)
				}
				p, err = s.PublicationForExecution(ctx, lease)
				if err != nil {
					t.Fatal(err)
				}
				if phase == "sending" {
					p.Referrer = digest.FromString("final").String()
					if ok, err := s.AdvancePublication(ctx, p, false); !ok || err != nil {
						t.Fatal(ok, err)
					}
					p.Phase = "sending"
				}
			}
			b := *a
			b.EntryScope = "second"
			execSQL(t, s, `UPDATE builds SET deadline_at=now()-interval '1 second',
				lease_until=CASE WHEN execution_owner IS NOT NULL THEN now()-interval '1 second' END WHERE id=$1`, old.ID)
			if phase == "sending" {
				if _, _, err := b.Submit(ctx, nativeRequest(image)); !errors.Is(err, errConversionConfirming) {
					t.Fatal(err)
				}
				execSQL(t, s, "UPDATE builds SET deadline_at=now()-interval '46 seconds' WHERE id=$1", old.ID)
			}
			next, _, err := b.Submit(ctx, nativeRequest(image))
			if err != nil || next.ID == old.ID || next.EntryScope != b.EntryScope {
				t.Fatal(next, err)
			}
			got, err := s.GetBuild(ctx, a.EntryScope, old.ID)
			if err != nil || (got.State != "failed" && got.State != "canceled") {
				t.Fatal(got, err)
			}
			if p.ID != "" {
				if ok, err := s.AdvancePublication(ctx, p, false); ok || err != nil {
					t.Fatal("old publisher", ok, err)
				}
			} else if lease != nil {
				if err := s.FinishExecution(ctx, lease, ExecutionFailed, "late", 0); !errors.Is(err, ErrLeaseLost) {
					t.Fatal(err)
				}
			}
			if phase == "solving" {
				var suspects int
				if err := s.pool.QueryRow(ctx, "SELECT count(*) FROM execution_suspects WHERE build_id=$1", old.ID).Scan(&suspects); err != nil || suspects != 1 {
					t.Fatal(suspects, err)
				}
			}
		})
	}
}

func TestDigestConversionPublicationAcrossScopes(t *testing.T) {
	for _, outcome := range []string{"verified", "reuse", "denied", "lost then denied"} {
		t.Run(outcome, func(t *testing.T) {
			ctx := t.Context()
			a, _ := openAdmission(t)
			a.KeepTTL = time.Hour
			b := *a
			b.EntryScope = "second"
			s := a.Store
			s.EnableDirectPushExecution()
			registerExecutors(t, s, 1, executorWorker("w", "n", 1, 1))
			source := digest.FromString("source").String()
			image := "registry.example.org/team/test@" + source
			rec, _, err := a.Submit(ctx, nativeRequest(image))
			if err != nil {
				t.Fatal(err)
			}
			l := claimExecutor(t, s, a.EntryScope, rec.ID, "owner", "w")
			if err = s.PinConversionSource(ctx, l, source); err != nil {
				t.Fatal(err)
			}
			if err = s.StartSolve(ctx, l, "nydus"); err != nil {
				t.Fatal(err)
			}
			execSQL(t, s, "UPDATE builds SET lease_until=now(),next_run_at=now() WHERE id=$1", rec.ID)
			if n, err := s.ReapExecutions(ctx, a.EntryScope, 10); err != nil || n != 0 {
				t.Fatal(n, err)
			}
			expired, err := s.ExpiredPush(ctx, a.EntryScope)
			if err != nil || expired.ID != rec.ID {
				t.Fatal(expired, err)
			}
			out := Publication{Stage: "nydus", Source: l.SolveRef("nydus"), Target: image, Digest: digest.FromString("attempt").String()}
			if err = s.RecoverPush(ctx, expired, &out); err != nil {
				t.Fatal(err)
			}
			p, err := s.NextPublication(ctx, a.EntryScope)
			if err != nil || !p.Conversion || p.Target != image {
				t.Fatal(p, err)
			}
			expected := digest.FromString("final").String()
			p.Referrer = expected
			if ok, err := s.AdvancePublication(ctx, p, false); err != nil || !ok {
				t.Fatal(ok, err)
			}
			var locks int
			if err := s.pool.QueryRow(ctx, "SELECT count(*) FROM publication_targets WHERE build_id=$1", p.ID).Scan(&locks); err != nil || locks != 0 {
				t.Fatal(locks, err)
			}
			if other, _, err := b.Submit(ctx, nativeRequest(image)); !errors.Is(err, ErrConversionActive) || other != nil {
				t.Fatal(other, err)
			}
			execSQL(t, s, "UPDATE builds SET next_run_at=now() WHERE id=$1", p.ID)
			p, err = s.NextPublication(ctx, a.EntryScope)
			if err != nil || p.Phase != "sending" || p.Referrer != expected {
				t.Fatal(p, err)
			}
			denial := BuildFailureInfo{Code: "acr_http_403", Phase: "push", RegistryError: true}
			switch outcome {
			case "verified":
				if ok, err := s.AdvancePublication(ctx, p, true); err != nil || !ok {
					t.Fatal(ok, err)
				}
			case "reuse":
				execSQL(t, s, "UPDATE builds SET deadline_at=now()-interval '1 second' WHERE id=$1", p.ID)
				if ok, err := s.SkipConversionPublication(ctx, p); err != nil || !ok {
					t.Fatal(ok, err)
				}
				got, err := s.GetBuild(ctx, a.EntryScope, p.ID)
				if err != nil || got.State != "succeeded" {
					t.Fatal(got, err)
				}
				if ok, err := s.AdvancePublication(ctx, p, true); err != nil || ok {
					t.Fatal("stale receipt", ok, err)
				}
			case "denied":
				if err := s.RejectReferrer(ctx, p, "denied", denial); err != nil {
					t.Fatal(err)
				}
				record, err := s.GetBuild(ctx, a.EntryScope, p.ID)
				if err != nil || record.FailureInfo == nil || *record.FailureInfo != denial {
					t.Fatal(record, err)
				}
			case "lost then denied":
				execSQL(t, s, "UPDATE execution_outputs SET send_after=now() WHERE build_id=$1", p.ID)
				if ok, err := s.AdvancePublication(ctx, p, false); err != nil || !ok {
					t.Fatal(ok, err)
				}
				if err := s.RejectReferrer(ctx, p, "denied", denial); err != nil {
					t.Fatal(err)
				}
				if _, _, err := b.Submit(ctx, nativeRequest(image)); !errors.Is(err, ErrConversionActive) {
					t.Fatal(err)
				}
				execSQL(t, s, "UPDATE builds SET deadline_at=now()-interval '46 seconds',next_run_at=now() WHERE id=$1", p.ID)
				if _, err = s.NextPublication(ctx, a.EntryScope); !errors.Is(err, ErrNoExecution) {
					t.Fatal(err)
				}
				if ok, err := s.AdvancePublication(ctx, p, false); ok || err != nil {
					t.Fatal(ok, err)
				}
			}
			if next, _, err := b.Submit(ctx, nativeRequest(image)); err != nil || next.ID == rec.ID {
				t.Fatal(next, err)
			}
		})
	}
}
