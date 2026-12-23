package durable

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// RecoverMissingPush requires a top-level private tag 404. ended is evidence
// for this exact Solve on its original worker; it says nothing about the tag.
func (s *Store) RecoverMissingPush(ctx context.Context, p ExpiredPush, ended bool) error {
	return s.recoverPush(ctx, p, nil, ended)
}

type Publication struct {
	// Referrer is the final digest. Digest identifies the private attempt.
	Referrer                                 string
	Conversion                               bool
	ID, Stage, Source, Target, Digest, Phase string
	Deadline                                 time.Time
	ReconcileOnly                            bool
}

// SealOutput atomically checkpoints the stage and closes its Solve. Final selection
// hands ownership to the publisher and releases the worker before any target PUT.
func (s *Store) SealOutput(ctx context.Context, l *ExecutionLease, p Publication) error {
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, false)
		if err != nil {
			return err
		}
		// Digest conversions always stage a private attempt before attaching the subject.
		pinned := b.isConversion() && strings.Contains(l.Build.Image, "@")
		if pinned && (p.Stage != "nydus" || p.Target != l.Build.Image) {
			return errors.New("invalid referrer publication target")
		}
		if s.directPush && !pinned {
			if !l.Build.Push || b.imageType != "both" || b.stage != "oci" || p.Stage != "oci" || p.Source == "" || p.Source != p.Target {
				return errors.New("invalid direct OCI checkpoint")
			}
			return checkpointOutput(ctx, tx, b, p, 0)
		}
		if !l.Build.Push || b.stage == "" || b.stage != p.Stage || p.Target == p.Source {
			return errors.New("invalid output checkpoint")
		}
		return checkpointOutput(ctx, tx, b, p, 2*time.Second)
	})
}

func checkpointOutput(ctx context.Context, tx pgx.Tx, b *activeExecution, p Publication, takeoverDelay time.Duration) error {
	phase := "selected"
	if p.Source == p.Target {
		phase = "verified"
	}
	if _, err := tx.Exec(ctx, "INSERT INTO execution_outputs(build_id,stage,source,target,digest,phase) VALUES($1,$2,$3,$4,$5,$6)", b.id, p.Stage, p.Source, p.Target, p.Digest, phase); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE execution_solves SET finished_at=clock_timestamp(),outcome='succeeded' WHERE build_id=$1 AND generation=$2 AND stage=$3", b.id, b.generation, p.Stage); err != nil {
		return err
	}
	if p.Stage == "oci" && b.imageType == "both" {
		_, err := tx.Exec(ctx, "UPDATE builds SET completed_oci=true,solve_count=0 WHERE id=$1", b.id)
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE execution_attempts SET finished_at=clock_timestamp(),outcome='succeeded',
		log_state=CASE WHEN log_state='open' THEN CASE WHEN $3 THEN 'draining' ELSE 'partial' END ELSE log_state END
		WHERE build_id=$1 AND generation=$2`, b.id, b.generation, b.ownerConfirmed); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, "UPDATE builds SET publishing=true,next_run_at=LEAST(deadline_at,clock_timestamp()+$2::bigint*interval '1 microsecond'),execution_owner=NULL,lease_until=NULL WHERE id=$1", b.id, takeoverDelay.Microseconds())
	return err
}

const expireConversionPublication = `UPDATE builds SET publishing=false,state='failed',
	finished_at=clock_timestamp(),error='conversion publication not confirmed before deadline'
	WHERE id=$1 AND (deadline_at+interval '45 seconds'<=clock_timestamp() OR NOT EXISTS
		(SELECT 1 FROM execution_outputs WHERE build_id=$1 AND phase='sending'))`

const publicationBuild = `SELECT id,deadline_at,publication_unknown,options @> '{"conversion":true}',
    COALESCE(options->>'referrer_digest','') FROM builds WHERE `

const publicationOutput = "SELECT stage,source,target,digest,phase FROM execution_outputs WHERE build_id=$1 AND "

// NextPublication reserves ordinary build targets. Conversions already own their input key.
// A sending row survives process death. A confirmed missing tag can acquire a bounded retry.
func (s *Store) NextPublication(ctx context.Context, scope string) (Publication, error) {
	// A deferred or retired row consumed work. Scan a bounded batch before
	// letting the executor sleep; the healthy direct path only claims its own ID.
	for range 32 {
		p, err := s.claimPublication(ctx, publicationBuild+`entry_scope=$1 AND (publishing OR publication_unknown) AND next_run_at<=clock_timestamp()
 ORDER BY next_run_at,id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED`, scope)
		if !errors.Is(err, ErrNoExecution) || p.ID == "" {
			return p, err
		}
	}
	return Publication{}, ErrNoExecution
}

// PublicationForExecution continues the sealed generation without waiting for a queue scan.
// The original lease has already been released. Both claim paths reserve the same targets.
func (s *Store) PublicationForExecution(ctx context.Context, l *ExecutionLease) (Publication, error) {
	return s.claimPublication(ctx, publicationBuild+`id=$1 AND execution_generation=$2 AND publishing FOR NO KEY UPDATE`, l.Build.ID, l.Generation)
}

func (s *Store) claimPublication(ctx context.Context, query string, args ...any) (p Publication, err error) {
	err = s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, query, args...).Scan(&p.ID, &p.Deadline, &p.ReconcileOnly, &p.Conversion, &p.Referrer); err != nil {
			return err
		}
		if p.ReconcileOnly {
			if _, err := tx.Exec(ctx, "UPDATE builds SET next_run_at=clock_timestamp()+interval '30 seconds' WHERE id=$1", p.ID); err != nil {
				return err
			}
			return tx.QueryRow(ctx, publicationOutput+"phase='sending' LIMIT 1", p.ID).Scan(&p.Stage, &p.Source, &p.Target, &p.Digest, &p.Phase)
		}
		var blocked, expired bool
		if err := tx.QueryRow(ctx, `UPDATE builds SET next_run_at=LEAST(deadline_at,clock_timestamp()+interval '2 seconds')
			WHERE id=$1 RETURNING clock_timestamp()>=deadline_at`, p.ID).Scan(&expired); err != nil {
			return err
		}
		if !p.Conversion {
			// An older publisher takes this key exclusively. New versions can share it.
			if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock_shared(1204437221,4)"); err != nil {
				return err
			}
			// Reserve intersecting sets in the same lock order before checking their owners.
			if _, err := tx.Exec(ctx, `WITH keys AS MATERIALIZED (
				SELECT DISTINCT hashtextextended(target, 0) AS key FROM execution_outputs
				WHERE build_id=$1 ORDER BY key
			) SELECT pg_advisory_xact_lock(key) FROM keys ORDER BY key`, p.ID); err != nil {
				return err
			}
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM execution_outputs o JOIN publication_targets t USING(target) WHERE o.build_id=$1 AND t.build_id<>$1),clock_timestamp()>=$2`, p.ID, p.Deadline).Scan(&blocked, &expired); err != nil {
				return err
			}
		}
		if expired {
			// A PUT authorized before the deadline may still be returning.
			// Keep the caller waiting for at most one send window. Only observe
			// the already armed stage; never authorize a new PUT in this window.
			err := tx.QueryRow(ctx, publicationOutput+`phase='sending' AND clock_timestamp() < $2::timestamptz + interval '45 seconds' LIMIT 1`, p.ID, p.Deadline).Scan(&p.Stage, &p.Source, &p.Target, &p.Digest, &p.Phase)
			if err == nil {
				p.ReconcileOnly = true
				_, err = tx.Exec(ctx, "UPDATE builds SET next_run_at=least(deadline_at+interval '45 seconds',clock_timestamp()+interval '2 seconds') WHERE id=$1", p.ID)
				return err
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if p.Conversion {
				// No sender can be armed after the deadline. Once its grace
				// window closes, a new request must recheck the registry.
				_, err = tx.Exec(ctx, expireConversionPublication, p.ID)
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE builds SET publishing=false,next_run_at=clock_timestamp()+interval '2 seconds',publication_unknown=EXISTS(SELECT 1 FROM execution_outputs WHERE build_id=$1 AND phase='sending'),state='failed',finished_at=clock_timestamp(),error=CASE WHEN EXISTS(SELECT 1 FROM execution_outputs WHERE build_id=$1 AND phase='sending') THEN 'publication outcome unknown; target quarantined' ELSE 'publication deadline exceeded' END WHERE id=$1`, p.ID); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `DELETE FROM publication_targets WHERE build_id=$1 AND NOT EXISTS(SELECT 1 FROM execution_outputs WHERE build_id=$1 AND phase='sending')`, p.ID)
			return err
		}
		if !p.Conversion {
			if blocked {
				return nil
			}
			if _, err := tx.Exec(ctx, "INSERT INTO publication_targets SELECT target,build_id FROM execution_outputs WHERE build_id=$1 ON CONFLICT DO NOTHING", p.ID); err != nil {
				return err
			}
		}
		return tx.QueryRow(ctx, publicationOutput+"phase<>'verified' ORDER BY stage DESC LIMIT 1", p.ID).Scan(&p.Stage, &p.Source, &p.Target, &p.Digest, &p.Phase)
	})
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && p.Stage == "") {
		err = ErrNoExecution
	}
	return
}

// AdvancePublication fences the preflight-to-send transition. A concurrent
// reconciler can only resend a confirmed missing target after the prior send window.
func (s *Store) AdvancePublication(ctx context.Context, p Publication, verified bool) (bool, error) {
	changed := false
	err := s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		var id string
		var unknown, conversion bool
		err := tx.QueryRow(ctx, `SELECT id,publication_unknown,options @> '{"conversion":true}' FROM builds WHERE id=$1 AND
			(publication_unknown OR (publishing AND (deadline_at>clock_timestamp() OR
			($2 AND $3='sending' AND deadline_at+interval '45 seconds'>clock_timestamp())))) FOR NO KEY UPDATE`, p.ID, verified, p.Phase).Scan(&id, &unknown, &conversion)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if unknown && (!verified || p.Phase != "sending") {
			return nil
		}
		next := "sending"
		if verified {
			next = "verified"
		} else {
			// Old executors can arm rows during a rolling update. Start the
			// quiet period on first observation without granting a resend.
			if p.Phase == "sending" {
				tag, err := tx.Exec(ctx, `UPDATE execution_outputs SET send_count=1,send_after=clock_timestamp()+interval '45 seconds'
					WHERE build_id=$1 AND stage=$2 AND phase='sending' AND send_count=0`, id, p.Stage)
				if err != nil || tag.RowsAffected() != 0 {
					return err
				}
			}
			// Refreshing send_after fences competing recovery callers, even if both
			// observed the same 404. Each registry operation is capped at 30s.
			tag, err := tx.Exec(ctx, `UPDATE execution_outputs o SET phase='sending',
				send_count=send_count+1,send_after=clock_timestamp()+interval '45 seconds'
				WHERE build_id=$1 AND stage=$2 AND phase=$3 AND digest=$4
				AND ($5 OR EXISTS (SELECT 1 FROM publication_targets t WHERE t.target=o.target AND t.build_id=o.build_id))
				AND (phase='selected' OR (phase='sending' AND send_count BETWEEN 1 AND 2 AND send_after<=clock_timestamp()))`,
				id, p.Stage, p.Phase, p.Digest, conversion)
			changed = err == nil && tag.RowsAffected() == 1
			if changed && conversion && strings.Contains(p.Target, "@") {
				// Save only this attempt's final digest for lost-receipt recovery.
				tag, err = tx.Exec(ctx, `UPDATE builds SET options=jsonb_set(options,'{referrer_digest}',to_jsonb($2::text))
					WHERE id=$1 AND $2<>'' AND (NOT options ? 'referrer_digest' OR options->>'referrer_digest'=$2)`, id, p.Referrer)
				if err == nil && tag.RowsAffected() != 1 {
					return errors.New("changed or missing conversion referrer digest")
				}
			}
			return err
		}
		tag, err := tx.Exec(ctx, "UPDATE execution_outputs SET phase=$5 WHERE build_id=$1 AND stage=$2 AND phase=$3 AND digest=$4", id, p.Stage, p.Phase, p.Digest, next)
		if err != nil {
			return err
		}
		changed = tag.RowsAffected() == 1
		if !changed {
			return nil
		}
		if unknown {
			if _, err = tx.Exec(ctx, "UPDATE builds SET publication_unknown=false,error='publication deadline exceeded; pending write verified after deadline' WHERE id=$1", id); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, "DELETE FROM publication_targets WHERE build_id=$1", id)
			return err
		}
		tag, err = tx.Exec(ctx, `UPDATE builds SET publishing=false,state='succeeded',finished_at=clock_timestamp() WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM execution_outputs WHERE build_id=$1 AND phase<>'verified')`, id)
		if err != nil {
			return err
		}
		if !conversion && tag.RowsAffected() == 1 {
			_, err = tx.Exec(ctx, "DELETE FROM publication_targets WHERE build_id=$1", id)
		}
		return err
	})
	return changed, err
}

const (
	ExportRegistryInternal = "registry_internal_error"
	ExportRegistryTimeout  = "registry_gateway_timeout"
	ExportRegistryGateway  = "registry_bad_gateway"
	unconfirmedSolve       = "unconfirmed_solve"
	ExportFailed           = "worker_export_failed"
	ExportRegistryAuthTLS  = "registry_auth_tls_handshake_timeout"
)

func RegistryBackoff(kind string) bool {
	return kind == ExportRegistryTimeout || kind == ExportRegistryGateway || kind == ExportRegistryInternal
}

// ExportRetryOutcome selects a separate backoff budget for an exporter that
// reported a registry failure on a completed vertex.
func ExportRetryOutcome(kind string) ExecutionOutcome {
	if RegistryBackoff(kind) {
		return ExecutionRegistryWait
	}
	return ExecutionRetry
}

func (s *Store) RecordExportFailure(ctx context.Context, l *ExecutionLease, stage, fingerprint, kind string, info *BuildFailureInfo) error {
	if fingerprint == "" || (kind != ExportFailed && kind != ExportRegistryAuthTLS && !RegistryBackoff(kind)) {
		return errors.New("invalid worker export evidence")
	}
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, false)
		if err != nil {
			return err
		}
		if !l.Build.Push || stage == "" || b.stage != stage {
			return ErrLeaseLost
		}
		tag, err := tx.Exec(ctx, `UPDATE execution_solves SET export_error=$5,export_error_at=clock_timestamp(),observed_worker=$6,export_failure_info=$7
        WHERE build_id=$1 AND generation=$2 AND stage=$3 AND solve_ref=$4 AND finished_at IS NULL
        AND (observed_worker IS NULL OR observed_worker=$6)`, b.id, b.generation, stage, l.SolveRef(stage), kind, fingerprint, info)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrLeaseLost
		}
		_, err = tx.Exec(ctx, `UPDATE builds SET lease_until=clock_timestamp(),next_run_at=clock_timestamp() WHERE id=$1`, b.id)
		return err
	})
}

type ExpiredPush struct {
	Addr, ObservedWorker       string
	CheckWorker, RetiredWorker bool
	ID, Image, Stage, Ref      string
	Generation                 int64
}

// Reserve a short lookup interval, so an unreachable registry does not monopolize recovery.
func (s *Store) ExpiredPush(ctx context.Context, scope string) (p ExpiredPush, err error) {
	err = s.pool.QueryRow(ctx, `WITH pick AS (
 SELECT b.id,e.export_error IN ($2,$3,$4) AS gateway, COALESCE(e.export_error NOT IN ($2,$3,$4) AND e.manifest_missing_since<=clock_timestamp()-interval '15 seconds',false) AS check_worker FROM builds b JOIN execution_solves e ON e.build_id=b.id AND e.generation=b.execution_generation
 WHERE b.push AND (NOT $5 OR `+digestConversionSQL+`) AND b.entry_scope=$1 AND b.execution_owner IS NOT NULL AND b.lease_until<=clock_timestamp()
 AND b.next_run_at<=clock_timestamp() AND b.cancel_requested_at IS NULL AND b.deadline_at>clock_timestamp() AND e.finished_at IS NULL
 ORDER BY b.next_run_at,b.id LIMIT 1 FOR NO KEY UPDATE OF b SKIP LOCKED
 ), claimed AS (UPDATE builds b SET next_run_at=clock_timestamp()+CASE WHEN pick.gateway THEN interval '15 seconds'+random()*interval '15 seconds' WHEN pick.check_worker THEN interval '16 seconds' ELSE interval '3 seconds' END FROM pick WHERE b.id=pick.id
 RETURNING b.id,execution_generation,COALESCE(NULLIF(routed_target,''),image) AS image,worker_addr,pick.check_worker)
 SELECT c.id,c.image,e.stage,e.solve_ref,c.execution_generation,c.worker_addr,COALESCE(e.observed_worker,''),
 c.check_worker, EXISTS (SELECT 1 FROM execution_attempts a JOIN executor_retired_workers r ON r.uid=a.worker WHERE a.build_id=c.id AND a.generation=c.execution_generation) FROM claimed c JOIN execution_solves e ON e.build_id=c.id AND e.generation=c.execution_generation AND e.finished_at IS NULL`, scope, ExportRegistryGateway, ExportRegistryInternal, ExportRegistryTimeout, s.directPush).Scan(&p.ID, &p.Image, &p.Stage, &p.Ref, &p.Generation, &p.Addr, &p.ObservedWorker, &p.CheckWorker, &p.RetiredWorker)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNoExecution
	}
	return
}

// A private attempt tag identifies exactly one generation. Its manifest can already
// exist even when the old process never received the exporter response.
func (s *Store) RecoverPush(ctx context.Context, p ExpiredPush, out *Publication) error {
	return s.recoverPush(ctx, p, out, false)
}

func (s *Store) recoverPush(ctx context.Context, p ExpiredPush, out *Publication, ended bool) error {
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := lockExecution(ctx, tx, p.ID)
		if err != nil {
			return err
		}
		if b.generation != p.Generation || b.live || b.canceled || b.stage != p.Stage {
			return ErrLeaseLost
		}
		if p.Ref != solveRef(p.ID, p.Generation, p.Stage) {
			return ErrLeaseLost
		}
		if out == nil {
			var kind string
			var windowElapsed bool
			retries, _, err := b.retryPolicy()
			if err != nil {
				return err
			}
			// No normal retries remain. Treat an abandoned push as unconfirmed,
			// not as proof of exporter failure. Require two negative tag checks
			// and positive worker completion before spending a recovery slot.
			var marker any
			if b.count > retries {
				marker = unconfirmedSolve
			}
			err = tx.QueryRow(ctx, `UPDATE execution_solves SET
                export_error=COALESCE(export_error,$5::text),
                export_error_at=CASE WHEN COALESCE(export_error,$5::text) IS NOT NULL THEN COALESCE(export_error_at,clock_timestamp()) END,
                manifest_missing_since=CASE WHEN COALESCE(export_error,$5::text) IS NOT NULL THEN COALESCE(manifest_missing_since,clock_timestamp()) END
                WHERE build_id=$1 AND generation=$2 AND stage=$3 AND solve_ref=$4 AND finished_at IS NULL
                RETURNING COALESCE(export_error,''),COALESCE(manifest_missing_since<=clock_timestamp()-interval '15 seconds',false),export_failure_info`,
				b.id, b.generation, p.Stage, p.Ref, marker).Scan(&kind, &windowElapsed, &b.failureInfo)
			if err != nil {
				return err
			}
			if RegistryBackoff(kind) {
				// A terminal exporter vertex was joined before recording this failure.
				// The caller independently confirmed the top-level private tag is absent.
				return b.finish(ctx, tx, ExecutionRegistryWait, p.Stage+" export: "+kind, 0)
			}
			if kind != "" {
				if !ended || !windowElapsed {
					return nil
				}
				if kind == unconfirmedSolve {
					return b.finish(ctx, tx, executionRecovery, p.Stage+" solve ended without a private manifest", 0)
				}
				return b.finish(ctx, tx, ExecutionRetry, p.Stage+" export: "+kind, 0)
			}
			return b.finish(ctx, tx, ExecutionUncertain, "executor lost before attempt manifest became visible", 0)
		}
		if out.Stage != b.stage {
			return errors.New("stale recovery stage")
		}
		if err = b.reserveSuspect(ctx, tx); err != nil {
			return err
		}
		if err = checkpointOutput(ctx, tx, b, *out, 0); err != nil {
			return err
		}
		if b.imageType == "both" && p.Stage == "oci" {
			b.stage = ""
			return b.finish(ctx, tx, ExecutionInputWait, "recovered OCI attempt from registry", 0)
		}
		return nil
	})
}
