package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type ExecutionOutcome string

const (
	ExecutionConversionSkipped ExecutionOutcome = "conversion_skipped"
	executionReused            ExecutionOutcome = "direct_reuse"
	ExecutionSucceeded         ExecutionOutcome = "succeeded"
	ExecutionFailed            ExecutionOutcome = "failed"
	ExecutionRetry             ExecutionOutcome = "retry"
	executionRecovery          ExecutionOutcome = "owner_recovery"
	ExecutionRegistryWait      ExecutionOutcome = "registry_wait"
	ExecutionInputWait         ExecutionOutcome = "input_wait"
	ExecutionCanceled          ExecutionOutcome = "canceled"
	ExecutionUncertain         ExecutionOutcome = "uncertain"
)

type activeExecution struct {
	failureInfo                        *BuildFailureInfo
	verifiedReuse                      bool
	id, owner, imageType, stage        string
	generation, count                  int64
	live, canceled, completedOCI, push bool
	ownerConfirmed                     bool
	options                            json.RawMessage
}

// First lock the row; only then sample the database clock. Time spent waiting
// for a row lock cannot turn an expired owner into a valid one.
func lockExecution(ctx context.Context, tx pgx.Tx, id string) (*activeExecution, error) {
	var key string
	if err := tx.QueryRow(ctx, "SELECT id FROM builds WHERE id=$1 AND execution_owner IS NOT NULL FOR NO KEY UPDATE", id).Scan(&key); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrLeaseLost
		}
		return nil, err
	}
	b := &activeExecution{id: key}
	err := tx.QueryRow(ctx, `SELECT execution_generation,execution_owner,image_type,solve_count,completed_oci,push,options,
		lease_until>clock_timestamp(),cancel_requested_at IS NOT NULL OR deadline_at<=clock_timestamp(),
		COALESCE((SELECT stage FROM execution_solves a WHERE a.build_id=b.id AND a.generation=b.execution_generation AND a.finished_at IS NULL),'')
		FROM builds b WHERE id=$1`, id).Scan(&b.generation, &b.owner, &b.imageType, &b.count, &b.completedOCI, &b.push, &b.options, &b.live, &b.canceled, &b.stage)
	return b, err
}

func withCurrent(ctx context.Context, tx pgx.Tx, l *ExecutionLease, allowCanceled bool) (*activeExecution, error) {
	if l == nil || l.Build == nil {
		return nil, ErrLeaseLost
	}
	b, err := lockExecution(ctx, tx, l.Build.ID)
	if err != nil {
		return nil, err
	}
	if b.generation != l.Generation || b.owner != l.Owner || !b.live {
		return nil, ErrLeaseLost
	}
	if b.canceled && !allowCanceled {
		return nil, ErrExecutionCanceled
	}
	b.ownerConfirmed = true
	return b, nil
}

// Pin the push registry for routing-enabled modes. The executor derives the
// v1 scheduling digest from the extracted context and persists the target so
// publication and every later claim or recovery reuse it instead of re-routing.
func (s *Store) UpdateRoutedTarget(ctx context.Context, l *ExecutionLease, target string) error {
	if target == "" {
		return errors.New("empty routed target")
	}
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, false)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE builds SET routed_target=$2 WHERE id=$1`, b.id, target)
		return err
	})
}

func (l *ExecutionLease) SolveRef(stage string) string {
	return solveRef(l.Build.ID, l.Generation, stage)
}

func solveRef(id string, generation int64, stage string) string {
	return fmt.Sprintf("durable-%s-%d-%s", id, generation, stage)
}

func (s *Store) RenewExecution(ctx context.Context, l *ExecutionLease, ttl time.Duration) error {
	if ttl.Microseconds() <= 0 {
		return errors.New("invalid execution lease duration")
	}
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, false)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE builds SET lease_until=least(deadline_at,clock_timestamp()+$2::bigint*interval '1 microsecond') WHERE id=$1`, b.id, ttl.Microseconds())
		return err
	})
}

// Persist a possible outbound Solve before crossing the worker RPC boundary.
// A generation may issue at most one RPC per stage, including after an ambiguous commit.
func (s *Store) StartSolve(ctx context.Context, l *ExecutionLease, stage string) error {
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, false)
		if err != nil {
			return err
		}
		next := b.imageType
		if next == "both" {
			next = "oci"
			if b.completedOCI {
				next = "nydus"
			}
		}
		if (stage != "oci" && stage != "nydus") || stage != next || b.stage != "" {
			return errors.New("invalid execution stage transition")
		}
		retry, _, err := b.retryPolicy()
		if err != nil {
			return err
		}
		if b.count > retry {
			return errors.New("execution solve budget exhausted")
		}
		if _, err = tx.Exec(ctx, `INSERT INTO execution_solves (build_id,generation,stage,solve_ref) VALUES($1,$2,$3,$4)`, b.id, b.generation, stage, l.SolveRef(stage)); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE builds b SET state='running', started_at=COALESCE(started_at,clock_timestamp()),
			solve_count=solve_count+1,worker_addr=COALESCE(a.worker_addr,w.addr),node_ip=COALESCE(a.worker_node_ip,w.node_ip),error=NULL
			FROM execution_attempts a JOIN executor_workers w ON w.uid=a.worker
			WHERE b.id=$1 AND a.build_id=b.id AND a.generation=$2`, b.id, b.generation)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE execution_attempts SET solve_at=COALESCE(solve_at,clock_timestamp()) WHERE build_id=$1 AND generation=$2`, b.id, b.generation)
		return err
	})
}

// ObserveExecutionSolve records positive worker progress for the exact ref of a
// live Solve. A different worker cannot replace an already-observed identity.
func (s *Store) ObserveExecutionSolve(ctx context.Context, l *ExecutionLease, stage, workerFingerprint string) error {
	if strings.TrimSpace(workerFingerprint) == "" || len(workerFingerprint) > 4096 {
		return errors.New("invalid observed worker fingerprint")
	}
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, false)
		if err != nil {
			return err
		}
		if b.stage == "" || b.stage != stage {
			return errors.New("no matching active Solve for worker observation")
		}
		tag, err := tx.Exec(ctx, `UPDATE execution_solves SET observed_worker=$5
			WHERE build_id=$1 AND generation=$2 AND stage=$3 AND solve_ref=$4 AND finished_at IS NULL
			  AND (observed_worker IS NULL OR observed_worker=$5)`, b.id, b.generation, stage, l.SolveRef(stage), workerFingerprint)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("observation conflicts with the registered Solve or worker")
		}
		return nil
	})
}

// In non-publishing both mode the second independent Solve has its own budget.
func (s *Store) CompleteExecutionOCI(ctx context.Context, l *ExecutionLease) error {
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, false)
		if err != nil {
			return err
		}
		if b.imageType != "both" || b.stage != "oci" || b.completedOCI {
			return errors.New("no current OCI stage to complete")
		}
		if _, err = tx.Exec(ctx, `UPDATE execution_solves SET finished_at=clock_timestamp(),outcome='succeeded' WHERE build_id=$1 AND generation=$2 AND stage='oci'`, b.id, b.generation); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE builds SET completed_oci=true,solve_count=0 WHERE id=$1", b.id)
		return err
	})
}

func (b *activeExecution) retryPolicy() (int64, time.Duration, error) {
	opts := struct {
		Retry    int64 `json:"retry"`
		Interval int64 `json:"retry_interval_seconds"`
	}{Retry: 3, Interval: 10}
	if err := json.Unmarshal(b.options, &opts); err != nil {
		return 0, 0, err
	}
	if opts.Retry < 0 || opts.Interval < 0 {
		return 0, 0, errors.New("invalid stored retry policy")
	}
	// Any larger interval is already beyond every representable Go deadline.
	return opts.Retry, time.Duration(min(opts.Interval, int64((1<<63-1)/time.Second))) * time.Second, nil
}

func (s *Store) FinishExecution(ctx context.Context, l *ExecutionLease, outcome ExecutionOutcome, detail string, backoff time.Duration) error {
	return s.FinishExecutionWithFailure(ctx, l, outcome, detail, backoff, nil)
}

// FinishExecutionWithFailure commits the sanitized detail and its classification
// under the same lease fence. Only a terminal failure can expose the metadata.
func (s *Store) FinishExecutionWithFailure(ctx context.Context, l *ExecutionLease, outcome ExecutionOutcome, detail string, backoff time.Duration, info *BuildFailureInfo) error {
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, true)
		if err != nil {
			return err
		}
		b.failureInfo = info
		return b.finish(ctx, tx, outcome, detail, backoff)
	})
}

// The five preceding generations suffice to reconstruct this job's capped
// backoff after a process restart. An intervening Solve retry resets the streak.
func (b *activeExecution) inputWaitBackoff(ctx context.Context, tx pgx.Tx, requested time.Duration) (time.Duration, error) {
	const ceiling = 30 * time.Second
	if requested >= ceiling {
		return requested, nil
	}
	rows, err := tx.Query(ctx, `SELECT outcome IS NOT DISTINCT FROM 'input_wait' FROM execution_attempts
		WHERE build_id=$1 AND generation<$2 ORDER BY generation DESC LIMIT 5`, b.id, b.generation)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	delay := time.Second
	for rows.Next() {
		var waited bool
		if err := rows.Scan(&waited); err != nil {
			return 0, err
		}
		if !waited {
			break
		}
		delay *= 2
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	// Leave room for jitter even at the maximum so a batch does not wake
	// in lockstep. The normal range at the cap is (29.75s, 30s].
	delay = max(min(delay, ceiling-250*time.Millisecond), requested)
	jitter := time.Duration(1 + rand.Int64N(int64(min(250*time.Millisecond, ceiling-delay))))
	return delay + jitter, nil
}

func (b *activeExecution) finish(ctx context.Context, tx pgx.Tx, outcome ExecutionOutcome, detail string, backoff time.Duration) error {
	if backoff < 0 {
		return errors.New("negative execution backoff")
	}
	if len(detail) > 4096 {
		detail = detail[:4096]
	}
	detail = strings.ReplaceAll(strings.ToValidUTF8(detail, ""), "\x00", "")
	state := ""
	switch outcome {
	case ExecutionUncertain, ExecutionRetry:
		if b.stage == "" {
			return errors.New("retry requires an unfinished Solve")
		}
		retry, interval, err := b.retryPolicy()
		if err != nil {
			return err
		}
		state = "failed"
		if b.count <= retry {
			state = "queued"
		}
		if backoff == 0 {
			backoff = interval
		}
		if outcome == ExecutionUncertain {
			err = b.reserveSuspect(ctx, tx)
			if err != nil {
				return err
			}
		}
	case executionRecovery:
		// One fenced takeover after a lost owner, even with no client retries.
		if b.live || b.canceled || b.stage == "" {
			return ErrLeaseLost
		}
		var used bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM execution_attempts
			WHERE build_id=$1 AND outcome=$2)`, b.id, string(executionRecovery)).Scan(&used); err != nil {
			return err
		}
		state = "failed"
		if !used {
			state = "queued"
		}
	case ExecutionRegistryWait:
		if b.stage == "" {
			return errors.New("registry retry requires a started Solve")
		}
		retry, interval, err := b.retryPolicy()
		if err != nil {
			return err
		}
		state = "failed"
		// The external outage has its own bounded budget. Preserve ordinary Solve retries.
		var prior int
		err = tx.QueryRow(ctx, `SELECT count(*) FROM (SELECT 1 FROM execution_solves
            WHERE build_id=$1 AND stage=$2 AND outcome='registry_wait' LIMIT 8) r`, b.id, b.stage).Scan(&prior)
		if err != nil {
			return err
		}
		if retry > 0 && prior < 8 {
			state = "queued"
			ceiling := min(2*time.Minute, max(10*time.Second, min(interval, 2*time.Minute))*time.Duration(1<<min(prior, 4)))
			backoff = ceiling/2 + time.Duration(rand.Int64N(int64(ceiling/2)+1))
		}
	case ExecutionInputWait:
		if b.stage != "" {
			return errors.New("input wait during an unfinished Solve")
		}
		state = "queued"
		var err error
		backoff, err = b.inputWaitBackoff(ctx, tx, backoff)
		if err != nil {
			return err
		}
	case ExecutionConversionSkipped:
		if !b.isConversion() || b.stage != "" {
			return errors.New("only a native conversion can skip before Solve")
		}
		state = "succeeded"
		detail = "Nydus destination already exists"
	case executionReused:
		if !b.verifiedReuse || b.stage != "" {
			return errors.New("missing verified direct receipt")
		}
		state = "succeeded"
	case ExecutionSucceeded:
		if b.stage == "" || (b.imageType == "both" && b.stage != "nydus") {
			return errors.New("cannot succeed before the final Solve")
		}
		state = "succeeded"
	case ExecutionFailed:
		state = "failed"
	case ExecutionCanceled:
		state = "canceled"
	default:
		return errors.New("invalid execution outcome")
	}
	if b.canceled {
		state = "canceled"
		if detail == "" {
			detail = "execution canceled or deadline reached"
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE execution_solves SET finished_at=clock_timestamp(),outcome=$3 WHERE build_id=$1 AND generation=$2 AND finished_at IS NULL`, b.id, b.generation, string(outcome)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE execution_attempts SET finished_at=clock_timestamp(),outcome=$3,detail=$4,
		log_state=CASE WHEN log_state='open' THEN CASE WHEN $5 THEN 'draining' ELSE 'partial' END ELSE log_state END
		WHERE build_id=$1 AND generation=$2`, b.id, b.generation, string(outcome), detail, b.ownerConfirmed); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE builds SET state=$2,execution_owner=NULL,lease_until=NULL,
        solve_count=solve_count-CASE WHEN $5 AND $2='queued' THEN 1 ELSE 0 END,
		next_run_at=least(deadline_at,clock_timestamp()+$3::bigint*interval '1 microsecond'),
		finished_at=CASE WHEN $2='queued' THEN NULL ELSE clock_timestamp() END,
		error=CASE WHEN $2 IN ('succeeded','queued') THEN NULL ELSE NULLIF($4,'') END,
		failure_info=CASE WHEN $2='failed' THEN $6::jsonb END,
		worker_addr=CASE WHEN $2='queued' THEN '' ELSE worker_addr END,
		node_ip=CASE WHEN $2='queued' THEN '' ELSE node_ip END WHERE id=$1`, b.id, state, backoff.Microseconds(), detail, outcome == ExecutionRegistryWait || outcome == executionRecovery, b.failureInfo)
	return err
}

func (b *activeExecution) reserveSuspect(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `INSERT INTO execution_suspects(build_id,generation,stage,pool,node,worker,addr,solve_ref)
				SELECT a.build_id,a.generation,s.stage,a.pool,a.node,a.worker,COALESCE(a.worker_addr,w.addr),s.solve_ref
				FROM execution_attempts a JOIN executor_workers w ON w.uid=a.worker
				JOIN execution_solves s USING(build_id,generation)
				WHERE a.build_id=$1 AND a.generation=$2 AND s.stage=$3`, b.id, b.generation, b.stage)
	return err
}
