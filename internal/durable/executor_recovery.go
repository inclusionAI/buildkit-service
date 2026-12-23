package durable

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

// Reap this executor's eligible jobs. Recoverable push attempts first probe
// their private registry references in ExpiredPush. A lost preparing owner
// costs no Solve. Outstanding RPCs become suspect capacity until reconciled.
// Keep the two mutually exclusive expiry predicates separate so PostgreSQL can use their
// partial indexes. Merge the ordered results before applying the global limit. Ordering by
// lease_until is sufficient for owned jobs because lease renewal never extends past the
// deadline.
const leaseCandidatesBase = `SELECT id,lease_until FROM builds WHERE entry_scope=$1 AND (NOT push OR $2) AND NOT publishing
 AND execution_owner IS NOT NULL AND lease_until<=$4`

const leaseCandidatesOrder = ` ORDER BY lease_until,id LIMIT $3 FOR NO KEY UPDATE SKIP LOCKED`

// Digest conversions always stage a private output, including on direct
// executors. The reaper and ExpiredPush must agree on who owns recovery.
const digestConversionSQL = `(options @> '{"conversion":true}' AND strpos(image,'@')>0)`
const directLeaseCandidatesSQL = leaseCandidatesBase + `
 AND NOT (` + digestConversionSQL + ` AND ` + recoverablePushSQL + `)` + leaseCandidatesOrder

const reapLeaseCandidatesSQL = leaseCandidatesBase + ` AND NOT (` + recoverablePushSQL + `)` + leaseCandidatesOrder
const recoverablePushSQL = `push AND deadline_at>$4 AND cancel_requested_at IS NULL
 AND EXISTS(SELECT 1 FROM execution_solves e WHERE e.build_id=builds.id AND e.generation=builds.execution_generation AND e.finished_at IS NULL)`

const reapDeadlineCandidatesSQL = `SELECT id,deadline_at FROM builds WHERE entry_scope=$1 AND (NOT push OR $2) AND NOT publishing
 AND execution_owner IS NULL AND state='queued' AND deadline_at<=$4
 ORDER BY deadline_at,id LIMIT $3 FOR NO KEY UPDATE SKIP LOCKED`

func (s *Store) ReapExecutions(ctx context.Context, scope string, limit int) (int, error) {
	if scope == "" || limit < 1 || limit > 1024 {
		return 0, errors.New("invalid execution recovery batch")
	}
	n := 0
	err := s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		type expiredExecution struct {
			id    string
			owned bool
			ord   time.Time
		}
		collect := func(sql string, owned bool, args ...any) ([]expiredExecution, error) {
			rows, err := tx.Query(ctx, sql, args...)
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			return pgx.CollectRows(rows, func(r pgx.CollectableRow) (expiredExecution, error) {
				var e expiredExecution
				e.owned = owned
				return e, r.Scan(&e.id, &e.ord)
			})
		}
		// Bind one database timestamp for both queries to avoid executor clock skew and let the
		// planner estimate selectivity from column statistics.
		var cutoff time.Time
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&cutoff); err != nil {
			return err
		}
		// Only an operator-confirmed retired worker or positive Solve evidence
		// releases ambiguous capacity. Losing membership alone is insufficient.
		if _, err := tx.Exec(ctx, `DELETE FROM execution_suspects s USING builds b, executor_retired_workers r
			WHERE s.build_id=b.id AND b.entry_scope=$1 AND r.uid=s.worker`, scope); err != nil {
			return err
		}
		leaseSQL := reapLeaseCandidatesSQL
		if s.directPush {
			// Ordinary direct pushes have no private manifest to probe.
			leaseSQL = directLeaseCandidatesSQL
		}
		lease, err := collect(leaseSQL, true, scope, s.publish, limit, cutoff)
		if err != nil {
			return err
		}
		queued, err := collect(reapDeadlineCandidatesSQL, false, scope, s.publish, limit, cutoff)
		if err != nil {
			return err
		}
		batch := append(lease, queued...)
		sort.Slice(batch, func(i, j int) bool {
			if !batch[i].ord.Equal(batch[j].ord) {
				return batch[i].ord.Before(batch[j].ord)
			}
			return batch[i].id < batch[j].id
		})
		if len(batch) > limit {
			batch = batch[:limit]
		}
		for _, e := range batch {
			if !e.owned {
				if _, err := tx.Exec(ctx, `UPDATE builds SET state='canceled',finished_at=clock_timestamp(),error='context deadline exceeded' WHERE id=$1`, e.id); err != nil {
					return err
				}
			} else {
				b, err := lockExecution(ctx, tx, e.id)
				if err != nil {
					return err
				}
				outcome := ExecutionInputWait
				if b.stage != "" {
					outcome = ExecutionUncertain
				}
				// With retry=0 an owner crash must still allow one fenced takeover.
				// Preserve the old worker reservation until its RPC is reconciled.
				if s.directPush && b.push && b.stage != "" && !b.canceled {
					retry, _, err := b.retryPolicy()
					if err != nil {
						return err
					}
					if b.count > retry {
						if err := b.reserveSuspect(ctx, tx); err != nil {
							return err
						}
						outcome = executionRecovery
					}
				}
				detail := "executor lease expired"
				if b.canceled {
					if err := tx.QueryRow(ctx, `SELECT CASE WHEN cancel_requested_at IS NOT NULL THEN 'execution canceled'
					 WHEN lease_until < deadline_at THEN 'deadline exceeded after executor lease loss'
					 ELSE 'execution deadline exceeded' END FROM builds WHERE id=$1`, b.id).Scan(&detail); err != nil {
						return err
					}
				}
				if s.publish && b.stage != "" && b.canceled {
					if err := tx.QueryRow(ctx, `SELECT COALESCE(stage || ' export: ' || export_error || '; result unconfirmed at cancellation or deadline',$4)
                        FROM execution_solves WHERE build_id=$1 AND generation=$2 AND stage=$3`, b.id, b.generation, b.stage, detail).Scan(&detail); err != nil {
						return err
					}
				}
				if err := b.finish(ctx, tx, outcome, detail, 0); err != nil {
					return err
				}
			}
			n++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

type SuspectSolve struct {
	BuildID, Stage, Pool, WorkerUID, Addr, Ref string
	ObservedWorker                             string
	Generation                                 int64
	SuspectSince                               time.Time
}

// Delay repeat probes so separate reconcilers and a permanently unreachable
// worker cannot starve other unresolved RPCs.
func (s *Store) SuspectSolves(ctx context.Context, pool string, limit int) ([]SuspectSolve, error) {
	if pool == "" || limit < 1 || limit > 1024 {
		return nil, errors.New("invalid suspect probe batch")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := s.pool.Query(ctx, `WITH probes AS (UPDATE execution_suspects SET next_probe_at=clock_timestamp()+interval '2 seconds'
		WHERE (build_id,generation,stage) IN (SELECT build_id,generation,stage FROM execution_suspects
			WHERE pool=$1 AND next_probe_at<=clock_timestamp() ORDER BY next_probe_at,suspect_since,build_id
			LIMIT $2 FOR UPDATE SKIP LOCKED)
		RETURNING build_id,generation,stage,pool,worker,addr,solve_ref,suspect_since)
		SELECT p.build_id,p.generation,p.stage,p.pool,p.worker,p.addr,p.solve_ref,p.suspect_since,COALESCE(s.observed_worker,'')
		FROM probes p LEFT JOIN execution_solves s USING (build_id,generation,stage,solve_ref)`, pool, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (SuspectSolve, error) {
		var q SuspectSolve
		err := r.Scan(&q.BuildID, &q.Generation, &q.Stage, &q.Pool, &q.WorkerUID, &q.Addr, &q.Ref, &q.SuspectSince, &q.ObservedWorker)
		return q, err
	})
}

// The caller must have verified completion of this exact Solve ref or the
// disappearance of the original worker UID before releasing the reservation.
func (s *Store) ReleaseSuspectSolve(ctx context.Context, q SuspectSolve) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := s.pool.Exec(ctx, `DELETE FROM execution_suspects WHERE build_id=$1 AND generation=$2 AND stage=$3 AND pool=$4 AND worker=$5 AND addr=$6 AND solve_ref=$7`,
		q.BuildID, q.Generation, q.Stage, q.Pool, q.WorkerUID, q.Addr, q.Ref)
	return err
}
