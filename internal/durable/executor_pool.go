package durable

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type ExecutorWorker struct {
	UID, Node, NodeIP, Addr string
	NodeLimit, WorkerLimit  int
}

type ExecutorPool struct {
	Name    string
	Limit   int
	Workers []ExecutorWorker
}

var ErrNoExecution = errors.New("no eligible execution or free resource")
var ErrLeaseLost = errors.New("execution lease is no longer current")
var ErrExecutionCanceled = errors.New("execution canceled or deadline reached")

type ExecutionLease struct {
	Build                *BuildRecord
	Generation           int64
	Owner, Pool          string
	Worker               ExecutorWorker
	ExpiresAt            time.Time
	CompletedOCI         bool
	OCISource, OCIDigest string
}

func (s *Store) executionTx(ctx context.Context, run func(context.Context, pgx.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
			return err
		}
		return run(ctx, tx)
	})
}

// Both registration and admission serialize the short quota decision. Reads
// after the lock see the preceding transaction's reservations at READ COMMITTED.
func lockExecutionCapacity(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(1204437221,3)")
	return err
}

// Pool membership and all three limits are fixed by first registration.
// Inconsistent configurations on another executor fail before it polls tasks.
func (s *Store) RegisterExecutorPool(ctx context.Context, p ExecutorPool) error {
	if p.Name == "" || p.Limit <= 0 || len(p.Workers) == 0 {
		return errors.New("invalid executor pool")
	}
	seen := make(map[string]bool)
	for _, w := range p.Workers {
		if w.UID == "" || w.Node == "" || w.Addr == "" || w.WorkerLimit <= 0 || w.NodeLimit <= 0 || seen[w.UID] {
			return errors.New("invalid or duplicate executor worker")
		}
		seen[w.UID] = true
	}
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := lockExecutionCapacity(ctx, tx); err != nil {
			return err
		}
		result, err := tx.Exec(ctx, "INSERT INTO executor_pools VALUES($1,$2) ON CONFLICT DO NOTHING", p.Name, p.Limit)
		if err != nil {
			return err
		}
		newPool := result.RowsAffected() == 1
		for _, w := range p.Workers {
			if newPool {
				if _, err := tx.Exec(ctx, "INSERT INTO executor_nodes VALUES($1,$2) ON CONFLICT DO NOTHING", w.Node, w.NodeLimit); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, "INSERT INTO executor_workers(uid,node,addr,node_ip,capacity) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING", w.UID, w.Node, w.Addr, w.NodeIP, w.WorkerLimit); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, "INSERT INTO executor_pool_workers VALUES($1,$2)", p.Name, w.UID); err != nil {
					return err
				}
			}
			var matches bool
			err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM executor_pool_workers m JOIN executor_pools p ON p.name=m.pool
				JOIN executor_workers w ON w.uid=m.worker JOIN executor_nodes n ON n.name=w.node
				WHERE p.name=$1 AND p.capacity=$2 AND w.uid=$3 AND w.node=$4 AND w.addr=$5 AND w.node_ip=$6 AND w.capacity=$7 AND n.capacity=$8)`,
				p.Name, p.Limit, w.UID, w.Node, w.Addr, w.NodeIP, w.WorkerLimit, w.NodeLimit).Scan(&matches)
			if err != nil {
				return err
			}
			if !matches {
				return fmt.Errorf("executor quota or membership mismatch for %s/%s", p.Name, w.UID)
			}
		}
		var count int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM executor_pool_workers WHERE pool=$1", p.Name).Scan(&count); err != nil {
			return err
		}
		if count != len(p.Workers) {
			return fmt.Errorf("executor pool %s has different membership", p.Name)
		}
		return nil
	})
}

// EnablePushExecution is configured once, before starting executor goroutines.
func (s *Store) EnablePushExecution() { s.publish = true }

func (s *Store) runnable() string {
	filter := "AND NOT push "
	if s.publish {
		filter = ""
	}
	return `entry_scope=$1 ` + filter + `AND state='queued' AND execution_owner IS NULL
	AND next_run_at<=clock_timestamp() AND deadline_at>clock_timestamp() AND cancel_requested_at IS NULL`
}

// Peek returns an unreserved task for worker affinity computation. Claim checks
// its eligibility again against the database clock after taking the quota lock.
func (s *Store) PeekExecution(ctx context.Context, scope string, allowPush bool) (*BuildRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	predicate := s.runnable()
	if !allowPush && s.publish {
		predicate += " AND NOT push"
	}
	rec, err := scanBuild(s.pool.QueryRow(ctx, selectBuild+" AND "+predicate+" ORDER BY created_at,id LIMIT 1", scope))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoExecution
	}
	return rec, err
}

func (s *Store) ClaimExecution(ctx context.Context, scope, buildID, owner, pool string, orderedWorkerUIDs []string, ttl time.Duration) (*ExecutionLease, error) {
	if owner == "" || scope == "" || pool == "" || buildID == "" || ttl.Microseconds() <= 0 {
		return nil, errors.New("invalid execution claim")
	}
	l := &ExecutionLease{Owner: owner, Pool: pool}
	err := s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := lockExecutionCapacity(ctx, tx); err != nil {
			return err
		}
		rec, err := scanBuild(tx.QueryRow(ctx, selectBuild+" AND "+s.runnable()+" AND id=$2 FOR NO KEY UPDATE SKIP LOCKED", scope, buildID))
		if err != nil {
			return err
		}
		l.Build = rec
		if _, err := tx.Exec(ctx, "INSERT INTO executor_scope_pools VALUES($1,$2) ON CONFLICT DO NOTHING", scope, pool); err != nil {
			return err
		}
		var bound string
		if err := tx.QueryRow(ctx, "SELECT pool FROM executor_scope_pools WHERE scope=$1", scope).Scan(&bound); err != nil {
			return err
		}
		if bound != pool {
			return fmt.Errorf("scope %s is bound to a different executor pool", scope)
		}
		w := &l.Worker
		// Count all live reservations, including those made through overlapping pools.
		// Prefer spare capacity on the physical node before choosing a worker on it.
		err = tx.QueryRow(ctx, `WITH live AS MATERIALIZED (
				SELECT pool,node,worker,false AS suspect FROM execution_attempts WHERE finished_at IS NULL
				UNION ALL SELECT pool,node,worker,true FROM execution_suspects
			), node_load AS (
				SELECT node,count(*) AS used FROM live GROUP BY node
			), worker_load AS (
				SELECT worker,count(*) AS used,bool_or(suspect) AS suspect FROM live GROUP BY worker
			)
			SELECT w.uid,w.node,w.node_ip,w.addr,n.capacity,w.capacity
			FROM executor_pool_workers m JOIN executor_pools p ON p.name=m.pool
			JOIN executor_workers w ON w.uid=m.worker JOIN executor_nodes n ON n.name=w.node
			LEFT JOIN node_load nl ON nl.node=n.name LEFT JOIN worker_load wl ON wl.worker=w.uid
			WHERE m.pool=$1 AND w.uid=ANY($2::text[])
			AND (SELECT count(*) FROM live WHERE pool=$1)<p.capacity
			AND coalesce(nl.used,0)<n.capacity AND coalesce(wl.used,0)<w.capacity
			ORDER BY coalesce(wl.suspect,false),
				w.uid IS NOT DISTINCT FROM (SELECT a.worker FROM execution_attempts a WHERE a.build_id=$3
					AND a.outcome IN ('retry','uncertain','input_wait') ORDER BY a.generation DESC LIMIT 1),
				coalesce(nl.used,0)::double precision/n.capacity,
				coalesce(wl.used,0)::double precision/w.capacity,
				array_position($2::text[],w.uid) LIMIT 1`, pool, orderedWorkerUIDs, buildID).Scan(&w.UID, &w.Node, &w.NodeIP, &w.Addr, &w.NodeLimit, &w.WorkerLimit)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `UPDATE builds SET execution_generation=execution_generation+1,execution_owner=$2,
			lease_until=least(deadline_at,clock_timestamp()+$3::bigint*interval '1 microsecond')
			WHERE id=$1 AND deadline_at>clock_timestamp() RETURNING execution_generation,lease_until,completed_oci`,
			buildID, owner, ttl.Microseconds()).Scan(&l.Generation, &l.ExpiresAt, &l.CompletedOCI)
		if err != nil {
			return err
		}
		if rec.Push && l.CompletedOCI {
			if err := tx.QueryRow(ctx, "SELECT source,digest FROM execution_outputs WHERE build_id=$1 AND stage='oci'", buildID).Scan(&l.OCISource, &l.OCIDigest); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO execution_attempts(build_id,generation,owner,pool,node,worker,log_state) VALUES($1,$2,$3,$4,$5,$6,'open')`,
			buildID, l.Generation, owner, pool, w.Node, w.UID)
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoExecution
	}
	if err != nil {
		return nil, err
	}
	return l, nil
}
