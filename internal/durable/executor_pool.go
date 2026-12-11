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
		return run(ctx, tx)
	})
}

// Both registration and admission serialize the short quota decision. Reads
// after the lock see the preceding transaction's reservations at READ COMMITTED.
func lockExecutionCapacity(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(1204437221,3)")
	return err
}

// Pool capacity and membership follow the latest registration instead of being
// frozen by the first one: a recreated buildkitd pod changes UID/IP, a scaled
// pool changes members, and a 792-worker inventory cannot round-trip through
// env limits anyway. Restarting an executor with a changed
// workers.json must not crashloop; removed members lose their quota, and the
// executor_workers rows stay for the FK history of finished attempts/suspects.
// Rolling updates converge: each executor registers its startup view once, the
// latest registration wins, and claims naming a removed member simply find no
// worker until the rollout settles.
func (s *Store) RegisterExecutorPool(ctx context.Context, p ExecutorPool) error {
	if p.Name == "" || p.Limit <= 0 || len(p.Workers) == 0 {
		return errors.New("invalid executor pool")
	}
	seen := make(map[string]bool)
	addrs := make(map[string]bool)
	for _, w := range p.Workers {
		if w.UID == "" || w.Node == "" || w.Addr == "" || w.WorkerLimit <= 0 || w.NodeLimit <= 0 || seen[w.UID] || addrs[w.Addr] {
			return errors.New("invalid or duplicate executor worker")
		}
		seen[w.UID] = true
		addrs[w.Addr] = true
	}
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := lockExecutionCapacity(ctx, tx); err != nil {
			return err
		}
		uids := make([]string, 0, len(p.Workers))
		for _, w := range p.Workers {
			uids = append(uids, w.UID)
		}
		var retired bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM executor_retired_workers WHERE uid=ANY($1))`, uids).Scan(&retired); err != nil {
			return err
		}
		if retired {
			return errors.New("executor inventory contains a retired worker")
		}
		if _, err := tx.Exec(ctx, `INSERT INTO executor_pools(name,capacity) VALUES($1,$2)
			ON CONFLICT (name) DO UPDATE SET capacity=EXCLUDED.capacity`, p.Name, p.Limit); err != nil {
			return err
		}

		for _, w := range p.Workers {
			if _, err := tx.Exec(ctx, `INSERT INTO executor_nodes(name,capacity) VALUES($1,$2)
				ON CONFLICT (name) DO UPDATE SET capacity=EXCLUDED.capacity`, w.Node, w.NodeLimit); err != nil {
				return err
			}
			// A recreated pod can come back with a new UID on the same address.
			// Confirmed retirement releases the address across all pools. Otherwise
			// a worker still shared by another pool keeps its address.
			if _, err := tx.Exec(ctx, `UPDATE executor_workers SET addr='reaped:'||uid
				WHERE addr=$1 AND uid<>$2 AND (EXISTS (SELECT 1 FROM executor_retired_workers r WHERE r.uid=executor_workers.uid) OR NOT EXISTS (
					SELECT 1 FROM executor_pool_workers m WHERE m.worker=executor_workers.uid AND m.pool<>$3))`,
				w.Addr, w.UID, p.Name); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO executor_workers(uid,node,addr,node_ip,capacity) VALUES($1,$2,$3,$4,$5)
				ON CONFLICT (uid) DO UPDATE SET node=EXCLUDED.node,addr=EXCLUDED.addr,node_ip=EXCLUDED.node_ip,capacity=EXCLUDED.capacity`,
				w.UID, w.Node, w.Addr, w.NodeIP, w.WorkerLimit); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO executor_pool_workers(pool,worker) VALUES($1,$2)
				ON CONFLICT (pool,worker) DO NOTHING`, p.Name, w.UID); err != nil {
				return err
			}

		}
		if _, err := tx.Exec(ctx, `DELETE FROM executor_pool_workers WHERE pool=$1 AND NOT (worker = ANY($2))`,
			p.Name, uids); err != nil {
			return err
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
		if err := s.selectExecution(ctx, tx, scope, buildID, orderedWorkerUIDs, l); err != nil {
			return err
		}
		w := &l.Worker
		err := tx.QueryRow(ctx, `WITH claimed AS (
			UPDATE builds SET execution_generation=execution_generation+1,execution_owner=$2,
				lease_until=least(deadline_at,clock_timestamp()+$3::bigint*interval '1 microsecond')
			WHERE id=$1 AND deadline_at>clock_timestamp()
			RETURNING id,execution_generation,lease_until,completed_oci
		), attempt AS (
			INSERT INTO execution_attempts(build_id,generation,owner,pool,node,worker,log_state,worker_addr,worker_node_ip)
			SELECT id,execution_generation,$2,$4,$5,$6,'open',$7,$8 FROM claimed RETURNING build_id
		)
		SELECT execution_generation,lease_until,completed_oci FROM claimed JOIN attempt ON attempt.build_id=claimed.id`,
			buildID, owner, ttl.Microseconds(), pool, w.Node, w.UID, w.Addr, w.NodeIP).Scan(&l.Generation, &l.ExpiresAt, &l.CompletedOCI)
		if err != nil {
			return err
		}
		if l.Build.Push && l.CompletedOCI {
			if err := tx.QueryRow(ctx, "SELECT source,digest FROM execution_outputs WHERE build_id=$1 AND stage='oci'", buildID).Scan(&l.OCISource, &l.OCIDigest); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoExecution
	}
	if err != nil {
		return nil, err
	}
	return l, nil
}

// Keep the advisory lock in a prior statement. At READ COMMITTED, the batch
// must see reservations committed by the previous lock holder.
func (s *Store) selectExecution(ctx context.Context, tx pgx.Tx, scope, buildID string, order []string, l *ExecutionLease) error {
	var batch pgx.Batch
	batch.Queue(selectBuild+" AND "+s.runnable()+" AND id=$2 FOR NO KEY UPDATE SKIP LOCKED", scope, buildID)
	batch.Queue("INSERT INTO executor_scope_pools VALUES($1,$2) ON CONFLICT DO NOTHING", scope, l.Pool)
	batch.Queue("SELECT pool FROM executor_scope_pools WHERE scope=$1", scope)
	batch.Queue(selectExecutionWorker, l.Pool, order, buildID)
	rows := tx.SendBatch(ctx, &batch)
	defer rows.Close()
	rec, err := scanBuild(rows.QueryRow())
	if err != nil {
		return err
	}
	l.Build = rec
	if _, err := rows.Exec(); err != nil {
		return err
	}
	var bound string
	if err := rows.QueryRow().Scan(&bound); err != nil {
		return err
	}
	if bound != l.Pool {
		return fmt.Errorf("scope %s is bound to a different executor pool", scope)
	}
	w := &l.Worker
	if err := rows.QueryRow().Scan(&w.UID, &w.Node, &w.NodeIP, &w.Addr, &w.NodeLimit, &w.WorkerLimit); err != nil {
		return err
	}
	return rows.Close()
}

// Include live reservations across overlapping pools. Prefer spare node
// capacity, then worker capacity, using affinity order as the final tie-break.
const selectExecutionWorker = `WITH live AS MATERIALIZED (
				SELECT a.pool,a.node,a.worker,COALESCE(a.worker_addr,w.addr) AS addr,false AS suspect FROM execution_attempts a JOIN executor_workers w ON w.uid=a.worker WHERE a.finished_at IS NULL
				UNION ALL SELECT pool,node,worker,addr,true FROM execution_suspects
			), node_load AS (
				SELECT node,count(*) AS used FROM live GROUP BY node
			), worker_load AS (
				SELECT worker,count(*) AS used,bool_or(suspect) AS suspect FROM live GROUP BY worker
			)
			SELECT w.uid,w.node,w.node_ip,w.addr,n.capacity,w.capacity
			FROM unnest($2::text[]) WITH ORDINALITY AS candidate(uid, rank)
				JOIN executor_pool_workers m ON m.worker=candidate.uid JOIN executor_pools p ON p.name=m.pool
			JOIN executor_workers w ON w.uid=m.worker JOIN executor_nodes n ON n.name=w.node
			LEFT JOIN node_load nl ON nl.node=n.name LEFT JOIN worker_load wl ON wl.worker=w.uid
			WHERE m.pool=$1
			AND NOT EXISTS (SELECT 1 FROM executor_retired_workers r WHERE r.uid=w.uid)
			AND NOT EXISTS (SELECT 1 FROM live l WHERE l.worker=w.uid AND (l.addr<>w.addr OR l.node<>w.node))
			AND (SELECT count(*) FROM live l WHERE l.addr=w.addr)<w.capacity
			AND (SELECT count(*) FROM live WHERE pool=$1)<p.capacity
			AND coalesce(nl.used,0)<n.capacity AND coalesce(wl.used,0)<w.capacity
			ORDER BY coalesce(wl.suspect,false),
				w.uid IS NOT DISTINCT FROM (SELECT a.worker FROM execution_attempts a WHERE a.build_id=$3
					AND a.outcome IN ('retry','uncertain','input_wait') ORDER BY a.generation DESC LIMIT 1),
				coalesce(nl.used,0)::double precision/n.capacity,
				coalesce(wl.used,0)::double precision/w.capacity,
				candidate.rank LIMIT 1`
