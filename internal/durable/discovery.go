package durable

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// One statement gives followers a consistent view even during address reuse.
func (s *Store) CurrentExecutorPool(ctx context.Context, name string) (ExecutorPool, error) {
	rows, err := s.pool.Query(ctx, `SELECT p.capacity,coalesce(w.uid,''),coalesce(w.node,''),coalesce(w.node_ip,''),coalesce(w.addr,''),coalesce(n.capacity,0),coalesce(w.capacity,0),coalesce(w.address_revision,0)
 FROM executor_pools p LEFT JOIN executor_pool_workers m ON m.pool=p.name
 LEFT JOIN executor_workers w ON w.uid=m.worker LEFT JOIN executor_nodes n ON n.name=w.node
 WHERE p.name=$1 ORDER BY w.uid`, name)
	if err != nil {
		return ExecutorPool{}, err
	}
	defer rows.Close()
	p := ExecutorPool{Name: name}
	for rows.Next() {
		var w ExecutorWorker
		if err := rows.Scan(&p.Limit, &w.UID, &w.Node, &w.NodeIP, &w.Addr, &w.NodeLimit, &w.WorkerLimit, &w.AddressRevision); err != nil {
			return p, err
		}
		if w.UID != "" {
			p.Workers = append(p.Workers, w)
		}
	}
	return p, rows.Err()
}

// WorkerSnapshot carries both sides of a single complete discovery pass.
// Absence from Ready never implies permanent retirement.
type WorkerSnapshot struct {
	Ready       []ExecutorWorker
	EvictedUIDs []string
}

// Serialize LIST + reconciliation per pool. Never hold the Claim lock across
// Kubernetes I/O. Failed and partial lists cannot remove any membership.
func (s *Store) DiscoverWorkers(ctx context.Context, name string, limit int, list func(context.Context) ([]ExecutorWorker, error)) error {
	return s.DiscoverPool(ctx, name, func(ctx context.Context) (int, WorkerSnapshot, error) {
		ws, err := list(ctx)
		return limit, WorkerSnapshot{Ready: ws}, err
	})
}

// DiscoverPool reads authoritative capacities inside the discovery writer lock.
// A delayed executor must never overwrite a newer pool using its projected file.
func (s *Store) DiscoverPool(ctx context.Context, name string, snapshot func(context.Context) (int, WorkerSnapshot, error)) error {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var writer, registered bool
		const exists = "SELECT EXISTS (SELECT FROM executor_pools WHERE name=$1)"
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(1204437222,hashtext($1)), ("+exists+")", name).Scan(&writer, &registered); err != nil {
			return err
		}
		if !writer {
			// Refresh followers can use the last committed snapshot, even if
			// it has no Ready members. Only a missing pool needs a barrier.
			if registered {
				return nil
			}
			if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(1204437222,hashtext($1))", name); err != nil {
				return fmt.Errorf("wait for initial worker pool %q: %w", name, err)
			}
			// A separate READ COMMITTED statement sees the writer's commit.
			// If it rolled back, this follower owns discovery and can take over.
			if err := tx.QueryRow(ctx, exists, name).Scan(&registered); err != nil || registered {
				return err
			}
		}
		limit, workers, err := snapshot(ctx)
		if err != nil {
			return fmt.Errorf("list workers: %w", err)
		}
		if len(workers.EvictedUIDs) > 0 {
			if err := retireEvictedWorkers(ctx, tx, workers); err != nil {
				return err
			}
		}
		return reconcileWorkers(ctx, tx, name, limit, workers.Ready)
	})
}

// Fence registered UIDs even when an earlier NotReady snapshot already
// removed membership. ReapExecutions releases suspects in their own scope.
func retireEvictedWorkers(ctx context.Context, tx pgx.Tx, snapshot WorkerSnapshot) error {
	ready := make(map[string]bool, len(snapshot.Ready))
	for _, w := range snapshot.Ready {
		ready[w.UID] = true
	}
	for _, uid := range snapshot.EvictedUIDs {
		if uid == "" || ready[uid] {
			return errors.New("invalid evicted worker snapshot")
		}
	}
	var pending []string
	if err := tx.QueryRow(ctx, `SELECT ARRAY(SELECT w.uid FROM executor_workers w
 LEFT JOIN executor_retired_workers r ON r.uid=w.uid WHERE w.uid=ANY($1) AND r.uid IS NULL)`, snapshot.EvictedUIDs).Scan(&pending); err != nil || len(pending) == 0 {
		return err
	}
	if err := lockExecutionCapacity(ctx, tx); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO executor_retired_workers(uid)
 SELECT unnest($1::text[]) ON CONFLICT DO NOTHING`, pending)
	return err
}

func reconcileWorkers(ctx context.Context, tx pgx.Tx, name string, limit int, workers []ExecutorWorker) error {
	if name == "" || limit <= 0 {
		return errors.New("invalid pool")
	}
	// Retirement is a permanent fence. A stale Ready observation must not
	// restore a retired UID or reclaim its replacement's address.
	wanted := make([]string, len(workers))
	for i := range workers {
		wanted[i] = workers[i].UID
	}
	var retired []string
	if err := tx.QueryRow(ctx, `SELECT ARRAY(SELECT uid FROM executor_retired_workers WHERE uid=ANY($1))`, wanted).Scan(&retired); err != nil {
		return err
	}
	exclude := make(map[string]bool, len(retired))
	for _, id := range retired {
		exclude[id] = true
	}
	uids, addrs, nodes, ips := []string{}, []string{}, []string{}, []string{}
	capacities, nodeCaps := []int32{}, []int32{}
	seen, addresses := map[string]bool{}, map[string]bool{}
	limits := map[string]int{}
	for _, w := range workers {
		if exclude[w.UID] {
			continue
		}
		if w.UID == "" || w.Node == "" || w.Addr == "" || w.NodeLimit <= 0 || w.WorkerLimit <= 0 || seen[w.UID] || addresses[w.Addr] || limits[w.Node] != 0 && limits[w.Node] != w.NodeLimit {
			return errors.New("invalid worker snapshot")
		}
		seen[w.UID], addresses[w.Addr], limits[w.Node] = true, true, w.NodeLimit
		uids = append(uids, w.UID)
		addrs = append(addrs, w.Addr)
		nodes = append(nodes, w.Node)
		ips = append(ips, w.NodeIP)
		capacities = append(capacities, int32(w.WorkerLimit))
		nodeCaps = append(nodeCaps, int32(w.NodeLimit))
	}
	args := []any{name, limit, uids, nodes, ips, addrs, capacities, nodeCaps}
	const desired = `WITH desired AS (SELECT * FROM unnest($3::text[],$4::text[],$5::text[],$6::text[],$7::int[],$8::int[]) d(uid,node,node_ip,addr,cap,nodecap)) `
	var changed bool
	err := tx.QueryRow(ctx, desired+`SELECT NOT EXISTS(SELECT FROM executor_pools WHERE name=$1 AND capacity=$2)
 OR EXISTS(SELECT FROM desired d FULL JOIN (
   SELECT w.uid,w.node,w.node_ip,w.addr,w.capacity AS cap,n.capacity AS nodecap
   FROM executor_pool_workers m JOIN executor_workers w ON w.uid=m.worker JOIN executor_nodes n ON w.node=n.name WHERE m.pool=$1
 ) a USING(uid,node,node_ip,addr,cap,nodecap) WHERE a.uid IS NULL OR d.uid IS NULL)`, args...).Scan(&changed)
	if err != nil || !changed {
		return err
	}
	// Batch by table, not per worker. Unchanged rows (including active leases)
	// are not rewritten. Holding the same short lock as Claim fences removals.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err = lockExecutionCapacity(ctx, tx); err != nil {
		return err
	}
	if err := checkNodeLimits(ctx, tx, name, limits); err != nil {
		return err
	}
	batch := &pgx.Batch{}
	batch.Queue(`INSERT INTO executor_pools(name,capacity) VALUES($1,$2) ON CONFLICT(name) DO UPDATE SET capacity=EXCLUDED.capacity WHERE executor_pools.capacity<>EXCLUDED.capacity`, name, limit)
	batch.Queue(`INSERT INTO executor_nodes(name,capacity) SELECT DISTINCT * FROM unnest($1::text[],$2::int[]) ON CONFLICT(name) DO UPDATE SET capacity=EXCLUDED.capacity WHERE executor_nodes.capacity<>EXCLUDED.capacity`, nodes, nodeCaps)
	batch.Queue(`UPDATE executor_workers w SET addr='reaped:'||w.uid FROM unnest($1::text[],$2::text[]) d(uid,addr)
 WHERE w.addr=d.addr AND w.uid<>d.uid AND NOT EXISTS (SELECT FROM executor_pool_workers WHERE worker=w.uid AND pool<>$3)`, uids, addrs, name)
	batch.Queue(`INSERT INTO executor_workers AS w(uid,node,node_ip,addr,capacity)
 SELECT * FROM unnest($1::text[],$2::text[],$3::text[],$4::text[],$5::int[])
 ON CONFLICT(uid) DO UPDATE SET node=excluded.node,node_ip=excluded.node_ip,addr=excluded.addr,capacity=excluded.capacity,
 address_revision=w.address_revision+(w.addr<>excluded.addr)::int
 WHERE (w.node,w.node_ip,w.addr,w.capacity) IS DISTINCT FROM (excluded.node,excluded.node_ip,excluded.addr,excluded.capacity)`, uids, nodes, ips, addrs, capacities)
	batch.Queue(`DELETE FROM executor_pool_workers WHERE pool=$1 AND NOT(worker=ANY($2::text[]))`, name, uids)
	batch.Queue(`INSERT INTO executor_pool_workers(pool,worker) SELECT $1,uid FROM unnest($2::text[]) uid ON CONFLICT DO NOTHING`, name, uids)
	return tx.SendBatch(ctx, batch).Close()
}
