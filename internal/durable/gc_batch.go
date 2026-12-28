package durable

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

const gcBatchSize = 128

type gcObject struct {
	FileRef
	buildID string
	lease   time.Time
}

// Release all row locks and the database connection before contacting any owner.
// The statement timestamp gives every row in this claim the same lease.
func (s *Store) claimGC(ctx context.Context, scope string, limit int) ([]gcObject, error) {
	rows, err := s.pool.Query(ctx, `WITH picked AS MATERIALIZED (
            SELECT build_id, file_store_id, object_key
            FROM durable_file_gc
            WHERE file_scope = $1 AND next_try_at <= now()
            ORDER BY next_try_at, build_id LIMIT $2 FOR UPDATE SKIP LOCKED
        )
        UPDATE durable_file_gc g SET next_try_at = statement_timestamp() + interval '15 seconds'
        FROM picked p
        WHERE (g.build_id, g.file_store_id, g.object_key) = (p.build_id, p.file_store_id, p.object_key)
        RETURNING g.build_id, g.file_store_id, g.object_key, g.file_bytes, g.sha256, g.next_try_at`, scope, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (gcObject, error) {
		var o gcObject
		err := row.Scan(&o.buildID, &o.StoreID, &o.Key, &o.Bytes, &o.SHA256, &o.lease)
		return o, err
	})
}

// A lost reply can lead to another claim. A late acknowledgement must only
// remove rows from the original lease, including when a key is queued again.
func (s *Store) ackGC(ctx context.Context, scope string, done []gcObject) error {
	if len(done) == 0 {
		return nil
	}
	builds, owners, keys := make([]string, len(done)), make([]string, len(done)), make([]string, len(done))
	for i, o := range done {
		builds[i], owners[i], keys[i] = o.buildID, o.StoreID, o.Key
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM durable_file_gc g
        USING unnest($1::text[], $2::text[], $3::text[]) AS d(build_id,file_store_id,object_key)
        WHERE (g.build_id,g.file_store_id,g.object_key)=(d.build_id,d.file_store_id,d.object_key)
          AND g.file_scope=$4 AND g.next_try_at=$5`, builds, owners, keys, scope, done[0].lease)
	return err
}

// GCBatch returns the number claimed, including deferred objects. It never
// waits for a full batch. Retirement and abandoned uploads run independently.
func (a *Admission) GCBatch(ctx context.Context) (int, error) {
	items, err := a.Store.claimGC(ctx, a.EntryScope, gcBatchSize)
	if err != nil || len(items) == 0 {
		return 0, err
	}
	return len(items), a.deleteGC(ctx, items)
}

// A receipt bit is true only after the owner's directory sync succeeds.
// A request failure without receipts leaves every object eligible for retry.
type batchDeleter interface {
	deleteCommittedBatch(context.Context, []FileRef) ([]bool, error)
}

func (a *Admission) deleteGC(ctx context.Context, items []gcObject) error {
	// Each index belongs to one owner. Workers can record successful keys
	// independently, even if another owner fails or times out.
	groups := make(map[string][]int)
	for i, o := range items {
		groups[o.StoreID] = append(groups[o.StoreID], i)
	}
	succeeded := make([]bool, len(items))
	// Leave two seconds of the entry's ten-second attempt for database work.
	ioCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var workers errgroup.Group
	workers.SetLimit(4)
	for owner, indices := range groups {
		workers.Go(func() error {
			refs := make([]FileRef, len(indices))
			for j, i := range indices {
				refs[j] = items[i].FileRef
			}
			var ok []bool
			var err error
			if fleet, supported := a.Fleet.(batchDeleter); supported && len(refs) > 1 {
				ok, err = fleet.deleteCommittedBatch(ioCtx, refs)
			} else {
				ok, err = deleteIndividually(ioCtx, a.Fleet, refs)
			}
			for j, deleted := range ok {
				succeeded[indices[j]] = deleted
			}
			if err != nil {
				return fmt.Errorf("shard %s: %w", owner, err)
			}
			return nil
		})
	}
	failed := workers.Wait()
	done := items[:0]
	for i, ok := range succeeded {
		if ok {
			done = append(done, items[i])
		}
	}
	if err := a.Store.ackGC(ctx, a.EntryScope, done); err != nil {
		return err
	}
	if len(done) != len(items) {
		return errors.Join(fmt.Errorf("%w (%d/%d)", ErrGCObjectDeferred, len(items)-len(done), len(items)), failed)
	}
	return nil
}

func deleteIndividually(ctx context.Context, store ObjectStore, refs []FileRef) ([]bool, error) {
	done := make([]bool, len(refs))
	var failure error
	for i, ref := range refs {
		if ctx.Err() != nil {
			return done, ctx.Err()
		}
		if err := store.DeleteCommitted(ctx, ref); err != nil {
			failure = err
			continue
		}
		done[i] = true
	}
	return done, failure
}
