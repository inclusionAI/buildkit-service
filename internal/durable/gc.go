package durable

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// retireOne persists the input and log deletion work in the same transaction
// that removes the task. A later cleanup process can always finish it.
func (s *Store) retireOne(ctx context.Context, scope string) (string, error) {
	var id string
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// The intake can expire an unclaimed job even before an executor is
		// available. Claim and expiry both predicate on the original queue state.
		if err := tx.QueryRow(ctx, `UPDATE builds SET state='canceled', finished_at=now(), error='context deadline exceeded'
			WHERE id IN (SELECT id FROM builds WHERE entry_scope=$1 AND state='queued' AND started_at IS NULL AND deadline_at<=now()
				ORDER BY deadline_at,id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id`, scope).Scan(&id); err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		err := tx.QueryRow(ctx, `SELECT id FROM builds b WHERE entry_scope=$1 AND expires_at<=now() AND (sync_wait_expires_at IS NULL OR sync_wait_expires_at<=now()) AND NOT publishing AND NOT EXISTS (SELECT 1 FROM publication_targets t WHERE t.build_id=b.id)
			AND NOT EXISTS (SELECT 1 FROM execution_suspects q WHERE q.build_id=b.id)
			ORDER BY expires_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`, scope).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO durable_file_gc (build_id,file_store_id,object_key,file_bytes,sha256,file_scope)
			SELECT id,file_store_id,object_key,file_bytes,sha256,entry_scope FROM builds WHERE id=$1
			UNION ALL
			SELECT build_id,file_store_id,object_key,file_bytes,sha256,(SELECT entry_scope FROM builds WHERE id=$1) FROM build_log_chunks WHERE build_id=$1
			ON CONFLICT DO NOTHING`, id); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM uploads WHERE build_id=$1 AND state='committed'`, id)
		return err
	})
	return id, err
}

var ErrGCObjectDeferred = errors.New("object deletion deferred")

// GCOne retires at most one expired build and deletes at most one committed
// object on its recorded owner. Failed/abandoned deletions become eligible again.
func (a *Admission) GCOne(ctx context.Context) (string, error) {
	id, err := a.Store.retireOne(ctx, a.EntryScope)
	if err != nil {
		return "", err
	}
	var ownerID string
	var ref FileRef
	err = a.Store.pool.QueryRow(ctx, `UPDATE durable_file_gc SET next_try_at=now()+interval '15 seconds'
		WHERE (build_id,file_store_id,object_key) IN (
			SELECT build_id,file_store_id,object_key FROM durable_file_gc WHERE file_scope=$1 AND next_try_at<=now()
			ORDER BY next_try_at,build_id LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING build_id,file_store_id,object_key,file_bytes,sha256`, a.EntryScope).Scan(&ownerID, &ref.StoreID, &ref.Key, &ref.Bytes, &ref.SHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return id, nil
	}
	if err != nil {
		return id, err
	}
	if err = a.Fleet.DeleteCommitted(ctx, ref); err != nil {
		return ownerID, errors.Join(ErrGCObjectDeferred, err)
	}
	_, err = a.Store.pool.Exec(ctx, `DELETE FROM durable_file_gc WHERE build_id=$1 AND file_store_id=$2 AND object_key=$3`, ownerID, ref.StoreID, ref.Key)
	return ownerID, err
}
