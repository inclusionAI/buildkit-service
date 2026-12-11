package durable

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// Log writes target one immutable attempt. KEY SHARE serializes them with retirement/GC.
// A normal owner finish lets that attempt drain after handing the worker to another build.
// Expiry/recovery does not authorize the old writer to append or mark logs complete.
func authorizeLogWrite(ctx context.Context, tx pgx.Tx, l *ExecutionLease) error {
	if l == nil || l.Build == nil {
		return ErrLeaseLost
	}
	var ok bool
	err := tx.QueryRow(ctx, `SELECT true FROM builds b JOIN execution_attempts a ON a.build_id=b.id
		WHERE b.id=$1 AND a.generation=$2 AND a.owner=$3 AND
		(a.log_state='draining' OR (a.log_state='open' AND b.execution_generation=a.generation
		 AND b.execution_owner=a.owner AND b.lease_until>clock_timestamp() AND b.cancel_requested_at IS NULL))
		FOR KEY SHARE OF b`, l.Build.ID, l.Generation, l.Owner).Scan(&ok)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLeaseLost
	}
	return err
}

// FinishExecutionLog seals the attempt log. It can arrive before FinishExecution
// (the log pipeline flushes asynchronously), so besides 'draining' it also
// accepts an 'open' attempt whose lease is still valid; a lease-expired or
// recovery-taken-over previous writer still cannot seal and readers keep a
// partial log to tell the difference.
func (s *Store) FinishExecutionLog(ctx context.Context, l *ExecutionLease, complete bool) error {
	state := "partial"
	if complete {
		state = "complete"
	}
	tag, err := s.pool.Exec(ctx, `UPDATE execution_attempts a SET log_state=$4
		WHERE a.build_id=$1 AND a.generation=$2 AND a.owner=$3
		AND (a.log_state='draining' OR a.log_state=$4 OR (a.log_state='open' AND EXISTS (
			SELECT 1 FROM builds b WHERE b.id=a.build_id AND b.execution_generation=a.generation
			AND b.execution_owner=a.owner AND b.lease_until>clock_timestamp() AND b.cancel_requested_at IS NULL)))`,
		l.Build.ID, l.Generation, l.Owner, state)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return err
}

// The object reservation remains independently reapable if the executor dies
// after uploading but before committing the index. Reserve only once per seq.
func (s *Store) ReserveExecutionLog(ctx context.Context, l *ExecutionLease, seq int64) (string, error) {
	if seq < 0 {
		return "", errors.New("negative log sequence")
	}
	var key string
	err := s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := authorizeLogWrite(ctx, tx, l); err != nil {
			return err
		}
		var random [16]byte
		if _, err := rand.Read(random[:]); err != nil {
			return err
		}
		id := hex.EncodeToString(random[:])
		var expiry time.Time
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()+interval '15 minutes'").Scan(&expiry); err != nil {
			return err
		}
		key = uploadObjectKey(id, expiry)
		_, err := tx.Exec(ctx, `INSERT INTO uploads(build_id,state,file_store_id,object_key,reserved_bytes,reserved_at,expires_at,log_build_id,log_generation,log_seq,file_scope)
			VALUES($1,'staging','',$2,0,clock_timestamp(),$3,$4,$5,$6,$7)
			ON CONFLICT(log_build_id,log_generation,log_seq) WHERE log_build_id IS NOT NULL DO NOTHING`,
			"log-"+id, key, expiry, l.Build.ID, l.Generation, seq, l.Build.EntryScope)
		if err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT object_key FROM uploads WHERE log_build_id=$1 AND log_generation=$2 AND log_seq=$3
			AND state='staging' AND expires_at>clock_timestamp()`, l.Build.ID, l.Generation, seq).Scan(&key)
	})
	if err != nil {
		return "", err
	}
	return key, nil
}

func (s *Store) AppendExecutionLog(ctx context.Context, l *ExecutionLease, seq int64, ref FileRef) error {
	if seq < 0 || ref.Bytes < 1 || ref.StoreID == "" || !validKey(ref.Key) || !validRemoteRef(ref) {
		return errors.New("invalid execution log reference")
	}
	return s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if err := authorizeLogWrite(ctx, tx, l); err != nil {
			return err
		}
		var indexed FileRef
		err := tx.QueryRow(ctx, `SELECT file_store_id,object_key,file_bytes,sha256 FROM build_log_chunks WHERE build_id=$1 AND attempt_no=$2 AND seq=$3`, l.Build.ID, l.Generation, seq).
			Scan(&indexed.StoreID, &indexed.Key, &indexed.Bytes, &indexed.SHA256)
		if err == nil {
			if ref == indexed {
				return nil
			}
			return ErrKeyConflict
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM uploads WHERE log_build_id=$1 AND log_generation=$2 AND log_seq=$3
			AND object_key=$4 AND state='staging' AND expires_at>clock_timestamp()`, l.Build.ID, l.Generation, seq, ref.Key)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrUploadGone
		}
		_, err = tx.Exec(ctx, `INSERT INTO build_log_chunks(build_id,attempt_no,seq,file_store_id,object_key,file_bytes,sha256)
			VALUES($1,$2,$3,$4,$5,$6,$7)`, l.Build.ID, l.Generation, seq, ref.StoreID, ref.Key, ref.Bytes, ref.SHA256)
		return err
	})
}
