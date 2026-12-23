package durable

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// A receipt is usable only for an overlapping, successful direct export.
// This table is advisory. Never take a global lock or depend on its availability.
type DirectReceipt struct {
	Key, ID, Digest string
	Generation      int64
}

func (s *Store) JoinDirect(ctx context.Context, l *ExecutionLease, key string) (r DirectReceipt, err error) {
	if !s.directPush || !l.Build.Push || l.Build.ImageType == "both" || key == "" {
		return r, nil
	}
	err = s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 99531))", key); err != nil {
			return err
		}
		r.Key = key
		err := tx.QueryRow(ctx, `SELECT f.build_id,f.generation,CASE WHEN b.state='succeeded' THEN f.digest ELSE '' END
   FROM direct_flights f JOIN builds b ON b.id=f.build_id AND b.execution_generation=f.generation
   WHERE f.key=$1 AND b.cancel_requested_at IS NULL AND
    ((b.state='succeeded' AND b.finished_at >= $2 AND f.digest<>'') OR
     (b.state IN ('queued','running') AND b.lease_until>clock_timestamp() AND b.deadline_at>clock_timestamp()))`, key, l.Build.CreatedAt).Scan(&r.ID, &r.Generation, &r.Digest)
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		r.ID, r.Generation = l.Build.ID, l.Generation
		_, err = tx.Exec(ctx, `INSERT INTO direct_flights(key,build_id,generation) VALUES($1,$2,$3)
    ON CONFLICT(key) DO UPDATE SET build_id=excluded.build_id,generation=excluded.generation,digest=''`, key, r.ID, r.Generation)
		return err
	})
	return
}

// Writing a receipt alone never constitutes success. A canceled, failed or
// superseded generation cannot be followed even if its exporter replied.
func (s *Store) RecordDirect(ctx context.Context, r DirectReceipt, digest string) error {
	_, err := s.pool.Exec(ctx, "UPDATE direct_flights SET digest=$4 WHERE key=$1 AND build_id=$2 AND generation=$3", r.Key, r.ID, r.Generation, digest)
	return err
}

func (s *Store) DirectStatus(ctx context.Context, r DirectReceipt) (string, error) {
	var d string
	err := s.pool.QueryRow(ctx, `SELECT CASE WHEN b.state='succeeded' THEN f.digest ELSE '' END
 FROM direct_flights f JOIN builds b ON b.id=f.build_id AND b.execution_generation=f.generation
 WHERE f.key=$1 AND f.build_id=$2 AND f.generation=$3 AND b.cancel_requested_at IS NULL AND
 ((b.state='succeeded' AND f.digest<>'') OR (b.state IN ('queued','running') AND b.lease_until>clock_timestamp() AND b.deadline_at>clock_timestamp()))`, r.Key, r.ID, r.Generation).Scan(&d)
	return d, err
}

// Called only after verifying the routed manifest and its dependencies.
// No network operation runs while holding the follower's row lock.
func (s *Store) FinishDirectReuse(ctx context.Context, l *ExecutionLease, r DirectReceipt) (bool, error) {
	var done bool
	if !s.directPush || !l.Build.Push || l.Build.ImageType == "both" || r.Digest == "" || r.ID == l.Build.ID {
		return false, nil
	}
	err := s.executionTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b, err := withCurrent(ctx, tx, l, false)
		if err != nil {
			return err
		}
		if b.stage != "" || !b.push || b.imageType == "both" {
			return nil
		}
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM direct_flights f
    JOIN builds a ON a.id=f.build_id AND a.execution_generation=f.generation
    JOIN builds b ON b.id=$5 WHERE f.key=$1 AND f.build_id=$2 AND f.generation=$3 AND f.digest=$4
    AND b.lease_until>clock_timestamp() AND b.deadline_at>clock_timestamp() AND a.state='succeeded' AND a.finished_at>=b.created_at AND a.push AND a.sha256<>''
    AND (a.entry_scope,a.mode,a.image,a.routed_target,a.image_type,a.sha256,a.file_bytes,a.options::jsonb)
      =(b.entry_scope,b.mode,b.image,b.routed_target,b.image_type,b.sha256,b.file_bytes,b.options::jsonb)
    AND NOT COALESCE((b.options->>'no_cache')::boolean,false))`, r.Key, r.ID, r.Generation, r.Digest, b.id).Scan(&done); err != nil || !done {
			return err
		}
		b.verifiedReuse = true
		return b.finish(ctx, tx, executionReused, "reused direct export "+r.ID+" "+r.Digest, 0)
	})
	return done, err
}
