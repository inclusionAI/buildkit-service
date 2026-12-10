package durable

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

var ErrQueueFull = errors.New("build queue capacity exhausted")
var ErrQueueInputTooLarge = errors.New("input exceeds the available per-request or queue maximum")
var errCommitUncertain = errors.New("task commit outcome uncertain")

type syncQuery interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Admission reservations count before bytes arrive. One SQL snapshot observes
// each conversion of a staging reservation into a live job. Its slot and
// actual ZIP bytes stay charged across execution and requeue until terminal.
func reserveQueueCapacity(ctx context.Context, tx pgx.Tx, r UploadReservation) error {
	if r.MaxQueuedBuilds == 0 && r.MaxQueuedBytes == 0 {
		return nil
	}
	if r.ReservedBytes < 0 || r.MaxQueuedBuilds < 0 || r.MaxQueuedBytes < 0 {
		return errors.New("negative queue limits or reservation")
	}
	if r.MaxQueuedBytes > 0 && r.ReservedBytes > r.MaxQueuedBytes {
		return ErrQueueInputTooLarge
	}
	// All intake replicas with enabled limits use this database-local lock.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1204437221,2)`); err != nil {
		return err
	}
	return queueFits(ctx, tx, r.MaxQueuedBuilds, r.MaxQueuedBytes, r.ReservedBytes)
}

// QueueReady is an advisory read. Only ReserveUpload decides admission under lock.
func (s *Store) QueueReady(ctx context.Context, maxBuilds, maxBytes int64) error {
	if maxBuilds == 0 && maxBytes == 0 {
		return nil
	}
	return queueFits(ctx, s.pool, maxBuilds, maxBytes, 1)
}

func queueFits(ctx context.Context, q syncQuery, maxBuilds, maxBytes, charge int64) error {
	var fits bool
	err := q.QueryRow(ctx, `SELECT ($1::bigint=0 OR count(*)<$1) AND
		($2::bigint=0 OR COALESCE(sum(bytes),0)+$3::bigint<=$2) FROM
		(SELECT GREATEST(reserved_bytes,0) AS bytes FROM uploads WHERE state='staging' AND log_build_id IS NULL
		 UNION ALL SELECT file_bytes FROM builds WHERE state='queued'
		 UNION ALL SELECT file_bytes FROM builds WHERE state='running') AS queue`,
		maxBuilds, maxBytes, charge).Scan(&fits)
	if err != nil {
		return err
	}
	if !fits {
		return ErrQueueFull
	}
	return nil
}
