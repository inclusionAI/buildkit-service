package durable

import (
	"context"
	"errors"
	"time"
)

// Update expressions shared by v1 cancellation and expired synchronous waits.
// A running build remains owned by its executor until that executor finishes.
const cancelActiveSet = `cancel_requested_at=CASE WHEN publishing THEN cancel_requested_at ELSE COALESCE(cancel_requested_at,now()) END,
	finished_at=CASE WHEN state='queued' THEN now() ELSE finished_at END,
	state=CASE WHEN state='queued' THEN 'canceled' ELSE state END`

// RenewHTTPWait is fenced by the original secret and the database clock.
// Once a lease expires, even its former owner cannot extend it.
func (s *Store) RenewHTTPWait(ctx context.Context, id, token string, ttl time.Duration) (bool, error) {
	if token == "" || ttl.Microseconds() <= 0 {
		return false, errors.New("invalid synchronous wait lease")
	}
	tag, err := s.pool.Exec(ctx, `UPDATE builds SET sync_wait_expires_at=clock_timestamp()+$3::bigint*interval '1 microsecond'
		WHERE id=$1 AND sync_wait_token=$2 AND sync_wait_expires_at>clock_timestamp()
		AND state IN ('queued','running')`, id, token, ttl.Microseconds())
	return tag.RowsAffected() == 1, err
}

// CloseHTTPWait releases only this connection's still-active build on disconnect.
func (s *Store) CloseHTTPWait(ctx context.Context, id, token string) error {
	_, err := s.pool.Exec(ctx, `UPDATE builds SET `+cancelActiveSet+`,sync_wait_token=NULL,sync_wait_expires_at=NULL
		WHERE id=$1 AND sync_wait_token=$2 AND state IN ('queued','running')`, id, token)
	return err
}

// Any intake replica can compensate for the death of a synchronous HTTP owner.
// Concurrent workers skip locked rows. Renewal, cancellation and terminal updates
// all lock the same build row, so an already-finished outcome cannot be replaced.
func (s *Store) ExpireHTTPWaits(ctx context.Context, limit int) (int64, error) {
	if limit < 1 {
		return 0, errors.New("invalid synchronous wait scan size")
	}
	tag, err := s.pool.Exec(ctx, `WITH expired AS (
		SELECT id FROM builds WHERE sync_wait_expires_at<=clock_timestamp()
			AND state IN ('queued','running') ORDER BY sync_wait_expires_at,id
			LIMIT $1 FOR UPDATE SKIP LOCKED)
		UPDATE builds SET `+cancelActiveSet+`,sync_wait_token=NULL,sync_wait_expires_at=NULL
		WHERE id IN (SELECT id FROM expired) AND sync_wait_expires_at<=clock_timestamp()
			AND state IN ('queued','running')`, limit)
	return tag.RowsAffected(), err
}
