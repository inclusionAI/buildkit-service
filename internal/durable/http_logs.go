package durable

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// Only terminal builds with an acknowledged final flush on every attempt have complete logs.
// HTTPLogStatus reports log completion only for jobs in the requested scope.
func (s *Store) HTTPLogStatus(ctx context.Context, entryScope, id string) (string, error) {
	var status string
	err := s.pool.QueryRow(ctx, `SELECT CASE
		WHEN count(a.log_state)=0 THEN 'unknown'
		WHEN b.state IN ('succeeded','failed','canceled') AND count(a.log_state)=count(a.generation)
		 AND bool_and(a.log_state='complete') THEN 'complete' ELSE 'partial' END
		FROM builds b LEFT JOIN execution_attempts a ON a.build_id=b.id
		WHERE b.id=$1 AND b.entry_scope=$2 AND (b.expires_at IS NULL OR b.expires_at>now()) GROUP BY b.state`, id, entryScope).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	return status, err
}

// HTTPLogTail pins the newest committed objects that comprise this response.
// The HTTP reader reverses this slice and skips the unused prefix of the oldest object.
func (s *Store) HTTPLogTail(ctx context.Context, entryScope, id string, limit int64) ([]FileRef, int64, error) {
	rows, err := s.pool.Query(ctx, `SELECT c.file_store_id, c.object_key, c.file_bytes, c.sha256
		FROM build_log_chunks c JOIN builds b ON b.id=c.build_id
		WHERE c.build_id=$1 AND b.entry_scope=$2 AND (b.expires_at IS NULL OR b.expires_at>now())
		ORDER BY c.attempt_no DESC, c.seq DESC LIMIT $3`, id, entryScope, limit)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var chunks []FileRef
	var total int64
	for total < limit && rows.Next() {
		if len(chunks) >= 16384 {
			return nil, 0, errors.New("log tail exceeds segment count limit")
		}
		var ref FileRef
		if err := rows.Scan(&ref.StoreID, &ref.Key, &ref.Bytes, &ref.SHA256); err != nil {
			return nil, 0, err
		}
		chunks = append(chunks, ref)
		if ref.Bytes >= limit-total {
			total = limit
			break
		}
		total += ref.Bytes
	}
	return chunks, total, rows.Err()
}
