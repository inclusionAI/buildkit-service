package durable

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

// HTTPLogStatus reads the log sealing status for builds admitted under this
// entry scope; IDs from other scopes are unknown here.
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

// HTTPIntakeReady checks that this PostgreSQL endpoint can serve writes.
func (s *Store) HTTPIntakeReady(ctx context.Context, minSync int) error {
	var writable bool
	if err := s.pool.QueryRow(ctx, `SELECT NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'`).Scan(&writable); err != nil {
		return err
	}
	if !writable {
		return errors.New("build database is read-only")
	}
	return checkHTTPSyncReplicas(ctx, s.pool, minSync)
}

type syncQuery interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

var pgStandbyCount = regexp.MustCompile(`(?i)^\s*(?:(?:ANY|FIRST)\s+)?([0-9]+)\s*\(`)

// PostgreSQL accepts standbys by priority (FIRST) or by quorum (ANY).
// The historical list syntax ("s1,s2" or "*") requires one acknowledgement.
// Count both the configured acknowledgement requirement and the eligible
// streaming standbys: a quorum ANY 1 (a,b) reports both rows as quorum.
func configuredSyncCount(setting string) int {
	if strings.TrimSpace(setting) == "" {
		return 0
	}
	matches := pgStandbyCount.FindStringSubmatch(setting)
	if matches == nil {
		return 1
	}
	count, err := strconv.Atoi(matches[1])
	if err != nil {
		return 0
	}
	return count
}
func checkHTTPSyncReplicas(ctx context.Context, q syncQuery, minimum int) error {
	if minimum == 0 {
		return nil
	}
	var setting string
	var streaming int
	if err := q.QueryRow(ctx, `SELECT current_setting('synchronous_standby_names'),
		count(*) FILTER (WHERE state='streaming' AND sync_state IN ('sync','quorum') AND flush_lsn IS NOT NULL)
		FROM pg_stat_replication`).Scan(&setting, &streaming); err != nil {
		return err
	}
	if configuredSyncCount(setting) < minimum || streaming < minimum {
		return errors.New("insufficient synchronous PostgreSQL standbys")
	}
	return nil
}
