package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrUploadGone reports the reservation was reclaimed or expired by commit time: even a fully written file must be treated as an orphan.
var ErrUploadGone = errors.New("upload reservation expired or reaped")

// ErrNotFound reports an unknown build ID or one already past the retention window.
var ErrNotFound = errors.New("build not found")

// UploadReservation is an intake reservation: the window metadata ahead of the 202 response.
type UploadReservation struct {
	EntryScope      string
	MaxQueuedBuilds int64
	MaxQueuedBytes  int64
	BuildID         string
	StoreID         string
	ObjectKey       string
	ReservedBytes   int64
	Image           string
	Mode            string
	ImageType       string
	Push            bool
	ExpiresIn       time.Duration
}

// UploadCommit is what a finished upload commits to the database; BuildID matches the reservation and the
// actual byte count and digest come from the file service's confirmation. Parameters freeze at intake time
// and are not rewritten by later configuration changes.
type UploadCommit struct {
	SyncWaitToken string
	SyncWaitTTL   time.Duration
	KeepTTL       *time.Duration
	StoreID       string
	Options       json.RawMessage
	BuildID       string
	ActualBytes   int64
	SHA256        string
	Image         string
	RoutedTarget  string
	Mode          string
	ImageType     string
	Push          bool
	EntryScope    string
	Deadline      time.Duration
}

// BuildRecord is one row of the builds table.
type BuildRecord struct {
	WorkerAddr      string
	NodeIP          string
	Options         json.RawMessage
	ID              string
	State           string
	EntryScope      string
	FileStoreID     string
	ObjectKey       string
	FileBytes       int64
	SHA256          string
	Image           string
	RoutedTarget    string
	Mode            string
	ImageType       string
	Push            bool
	DeadlineAt      time.Time
	CreatedAt       time.Time
	StartedAt       *time.Time
	FinishedAt      *time.Time
	CancelRequested *time.Time
	Error           string
}

// ReapedUpload is the pending work after the reaper wins the cleanup claim: delete the file first, then AckReapedUploads.
type ReapedUpload struct {
	BuildID     string
	FileStoreID string
	ObjectKey   string
}

// Store wraps the PostgreSQL connection pool and migrations. All state changes use short transactions.
type Store struct {
	publish bool
	pool    *pgxpool.Pool
}

// Open establishes the PostgreSQL connection pool and migrates forward to the latest schema. maxConns>0
// caps per-process connections explicitly; 0 keeps the pgxpool default, which scales with the host core
// count and can swamp a shared instance.
func Open(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	if !strings.Contains(dsn, "target_session_attrs=") {
		sep := " "
		if strings.Contains(dsn, "://") {
			sep = "?"
			if strings.Contains(dsn, "?") {
				sep = "&"
			}
		}
		dsn += sep + "target_session_attrs=read-write"
	}
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse pool config: %w", err)
	}
	if maxConns > 0 {
		poolCfg.MaxConns = maxConns
	}
	// Old connections to a demoted primary are bounded by MaxConnLifetime and
	// replaced by the health check; new connections verify target_session_attrs
	// from the DSN above.
	if poolCfg.MaxConnLifetime == 0 || poolCfg.MaxConnLifetime > 30*time.Minute {
		poolCfg.MaxConnLifetime = 30 * time.Minute
	}
	if poolCfg.HealthCheckPeriod == 0 || poolCfg.HealthCheckPeriod > 30*time.Second {
		poolCfg.HealthCheckPeriod = 30 * time.Second
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("open pool: %w", err)
	}
	if err := pool.AcquireFunc(ctx, func(conn *pgxpool.Conn) error {
		return Migrate(ctx, conn.Conn())
	}); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// OpenLogStore reuses the DB settings but isolates asynchronous log connections
// from claims, lease renewals and output checkpoints. It does not run migrations.
func (s *Store) OpenLogStore(ctx context.Context, maxConns int32) (*Store, error) {
	cfg := s.pool.Config()
	cfg.MaxConns = min(cfg.MaxConns, maxConns)
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// Close closes the connection pool.
func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// retryReadOnly retries a write once after a failover left a pooled connection
// attached to the demoted primary. A 25006 aborts the transaction before any
// commit, so replaying the write is safe; errCommitUncertain is excluded because
// the commit may have succeeded.
func (s *Store) retryReadOnly(ctx context.Context, fn func(context.Context) error) error {
	err := fn(ctx)
	if err == nil || errors.Is(err, errCommitUncertain) || !isReadOnlyTransaction(err) {
		return err
	}
	s.pool.Reset()
	return fn(ctx)
}

// ReserveUpload records a staging reservation; retrying a write under the same key admits identical content only,
// and one build ID never registers twice (random-ID collisions surface as errors).
func (s *Store) ReserveUpload(ctx context.Context, r UploadReservation) error {
	if r.ExpiresIn <= 0 {
		return errors.New("upload reservation requires a positive expiry")
	}
	return s.retryReadOnly(ctx, func(ctx context.Context) error {
		return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			if err := reserveQueueCapacity(ctx, tx, r); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO uploads (
				build_id, state, file_store_id, object_key, reserved_bytes, image, mode, image_type, push, reserved_at, expires_at, file_scope
			) VALUES ($1, 'staging', $2, $3, $4, $5, $6, $7, $8, now(), now()+$9::interval,$10)`,
				r.BuildID, r.StoreID, r.ObjectKey, r.ReservedBytes, r.Image, r.Mode, r.ImageType, r.Push, r.ExpiresIn.String(), r.EntryScope)
			return err
		})
	})
}

// AbandonUpload makes an uncommitted failed request eligible for cleanup now.
func (s *Store) AbandonUpload(ctx context.Context, id string) error {
	return s.retryReadOnly(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `UPDATE uploads SET state='reaping', expires_at=now(), reap_after=now() WHERE build_id=$1 AND state='staging'`, id)
		return err
	})
}

func (s *Store) deferReap(ctx context.Context, id string, until time.Time) error {
	_, err := s.pool.Exec(ctx, `UPDATE uploads SET reap_after=GREATEST(now()+interval '15 seconds',$2) WHERE build_id=$1 AND state='reaping'`, id, until)
	return err
}

// CommitUpload seals a staging reservation as committed and inserts the queued build — the
// confirmation point of the intake transaction. An expired reservation, or one the reaper already
// marked as reaping, returns ErrUploadGone; its written object is cleaned up as an orphan.
func (s *Store) CommitUpload(ctx context.Context, c UploadCommit) (*BuildRecord, error) {
	var rec *BuildRecord
	err := s.retryReadOnly(ctx, func(ctx context.Context) error {
		var err error
		rec, err = s.commitUploadOnce(ctx, c)
		return err
	})
	return rec, err
}

func (s *Store) commitUploadOnce(ctx context.Context, c UploadCommit) (*BuildRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, admissionDBTimeout)
	defer cancel()

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var rec BuildRecord
	err = tx.QueryRow(ctx, `UPDATE uploads
		SET state = 'committed', committed_at = now(), actual_bytes = $2, sha256 = $3, file_store_id = $4
		WHERE build_id = $1 AND state = 'staging' AND expires_at > now() AND $2 >= 0 AND (reserved_bytes < 0 OR reserved_bytes >= $2)
		RETURNING file_store_id, object_key`,
		c.BuildID, c.ActualBytes, c.SHA256, c.StoreID).Scan(
		&rec.FileStoreID, &rec.ObjectKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrUploadGone
	}
	if err != nil {
		return nil, err
	}

	if c.StoreID == "" {
		return nil, errors.New("upload commit requires actual store ID")
	}
	keepTTL := 2 * time.Hour
	if c.KeepTTL != nil {
		keepTTL = *c.KeepTTL
	}
	if keepTTL < 0 {
		return nil, errors.New("negative task retention")
	}
	if len(c.Options) == 0 {
		c.Options = json.RawMessage("{}")
	}
	if c.Deadline <= 0 {
		return nil, errors.New("upload commit requires a positive deadline")
	}
	if (c.SyncWaitToken == "") != (c.SyncWaitTTL == 0) || c.SyncWaitTTL < 0 {
		return nil, errors.New("invalid synchronous wait registration")
	}
	err = tx.QueryRow(ctx, `INSERT INTO builds (
		id, upload_id, state, entry_scope, file_store_id, object_key, file_bytes, sha256,
		image, routed_target, mode, image_type, push, deadline_at, created_at, options,keep_for,sync_wait_token,sync_wait_expires_at
	) VALUES ($1, $1, 'queued', $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now() + $12::interval, now(), $13, $14::bigint * interval '1 microsecond',NULLIF($15::text,''),CASE WHEN $15::text<>'' THEN clock_timestamp()+$16::bigint * interval '1 microsecond' END)
	RETURNING id, state, entry_scope, file_store_id, object_key, file_bytes, sha256,
		image, routed_target, mode, image_type, push, deadline_at, created_at`,
		c.BuildID, c.EntryScope, rec.FileStoreID, rec.ObjectKey, c.ActualBytes, c.SHA256,
		c.Image, c.RoutedTarget, c.Mode, c.ImageType, c.Push, c.Deadline.String(), c.Options, keepTTL.Microseconds(), c.SyncWaitToken, c.SyncWaitTTL.Microseconds()).Scan(
		&rec.ID, &rec.State, &rec.EntryScope, &rec.FileStoreID, &rec.ObjectKey, &rec.FileBytes, &rec.SHA256,
		&rec.Image, &rec.RoutedTarget, &rec.Mode, &rec.ImageType, &rec.Push, &rec.DeadlineAt, &rec.CreatedAt)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, errors.Join(errCommitUncertain, err)
	}
	// A positive COMMIT reply confirms the build even if the deadline just elapsed.
	rec.Options = c.Options
	return &rec, nil
}

func isReadOnlyTransaction(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "25006"
}

const buildColumns = `id, state, entry_scope, file_store_id, object_key,
	file_bytes, sha256, image, routed_target, mode, image_type, push, deadline_at,
	created_at, started_at, finished_at, cancel_requested_at, COALESCE(error, ''), options, worker_addr, node_ip`
const selectBuild = "SELECT " + buildColumns + " FROM builds WHERE (expires_at IS NULL OR expires_at>now())"

func scanBuild(row pgx.Row) (*BuildRecord, error) {
	var rec BuildRecord
	err := row.Scan(&rec.ID, &rec.State, &rec.EntryScope, &rec.FileStoreID, &rec.ObjectKey,
		&rec.FileBytes, &rec.SHA256, &rec.Image, &rec.RoutedTarget, &rec.Mode, &rec.ImageType, &rec.Push,
		&rec.DeadlineAt, &rec.CreatedAt, &rec.StartedAt, &rec.FinishedAt, &rec.CancelRequested, &rec.Error, &rec.Options, &rec.WorkerAddr, &rec.NodeIP)
	return &rec, err
}

// GetBuild reads one build inside a single intake scope; IDs from other scopes are unknown here,
// so grey releases sharing one database cannot cross-read, cancel or rewrite each other's builds.
func (s *Store) GetBuild(ctx context.Context, entryScope, id string) (*BuildRecord, error) {
	rec, err := scanBuild(s.pool.QueryRow(ctx, selectBuild+" AND entry_scope=$1 AND id = $2", entryScope, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return rec, nil
}

func (s *Store) ListBuilds(ctx context.Context, entryScope string, limit int) ([]*BuildRecord, error) {
	if limit <= 0 || limit > 500 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, selectBuild+" AND entry_scope=$1 ORDER BY created_at,id LIMIT $2", entryScope, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*BuildRecord, error) { return scanBuild(row) })
}

// ListBuildPage releases the database connection between pages. Concurrent inserts may appear in subsequent pages.
func (s *Store) ListBuildPage(ctx context.Context, entryScope string, afterCreated time.Time, afterID string, limit int) ([]*BuildRecord, error) {
	if limit <= 0 || limit > 2000 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, selectBuild+" AND entry_scope=$1 AND (created_at,id) > ($2,$3) ORDER BY created_at,id LIMIT $4",
		entryScope, afterCreated, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*BuildRecord, error) { return scanBuild(row) })
}

// RequestCancel cancels a queued build straight to its terminal state and registers the cancel intent on
// a running build (T04 is consumed by the lease holder). Repeated cancels read the current view; unknown
// IDs return ErrNotFound.
func (s *Store) RequestCancel(ctx context.Context, entryScope, id string) (*BuildRecord, error) {
	var rec *BuildRecord
	err := s.retryReadOnly(ctx, func(ctx context.Context) error {
		var err error
		rec, err = scanBuild(s.pool.QueryRow(ctx, `UPDATE builds SET `+cancelActiveSet+
			` WHERE entry_scope=$1 AND id=$2 AND state IN ('queued','running') RETURNING `+buildColumns, entryScope, id))
		if errors.Is(err, pgx.ErrNoRows) {
			rec, err = s.GetBuild(ctx, entryScope, id)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return rec, nil
}

// ReapExpiredUploads competes for the cleanup claim of expired staging reservations:
// it first marks them as reaping inside one transaction to fence late CommitUpload calls; the caller then
// deletes the object files; finally AckReapedUploads clears the rows. A missing file never blocks row
// clearing (interrupted uploads produce exactly that).
func (s *Store) ReapExpiredUploads(ctx context.Context, scope string, limit int) ([]ReapedUpload, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `UPDATE uploads SET state = 'reaping', reap_after = now() + interval '15 seconds'
		WHERE build_id IN (
			SELECT build_id FROM uploads WHERE file_scope=$2 AND ((state = 'staging' AND expires_at <= now()) OR (state = 'reaping' AND reap_after <= now()))
			ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED
		) RETURNING build_id, file_store_id, object_key`, limit, scope)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (ReapedUpload, error) {
		var item ReapedUpload
		err := row.Scan(&item.BuildID, &item.FileStoreID, &item.ObjectKey)
		return item, err
	})
}

// AckReapedUploads clears reaping rows once the object files are deleted; the caller owns file state.
func (s *Store) AckReapedUploads(ctx context.Context, buildIDs []string) error {
	if len(buildIDs) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM uploads
		WHERE state = 'reaping' AND build_id = ANY($1)`, buildIDs)
	return err
}
