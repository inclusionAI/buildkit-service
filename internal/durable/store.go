package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrUploadGone 表示提交时预留已被回收或已过期：文件即使写成也必须按孤儿处理。
var ErrUploadGone = errors.New("upload reservation expired or reaped")

// ErrNotFound 表示任务 ID 不存在或已超出保留期。
var ErrNotFound = errors.New("build not found")

// UploadReservation 是接单预留：202 前的窗口元数据。
type UploadReservation struct {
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

// UploadCommit 是上传完成后的落库内容；BuildID 与预留一致，实际字节数与摘要
// 来自文件服务的确认。参数在接单时冻结，此后不随配置变化改写。
type UploadCommit struct {
	SyncWaitToken   string
	SyncWaitTTL     time.Duration
	KeepTTL         *time.Duration
	MinSyncReplicas int
	StoreID         string
	Options         json.RawMessage
	BuildID         string
	ActualBytes     int64
	SHA256          string
	Image           string
	RoutedTarget    string
	Mode            string
	ImageType       string
	Push            bool
	EntryScope      string
	Deadline        time.Duration
}

// BuildRecord 是 builds 表的一行。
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

// ReapedUpload 是回收器取得清理权后的待清理项：先删文件，再 AckReapedUploads。
type ReapedUpload struct {
	BuildID     string
	FileStoreID string
	ObjectKey   string
}

// Store 封装 PostgreSQL 连接池与迁移。全部状态变更使用短事务。
type Store struct {
	publish bool
	pool    *pgxpool.Pool
}

// Open 建立 PostgreSQL 连接池并前向迁移到最新 schema。maxConns>0 时显式限制
// 单进程连接数；0 表示沿用 pgxpool 默认（按宿主机核数增长，容易压垮共享实例）。
func Open(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse pool config: %w", err)
	}
	if maxConns > 0 {
		poolCfg.MaxConns = maxConns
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

// Close 关闭连接池。
func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// ReserveUpload 登记一个 staging 预留；重试写同键只允许同内容，
// 同一 build ID 不可能重复登记（随机 ID 冲突返回错误）。
func (s *Store) ReserveUpload(ctx context.Context, r UploadReservation) error {
	if r.ExpiresIn <= 0 {
		return errors.New("upload reservation requires a positive expiry")
	}
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if err := reserveQueueCapacity(ctx, tx, r); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO uploads (
			build_id, state, file_store_id, object_key, reserved_bytes, image, mode, image_type, push, reserved_at, expires_at
		) VALUES ($1, 'staging', $2, $3, $4, $5, $6, $7, $8, now(), now()+$9::interval)`,
			r.BuildID, r.StoreID, r.ObjectKey, r.ReservedBytes, r.Image, r.Mode, r.ImageType, r.Push, r.ExpiresIn.String())
		return err
	})
}

// AbandonUpload makes an uncommitted failed request eligible for cleanup now.
func (s *Store) AbandonUpload(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE uploads SET state='reaping', expires_at=now(), reap_after=now() WHERE build_id=$1 AND state='staging'`, id)
	return err
}

func (s *Store) deferReap(ctx context.Context, id string, until time.Time) error {
	_, err := s.pool.Exec(ctx, `UPDATE uploads SET reap_after=GREATEST(now()+interval '15 seconds',$2) WHERE build_id=$1 AND state='reaping'`, id, until)
	return err
}

// CommitUpload 把 staging 预留固化为 committed 并插入 queued 任务，
// 是接单事务的确认点。预留已过期或被巡检置为 reaping 时返回 ErrUploadGone，
// 已写成的对象由回收器按孤儿清理。
func (s *Store) CommitUpload(ctx context.Context, c UploadCommit) (*BuildRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, admissionDBTimeout)
	defer cancel()

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if c.MinSyncReplicas > 0 {
		if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
			return nil, err
		}
		if err := checkHTTPSyncReplicas(ctx, tx, c.MinSyncReplicas); err != nil {
			return nil, err
		}
	}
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

// GetBuild 按 ID 读任务；未知或已清理的 ID 返回 ErrNotFound。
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

// GetBuild 读取本接入范围内的单个任务；跨 scope 的 ID 一律视为未知，
// 防止灰度/多租户共库时串环境读写。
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

// VisitBuilds streams a single ordered snapshot without retaining the result set.
func (s *Store) VisitBuilds(ctx context.Context, scope string, visit func(*BuildRecord) error) error {
	rows, err := s.pool.Query(ctx, selectBuild+" AND entry_scope=$1 ORDER BY created_at,id", scope)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		rec, err := scanBuild(rows)
		if err != nil {
			return err
		}
		if err := visit(rec); err != nil {
			return err
		}
	}
	return rows.Err()
}

// RequestCancel 排队任务立即置取消终态；运行中任务登记取消意图（T04 由
// 租约持有者消费）。重复取消读取当前视图；未知 ID 返回 ErrNotFound。
func (s *Store) RequestCancel(ctx context.Context, entryScope, id string) (*BuildRecord, error) {
	rec, err := scanBuild(s.pool.QueryRow(ctx, `UPDATE builds SET `+cancelActiveSet+
		` WHERE entry_scope=$1 AND id=$2 AND state IN ('queued','running') RETURNING `+buildColumns, entryScope, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return s.GetBuild(ctx, entryScope, id)
	}
	if err != nil {
		return nil, err
	}
	return rec, nil
}

// ReapExpiredUploads 竞争性地取得过期 staging 预留的清理权：
// 先在同一事务内置为 reaping 阻断迟到的 CommitUpload，随后由调用方删除对象文件，
// 最后 AckReapedUploads 清散行。文件已缺失不阻塞清行（上传中断即可出现）。
func (s *Store) ReapExpiredUploads(ctx context.Context, limit int) ([]ReapedUpload, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `UPDATE uploads SET state = 'reaping', reap_after = now() + interval '15 seconds'
		WHERE build_id IN (
			SELECT build_id FROM uploads WHERE (state = 'staging' AND expires_at <= now()) OR (state = 'reaping' AND reap_after <= now())
			ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED
		) RETURNING build_id, file_store_id, object_key`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (ReapedUpload, error) {
		var item ReapedUpload
		err := row.Scan(&item.BuildID, &item.FileStoreID, &item.ObjectKey)
		return item, err
	})
}

// AckReapedUploads 在对象文件删除后清除 reaping 行；文件状态由调用方负责。
func (s *Store) AckReapedUploads(ctx context.Context, buildIDs []string) error {
	if len(buildIDs) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM uploads
		WHERE state = 'reaping' AND build_id = ANY($1)`, buildIDs)
	return err
}
