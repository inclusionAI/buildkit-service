// Package durable stores build metadata in PostgreSQL and input objects on file shards.
package durable

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/jackc/pgx/v5"
)

//go:embed migrations/001_init.sql
var migration001 string

//go:embed migrations/002_reaper_lease.sql
var migration002 string

//go:embed migrations/003_http.sql
var migration003 string

//go:embed migrations/004_queue_gc.sql
var migration004 string

//go:embed migrations/005_sync_wait.sql
var migration005 string

//go:embed migrations/006_execution.sql
var migration006 string

//go:embed migrations/007_observed_worker.sql
var migration007 string

//go:embed migrations/008_publication.sql
var migration008 string

//go:embed migrations/009_async_logs.sql
var migration009 string

//go:embed migrations/010_export_failure.sql
var migration010 string

//go:embed migrations/011_publication_retries.sql
var migration011 string

//go:embed migrations/012_success_input_gc.sql
var migration012 string

//go:embed migrations/013_reaper_indexes.sql
var migration013 string

//go:embed migrations/014_gc_scope.sql
var migration014 string

//go:embed migrations/015_attempt_address.sql
var migration015 string

//go:embed migrations/016_runnable_any.sql
var migration016 string

//go:embed migrations/017_terminal_wait.sql
var migration017 string

//go:embed migrations/018_worker_address_revision.sql
var migration018 string

//go:embed migrations/019_direct_flights.sql
var migration019 string

//go:embed migrations/020_conversions.sql
var migration020 string

//go:embed migrations/021_build_failure_info.sql
var migration021 string

//go:embed migrations/022_export_failure_info.sql
var migration022 string

//go:embed migrations/024_gc_claim_order.sql
var migration024 string

// Keep migrations in ascending version order.
var migrationFiles = []struct {
	version int
	sql     string
}{
	{1, migration001},
	{2, migration002},
	{3, migration003},
	{4, migration004},
	{5, migration005},
	{6, migration006},
	{7, migration007},
	{8, migration008},
	{9, migration009},
	{10, migration010},
	{11, migration011},
	{12, migration012},
	{13, migration013},
	{14, migration014},
	{15, migration015},
	{16, migration016},
	{17, migration017},
	{18, migration018},
	{19, migration019},
	{20, migration020},
	{21, migration021},
	{22, migration022},
	{24, migration024},
}

// Migrate applies missing schema versions in order and serializes concurrent startup.
func Migrate(ctx context.Context, conn *pgx.Conn) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		// Serialize first startup of independent replicas, including the first DDL.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1204437221, 1)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version int PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
			return err
		}
		for _, m := range migrationFiles {
			var applied bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version=$1)`, m.version).Scan(&applied); err != nil {
				return err
			}
			if applied {
				continue
			}
			if _, err := tx.Exec(ctx, m.sql); err != nil {
				return fmt.Errorf("apply migration %d: %w", m.version, err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, m.version); err != nil {
				return err
			}
		}
		return nil
	})
}
