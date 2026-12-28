package durable

import (
	"strings"
	"testing"
)

func TestGCClaimIndexMigration(t *testing.T) {
	ctx := t.Context()
	dsn := testDSN(t)
	store := openTestStore(t, dsn)
	check := func(s *Store) uint32 {
		t.Helper()
		var oid uint32
		err := s.pool.QueryRow(ctx, `SELECT i.indexrelid FROM pg_index i
            WHERE i.indrelid='durable_file_gc'::regclass AND i.indisvalid
            AND i.indexrelid='durable_file_gc_scope_ready_build_id'::regclass
            AND pg_get_indexdef(i.indexrelid) LIKE '% USING btree (file_scope, next_try_at, build_id)'
            AND EXISTS (SELECT FROM schema_migrations WHERE version=24)`).Scan(&oid)
		if err != nil {
			t.Fatal(err)
		}
		return oid
	}
	check(store)
	execSQL(t, store, `DROP INDEX durable_file_gc_scope_ready_build_id;
        DELETE FROM schema_migrations WHERE version=24;
        INSERT INTO durable_file_gc(build_id, file_store_id, object_key, file_bytes, sha256, file_scope)
        VALUES ('b', 's', 'key', 10, 'sum', 'scope')`)
	store.Close()

	upgraded := openTestStore(t, dsn)
	oid := check(upgraded)
	// Simulate a prebuilt index whose version has not been registered yet.
	execSQL(t, upgraded, "DELETE FROM schema_migrations WHERE version=24")
	upgraded.Close()
	for range 2 {
		s := openTestStore(t, dsn)
		if check(s) != oid {
			t.Fatal("rebuilt an existing claim index")
		}
		var key string
		if err := s.pool.QueryRow(ctx, "SELECT object_key FROM durable_file_gc WHERE build_id='b'").Scan(&key); err != nil || key != "key" {
			t.Fatalf("pending GC object: key=%q err=%v", key, err)
		}
		s.Close()
	}
}

func TestGCClaimIndexRejectsConflictingDefinition(t *testing.T) {
	dsn := testDSN(t)
	s := openTestStore(t, dsn)
	execSQL(t, s, `DELETE FROM schema_migrations WHERE version=24;
        DROP INDEX durable_file_gc_scope_ready_build_id;
        CREATE INDEX durable_file_gc_scope_ready_build_id ON durable_file_gc(file_scope, build_id, next_try_at)`)
	other, err := Open(t.Context(), dsn, 0)
	if err == nil {
		other.Close()
		t.Fatal("accepted the wrong GC index order")
	}
	if !strings.Contains(err.Error(), "durable_file_gc_scope_ready_build_id") {
		t.Fatal(err)
	}
	var applied bool
	if err := s.pool.QueryRow(t.Context(), "SELECT EXISTS (SELECT FROM schema_migrations WHERE version=24)").Scan(&applied); err != nil || applied {
		t.Fatalf("conflicting migration: applied=%v err=%v", applied, err)
	}
}
