-- Fresh objects share next_try_at = '-infinity'. Include GCOne's tie breaker
-- so a claimant can stop after the first unlocked row in its scope.
DO $$
DECLARE
    existing regclass := to_regclass('durable_file_gc_scope_ready_build_id');
BEGIN
    IF existing IS NULL THEN
        CREATE INDEX durable_file_gc_scope_ready_build_id
            ON durable_file_gc (file_scope, next_try_at, build_id);
    -- A busy database may have built the index concurrently before startup.
    -- Do not record success for an incomplete build or a conflicting index.
    ELSIF NOT EXISTS (
        SELECT FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_am am ON am.oid = c.relam
        WHERE i.indexrelid = existing AND i.indrelid = 'durable_file_gc'::regclass
          AND i.indisvalid AND i.indisready AND i.indpred IS NULL AND am.amname = 'btree'
          AND i.indnkeyatts = 3 AND i.indoption = '0 0 0'::int2vector
          AND pg_get_indexdef(existing, 1, false) = 'file_scope'
          AND pg_get_indexdef(existing, 2, false) = 'next_try_at'
          AND pg_get_indexdef(existing, 3, false) = 'build_id'
    ) THEN
        RAISE EXCEPTION 'durable_file_gc_scope_ready_build_id is invalid or does not match the GC claim order';
    END IF;
END $$;
