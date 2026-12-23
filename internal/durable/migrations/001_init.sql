-- T02 初始 schema：接单窗口需要的 uploads 与 builds。
-- uploads 只在 staging/committed/reaping 之间流转，committed 行由 builds 的
-- 保留期清理负责，reaper 只处理未提交的预留（含文件已写成但事务未提交的孤儿）。

CREATE TABLE IF NOT EXISTS uploads (
    build_id       text PRIMARY KEY,
    state          text NOT NULL,
    file_store_id  text NOT NULL,
    object_key     text NOT NULL,
    reserved_bytes bigint NOT NULL,
    actual_bytes   bigint NOT NULL DEFAULT 0,
    sha256         text NOT NULL DEFAULT '',
    image          text NOT NULL DEFAULT '',
    mode           text NOT NULL DEFAULT '',
    image_type     text NOT NULL DEFAULT '',
    push           boolean NOT NULL DEFAULT true,
    reserved_at    timestamptz NOT NULL,
    expires_at     timestamptz NOT NULL,
    committed_at   timestamptz,
    CONSTRAINT uploads_state_check CHECK (state IN ('staging', 'committed', 'reaping'))
);

-- 分片文件服务实例内的对象键唯一；同键只允许同内容。
CREATE UNIQUE INDEX IF NOT EXISTS uploads_store_key_uq ON uploads (file_store_id, object_key);
CREATE INDEX IF NOT EXISTS uploads_reap_scan ON uploads (state, expires_at);

CREATE TABLE IF NOT EXISTS builds (
    id                 text PRIMARY KEY,
    upload_id          text NOT NULL UNIQUE REFERENCES uploads (build_id) ON DELETE CASCADE,
    state              text NOT NULL,
    entry_scope        text NOT NULL,
    file_store_id      text NOT NULL,
    object_key         text NOT NULL,
    file_bytes         bigint NOT NULL,
    sha256             text NOT NULL,
    image              text NOT NULL,
    routed_target      text NOT NULL,
    mode               text NOT NULL,
    image_type         text NOT NULL,
    push               boolean NOT NULL,
    deadline_at        timestamptz NOT NULL,
    created_at         timestamptz NOT NULL,
    started_at         timestamptz,
    finished_at        timestamptz,
    cancel_requested_at timestamptz,
    error              text,
    CONSTRAINT builds_state_check CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'canceled'))
);

CREATE INDEX IF NOT EXISTS builds_entry_list ON builds (entry_scope, created_at, id);
CREATE INDEX IF NOT EXISTS builds_state ON builds (state);
