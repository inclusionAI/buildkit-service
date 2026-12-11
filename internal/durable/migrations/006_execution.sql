CREATE TABLE executor_pools (
    name text PRIMARY KEY,
    capacity integer NOT NULL CHECK (capacity > 0)
);
CREATE TABLE executor_nodes (
    name text PRIMARY KEY,
    capacity integer NOT NULL CHECK (capacity > 0)
);
CREATE TABLE executor_workers (
    uid text PRIMARY KEY,
    node text NOT NULL REFERENCES executor_nodes(name),
    addr text NOT NULL UNIQUE,
    node_ip text NOT NULL,
    capacity integer NOT NULL CHECK (capacity > 0)
);
CREATE TABLE executor_pool_workers (
    pool text NOT NULL REFERENCES executor_pools(name),
    worker text NOT NULL REFERENCES executor_workers(uid),
    PRIMARY KEY (pool,worker)
);
CREATE TABLE executor_scope_pools (
    scope text PRIMARY KEY,
    pool text NOT NULL REFERENCES executor_pools(name)
);

ALTER TABLE builds
    ADD COLUMN execution_generation bigint NOT NULL DEFAULT 0,
    ADD COLUMN execution_owner text,
    ADD COLUMN lease_until timestamptz,
    ADD COLUMN next_run_at timestamptz NOT NULL DEFAULT '-infinity',
    ADD COLUMN solve_count bigint NOT NULL DEFAULT 0,
    ADD COLUMN completed_oci boolean NOT NULL DEFAULT false,
    ADD COLUMN worker_addr text NOT NULL DEFAULT '',
    ADD COLUMN node_ip text NOT NULL DEFAULT '',
    ADD CONSTRAINT builds_execution_owner CHECK ((execution_owner IS NULL) = (lease_until IS NULL));
CREATE INDEX builds_ready_execution ON builds (entry_scope,next_run_at,created_at,id)
    WHERE state='queued' AND NOT push AND execution_owner IS NULL;
CREATE INDEX builds_execution_recovery ON builds (entry_scope,lease_until)
    WHERE execution_owner IS NOT NULL AND NOT push;

-- An open attempt is the shared reservation for all three resources. Keep
-- expired reservations charged until their fenced recovery transaction closes them.
CREATE TABLE execution_attempts (
    build_id text NOT NULL REFERENCES builds(id) ON DELETE CASCADE,
    generation bigint NOT NULL,
    owner text NOT NULL,
    pool text NOT NULL REFERENCES executor_pools(name),
    node text NOT NULL REFERENCES executor_nodes(name),
    worker text NOT NULL REFERENCES executor_workers(uid),
    claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    solve_at timestamptz,
    finished_at timestamptz,
    outcome text,
    detail text,
    PRIMARY KEY(build_id,generation)
);
CREATE UNIQUE INDEX execution_one_open_attempt ON execution_attempts(build_id) WHERE finished_at IS NULL;
CREATE INDEX execution_pool_usage ON execution_attempts(pool) WHERE finished_at IS NULL;
CREATE INDEX execution_node_usage ON execution_attempts(node) WHERE finished_at IS NULL;
CREATE INDEX execution_worker_usage ON execution_attempts(worker) WHERE finished_at IS NULL;
ALTER TABLE build_log_chunks ALTER COLUMN attempt_no TYPE bigint;
CREATE TABLE execution_solves (
    build_id text NOT NULL,
    generation bigint NOT NULL,
    stage text NOT NULL CHECK (stage IN ('oci','nydus')),
    solve_ref text NOT NULL UNIQUE,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    outcome text,
    PRIMARY KEY (build_id,generation,stage),
    FOREIGN KEY (build_id,generation) REFERENCES execution_attempts(build_id,generation) ON DELETE CASCADE
);
-- Kept independently of terminal retention. Only a positive worker-side proof
-- may release the resource debt of a Solve whose outcome is unknown.
CREATE TABLE execution_suspects (
    build_id text NOT NULL, generation bigint NOT NULL, stage text NOT NULL,
    pool text NOT NULL, node text NOT NULL, worker text NOT NULL, addr text NOT NULL, solve_ref text NOT NULL UNIQUE,
    suspect_since timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_probe_at timestamptz NOT NULL DEFAULT '-infinity',
    PRIMARY KEY (build_id,generation,stage)
);
CREATE INDEX execution_suspect_probe ON execution_suspects (pool,next_probe_at);
CREATE INDEX execution_suspect_node ON execution_suspects (node);
CREATE INDEX execution_suspect_worker ON execution_suspects (worker);
ALTER TABLE uploads ADD COLUMN log_build_id text, ADD COLUMN log_generation bigint, ADD COLUMN log_seq bigint;
CREATE UNIQUE INDEX uploads_pending_log_seq ON uploads(log_build_id,log_generation,log_seq) WHERE log_build_id IS NOT NULL;

-- Intake cancellation, synchronous waiter expiry and the existing queue deadline
-- sweeper can all terminate preparation without calling the executor.
CREATE FUNCTION durable_close_terminal_execution() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE execution_attempts SET finished_at=clock_timestamp(), outcome=NEW.state, detail=NEW.error
        WHERE build_id=NEW.id AND generation=OLD.execution_generation AND finished_at IS NULL;
    UPDATE execution_solves SET finished_at=clock_timestamp(), outcome=NEW.state
        WHERE build_id=NEW.id AND generation=OLD.execution_generation AND finished_at IS NULL;
    NEW.execution_owner := NULL;
    NEW.lease_until := NULL;
    RETURN NEW;
END;
$$;
CREATE TRIGGER build_close_terminal_execution BEFORE UPDATE OF state ON builds
    FOR EACH ROW WHEN (NEW.state IN ('canceled','failed','succeeded') AND OLD.execution_owner IS NOT NULL)
    EXECUTE FUNCTION durable_close_terminal_execution();
