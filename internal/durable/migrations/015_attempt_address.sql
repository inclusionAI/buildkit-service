ALTER TABLE execution_attempts ADD COLUMN worker_addr text, ADD COLUMN worker_node_ip text;
UPDATE execution_attempts a SET worker_addr=COALESCE(NULLIF(b.worker_addr,''),w.addr),
    worker_node_ip=COALESCE(NULLIF(b.node_ip,''),w.node_ip)
FROM builds b,executor_workers w WHERE a.build_id=b.id AND a.worker=w.uid AND a.finished_at IS NULL;
CREATE TABLE executor_retired_workers (
    uid text PRIMARY KEY REFERENCES executor_workers(uid),
    retired_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
