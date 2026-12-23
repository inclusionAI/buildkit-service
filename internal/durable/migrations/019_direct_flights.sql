CREATE TABLE direct_flights (
    key text PRIMARY KEY,
    build_id text NOT NULL REFERENCES builds(id) ON DELETE CASCADE,
    generation bigint NOT NULL,
    digest text NOT NULL DEFAULT ''
);
CREATE INDEX direct_flights_owner ON direct_flights(build_id);
