CREATE TABLE executor_node_pressure (
 node text PRIMARY KEY REFERENCES executor_nodes(name) ON DELETE CASCADE,
 node_ip text NOT NULL,
 cap integer NOT NULL CHECK (cap >= -1),
 expires_at timestamptz NOT NULL
);
