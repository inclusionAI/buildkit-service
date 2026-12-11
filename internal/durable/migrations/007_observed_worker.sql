-- NULL means no progress for this exact Solve was positively observed.
-- Existing attempts retain that meaning when upgrading from migration 006.
ALTER TABLE execution_solves ADD COLUMN observed_worker text
    CHECK (octet_length(observed_worker) BETWEEN 1 AND 4096);
