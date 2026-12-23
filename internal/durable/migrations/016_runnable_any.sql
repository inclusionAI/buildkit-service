-- A publishing executor considers both push modes in FIFO order.
CREATE INDEX builds_runnable_any ON builds (entry_scope, created_at, id)
    WHERE state='queued' AND execution_owner IS NULL AND cancel_requested_at IS NULL;
