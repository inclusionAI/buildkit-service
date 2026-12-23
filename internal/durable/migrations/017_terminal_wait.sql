-- The lease protects the terminal row until the synchronous response reads it.
DROP TRIGGER build_release_terminal_wait ON builds;
DROP FUNCTION durable_release_terminal_wait();
