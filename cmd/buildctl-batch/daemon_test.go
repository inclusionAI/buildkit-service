package main

import (
	"net/url"
	"testing"
)

func TestBuildOptionsFromQueryAcceptsOneshot(t *testing.T) {
	q := url.Values{}
	q.Set("oneshot", "true")

	if _, err := buildOptionsFromQuery(q, "tcp://127.0.0.1:9094", "/tmp/result.lmdb", "/tmp/logs.jsonl"); err != nil {
		t.Fatalf("expected oneshot to be an accepted query key, got %v", err)
	}
}

func TestBuildOptionsFromQueryRejectsUnknownKey(t *testing.T) {
	q := url.Values{}
	q.Set("bogus", "1")

	if _, err := buildOptionsFromQuery(q, "tcp://127.0.0.1:9094", "/tmp/result.lmdb", "/tmp/logs.jsonl"); err == nil {
		t.Fatal("expected unknown query key to be rejected")
	}
}

func TestTriggerShutdownIsIdempotent(t *testing.T) {
	srv := &daemonServer{shutdownCh: make(chan struct{})}

	srv.triggerShutdown()
	srv.triggerShutdown() // must not panic on a second close

	select {
	case <-srv.shutdownCh:
	default:
		t.Fatal("expected shutdown channel to be closed after triggerShutdown")
	}
}
