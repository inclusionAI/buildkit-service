package durable

import (
	"bytes"
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"buildctl-batch/internal/livelimits"
)

func TestLiveShardDrain(t *testing.T) {
	shard, err := NewShard("a", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gate := livelimits.New(2)
	h, err := NewShardHandlerWithGate(shard, shardTestToken, 1024, gate)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	fleet := testRemoteFleet(t, map[string]string{"a": srv.URL})
	reader, writer := io.Pipe()
	defer writer.Close()
	done := make(chan error, 1)
	go func() {
		_, err := fleet.Put(t.Context(), "first", reader, 2)
		done <- err
	}()
	if _, err := writer.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for gate.Used() != 1 {
		if time.Now().After(deadline) {
			t.Fatal("upload did not start")
		}
		time.Sleep(time.Millisecond)
	}
	gate.Resize(1)
	if !gate.Full() {
		t.Fatal("active upload lost")
	}
	gate.Resize(2)
	if _, err := fleet.Put(t.Context(), "second", bytes.NewReader([]byte("x")), 1); err != nil {
		t.Fatal(err)
	}
	gate.Resize(1)
	if _, err := writer.Write([]byte("b")); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("upload stalled")
	}
	if gate.Used() != 0 {
		t.Fatal("slot leaked")
	}
}
