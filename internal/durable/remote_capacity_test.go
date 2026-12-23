package durable

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestVolumeLowWaterRefusesBeforeReadAndReportsNotReady(t *testing.T) {
	s := mustShard(t, "a", t.TempDir(), WithShardMinFreeBytes(math.MaxInt64))
	server := testShardServer(t, s, 64<<20)
	f := testRemoteFleet(t, map[string]string{"a": server.URL})
	if err := f.Ready(context.Background()); !errors.Is(err, ErrNoShard) {
		t.Fatalf("ready: %v", err)
	}
	buf := bytes.NewBufferString("unchanged")
	if _, err := f.Put(context.Background(), "file", buf, -1); !errors.Is(err, ErrNoShard) || buf.Len() != 9 {
		t.Fatalf("early refusal err=%v remaining bytes=%d", err, buf.Len())
	}
	if s.Inflight() != 0 || s.volume.promised != 0 {
		t.Fatal("failed request retained quota")
	}
}

func TestVolumeReservationsIncludeConcurrentUnwrittenBytes(t *testing.T) {
	const floor = 1 << 20
	s := mustShard(t, "a", t.TempDir(), WithShardMinFreeBytes(floor))
	const block = 4096
	s.volume.stat = func(string) (volumeSpace, error) { return volumeSpace{floor + defaultTranche + 2*block, block}, nil }
	// All contenders see the same statfs sample before any data is written.
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make(chan *shardReservation, 8)
	for range cap(results) {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; res, _ := s.tryReserve(-1); results <- res }()
	}
	close(start)
	wg.Wait()
	close(results)
	var winner *shardReservation
	for res := range results {
		if res == nil {
			continue
		}
		if winner != nil {
			t.Fatal("overbooked outstanding disk promises")
		}
		winner = res
	}
	if winner == nil || s.canStartUpload() {
		t.Fatal("incorrect readiness under reservation")
	}
	winner.release()
	if !s.canStartUpload() || s.volume.promised != 0 || s.Inflight() != 0 {
		t.Fatal("release did not restore capacity")
	}
}

func TestVolumeUnknownStreamRechecksGrowthAndCleansPending(t *testing.T) {
	const floor = 4 << 20
	s := mustShard(t, "a", t.TempDir(), WithShardMinFreeBytes(floor))
	s.volume.stat = func(dir string) (volumeSpace, error) {
		available := int64(floor + defaultTranche + (3 << 20))
		info, err := os.Stat(filepath.Join(dir, "pending", "grow"))
		if err == nil {
			available -= info.Size()
		} else if !errors.Is(err, os.ErrNotExist) {
			return volumeSpace{}, err
		}
		return volumeSpace{available, 4096}, nil
	}
	f := testRemoteFleet(t, map[string]string{"a": testShardServer(t, s, 20<<20).URL})
	if _, err := f.Put(context.Background(), "grow", &zeroReader{remaining: defaultTranche + 1}, -1); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatalf("expected incremental volume refusal, got %v", err)
	}
	if _, err := os.Stat(s.pendingPath("grow")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial file left behind: %v", err)
	}
	if !s.canStartUpload() || s.Inflight() != 0 || s.volume.promised != 0 {
		t.Fatal("failed stream retained quota")
	}
}

func TestVolumeAccountingReleasesAllocatedBlocks(t *testing.T) {
	const floor = 4 << 20
	s := mustShard(t, "a", t.TempDir(), WithShardMinFreeBytes(floor))
	const unit = 4096
	const payload = (1 << 20) - 37
	const rounded = 1 << 20
	available := int64(floor + rounded + defaultTranche + 4*unit)
	s.volume.stat = func(string) (volumeSpace, error) { return volumeSpace{available, unit}, nil }
	res, ok := s.tryReserve(payload)
	if !ok {
		t.Fatal("initial reservation failed")
	}
	defer res.release()
	file, err := os.Create(s.pendingPath("allocated"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := io.CopyN(file, &zeroReader{remaining: payload}, payload); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	available -= rounded
	if err := res.observe(file, payload); err != nil {
		t.Fatal(err)
	}
	if !s.canStartUpload() {
		t.Fatal("allocated bytes counted twice against free space")
	}
}

func TestRemoteDeleteCommittedTargetsOnlyOwnerAndIsIdempotent(t *testing.T) {
	a := mustShard(t, "a", t.TempDir())
	b := mustShard(t, "b", t.TempDir())
	f := testRemoteFleet(t, map[string]string{"a": testShardServer(t, a, 1024).URL, "b": testShardServer(t, b, 1024).URL})
	ref, err := f.Put(context.Background(), "done", bytes.NewReader([]byte("build")), 5)
	if err != nil {
		t.Fatal(err)
	}
	owner, other := a, b
	if ref.StoreID == "b" {
		owner, other = b, a
	}
	if err := os.WriteFile(other.objectPath("done"), []byte("different"), 0600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.DeleteCommitted(context.Background(), ref); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(owner.objectPath("done")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("owner object remains: %v", err)
	}
	if _, err := os.Stat(other.objectPath("done")); err != nil {
		t.Fatalf("non-owner touched: %v", err)
	}
	if _, err := os.Stat(filepath.Join(owner.Dir(), "sealed", "done")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("terminal key left a tombstone: %v", err)
	}
}
