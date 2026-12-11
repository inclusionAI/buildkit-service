package durable

import (
	"bytes"
	"context"

	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"

	"testing"
	"time"
)

func mustShard(t *testing.T, id, dir string, opts ...ShardOption) *Shard {
	t.Helper()
	shard, err := NewShard(id, dir, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return shard
}

func mustFleet(t *testing.T, shards ...*Shard) *Fleet {
	t.Helper()
	fleet, err := NewFleet(shards...)
	if err != nil {
		t.Fatal(err)
	}
	return fleet
}

func TestPutVerifyRoundTrip(t *testing.T) {
	payload := bytes.Repeat([]byte("durable-zip."), 4096)
	fleet := mustFleet(t,
		mustShard(t, "store-a", t.TempDir()),
		mustShard(t, "store-b", t.TempDir()))

	ref, err := fleet.Put(context.Background(), "build-001", bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if ref.StoreID != "store-a" {
		t.Fatalf("expected first healthy shard, got %s", ref.StoreID)
	}
	if want := sha256.Sum256(payload); ref.SHA256 != hex.EncodeToString(want[:]) {
		t.Fatalf("sha mismatch: %s", ref.SHA256)
	}
	if err := fleet.Verify(ref); err != nil {
		t.Fatalf("verify: %v", err)
	}
	stream, err := fleet.OpenStream(ref)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	got, err := io.ReadAll(stream)
	stream.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("content mismatch: %d bytes", len(got))
	}
}

func TestPutSelectsShardWithFreeBudget(t *testing.T) {
	small := mustShard(t, "small", t.TempDir(), WithShardBudget(1<<10))
	large := mustShard(t, "large", t.TempDir(), WithShardBudget(0))
	fleet := mustFleet(t, small, large)

	big := bytes.Repeat([]byte("x"), 8<<10)
	ref, err := fleet.Put(context.Background(), "big-key", bytes.NewReader(big), int64(len(big)))
	if err != nil {
		t.Fatalf("put big: %v", err)
	}
	if ref.StoreID != "large" {
		t.Fatalf("big upload should skip saturated shard, landed %s", ref.StoreID)
	}

	tiny := []byte("tiny")
	ref, err = fleet.Put(context.Background(), "tiny-key", bytes.NewReader(tiny), int64(len(tiny)))
	if err != nil {
		t.Fatalf("put tiny: %v", err)
	}
	if ref.StoreID != "small" {
		t.Fatalf("small upload should keep first-shard preference, landed %s", ref.StoreID)
	}
}

func TestPutSkipsUnhealthyShard(t *testing.T) {
	primary := mustShard(t, "primary", t.TempDir())
	standby := mustShard(t, "standby", t.TempDir())
	fleet := mustFleet(t, primary, standby)

	primary.SetHealthy(false)
	ref, err := fleet.Put(context.Background(), "key-1", bytes.NewReader([]byte("ctx")), 3)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if ref.StoreID != "standby" {
		t.Fatalf("expected failover to standby, landed %s", ref.StoreID)
	}
	if err := fleet.Verify(ref); err != nil {
		t.Fatalf("verify: %v", err)
	}

	primary.SetHealthy(true)
	standby.SetHealthy(false)
	ref, err = fleet.Put(context.Background(), "key-2", bytes.NewReader([]byte("ctx2")), 4)
	if err != nil {
		t.Fatal(err)
	}
	if ref.StoreID != "primary" {
		t.Fatalf("expected primary reuse, landed %s", ref.StoreID)
	}
}

func TestAllShardsUnhealthy(t *testing.T) {
	fleet := mustFleet(t, mustShard(t, "only", t.TempDir()))
	fleet.Shards()[0].SetHealthy(false)
	_, err := fleet.Put(context.Background(), "key", bytes.NewReader([]byte("x")), 1)
	if !errors.Is(err, ErrNoShard) {
		t.Fatalf("want ErrNoShard, got %v", err)
	}
}

func TestBudgetExhaustedMidStreamAborts(t *testing.T) {
	// The budget exactly covers the first unknown-length tranche (8 MiB); the stream is consumed by the time the second tranche fails.
	shard := mustShard(t, "one-tranche", t.TempDir(), WithShardBudget(defaultTranche))
	fleet := mustFleet(t, shard)

	payload := bytes.Repeat([]byte("z"), defaultTranche+(2<<20))
	_, err := fleet.Put(context.Background(), "midstream", bytes.NewReader(payload), -1)
	if !errors.Is(err, ErrBudgetExhausted) {
		t.Fatalf("want ErrBudgetExhausted, got %v", err)
	}
	if shard.Inflight() != 0 {
		t.Fatalf("budget not released: %d", shard.Inflight())
	}
	if _, err := os.Stat(shard.pendingPath("midstream")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pending file not cleaned: %v", err)
	}
	if _, err := os.Stat(shard.objectPath("midstream")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("object committed despite mid-stream abort: %v", err)
	}
}

func TestSameKeySameContentIdempotent(t *testing.T) {
	fleet := mustFleet(t, mustShard(t, "single", t.TempDir()))
	payload := []byte("same bytes both times")
	first, err := fleet.Put(context.Background(), "dup", bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	second, err := fleet.Put(context.Background(), "dup", bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatalf("idempotent re-put failed: %v", err)
	}
	if second.SHA256 != first.SHA256 || second.Bytes != first.Bytes {
		t.Fatalf("idempotent put returned different identity")
	}
}

func TestSameKeyDifferentContentConflicts(t *testing.T) {
	fleet := mustFleet(t, mustShard(t, "single", t.TempDir()))
	if _, err := fleet.Put(context.Background(), "dup2", bytes.NewReader([]byte("A")), 1); err != nil {
		t.Fatal(err)
	}
	_, err := fleet.Put(context.Background(), "dup2", bytes.NewReader([]byte("B")), 1)
	if !errors.Is(err, ErrKeyConflict) {
		t.Fatalf("want ErrKeyConflict, got %v", err)
	}
}

func TestFleetRecreatedKeepsObjects(t *testing.T) {
	dirA, dirB := t.TempDir(), t.TempDir()
	orig := mustFleet(t, mustShard(t, "store-a", dirA), mustShard(t, "store-b", dirB))
	payload := []byte("recover me")
	ref, err := orig.Put(context.Background(), "keep", bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	// A process restart rebuilds the instance over the same directory; references and objects must both be recoverable.
	rebuilt := mustFleet(t,
		mustShard(t, ref.StoreID, map[string]string{"store-a": dirA, "store-b": dirB}[ref.StoreID]))
	if err := rebuilt.Verify(ref); err != nil {
		t.Fatalf("verify after fleet rebuild: %v", err)
	}
}

// Block the first input after reservation. With exactly the same second
// request a single shard is full; two shards must actually write both roots.
func TestConcurrentUploadUsesSecondShard(t *testing.T) {
	const size = 1 << 20
	for _, n := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d-shards", n), func(t *testing.T) {
			shards := []*Shard{mustShard(t, "a", t.TempDir(), WithShardBudget(size))}
			if n == 2 {
				shards = append(shards, mustShard(t, "b", t.TempDir(), WithShardBudget(size)))
			}
			fleet := mustFleet(t, shards...)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r, w := io.Pipe()
			defer w.Close()
			done := make(chan error, 1)
			go func() {
				ref, err := fleet.Put(ctx, "first", r, size)
				if err == nil && ref.StoreID != "a" {
					err = errors.New("first upload missed shard a")
				}
				done <- err
			}()
			if _, err := w.Write([]byte{0}); err != nil {
				t.Fatal(err)
			}
			ref, err := fleet.Put(ctx, "second", &zeroReader{remaining: size}, size)
			if n == 1 && !errors.Is(err, ErrNoShard) {
				t.Fatalf("full single shard accepted upload: %v", err)
			}
			if n == 2 {
				if err != nil || ref.StoreID != "b" {
					t.Fatalf("second upload: %+v %v", ref, err)
				}
				if err := fleet.Verify(ref); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := io.Copy(w, &zeroReader{remaining: size - 1}); err != nil {
				t.Fatal(err)
			}
			w.Close()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// zeroReader is an allocation-free large input source: it returns the same zero page per 8KiB, verifying that
// the intake path does not allocate memory linearly in object size.
type zeroReader struct{ remaining int64 }

func (z *zeroReader) Read(p []byte) (int, error) {
	if z.remaining <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if int64(n) > z.remaining {
		n = int(z.remaining)
	}
	for i := 0; i < n; i++ {
		p[i] = 0
	}
	z.remaining -= int64(n)
	return n, nil
}

func TestBoundedMemoryOnLargeStream(t *testing.T) {
	fleet := mustFleet(t, mustShard(t, "bounded", t.TempDir()))
	const total = 256 << 20
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	ref, err := fleet.Put(context.Background(), "big-stream", &zeroReader{remaining: total}, total)
	if err != nil {
		t.Fatalf("put big stream: %v", err)
	}
	if ref.Bytes != total {
		t.Fatalf("stored %d bytes, want %d", ref.Bytes, total)
	}
	if err := fleet.Verify(ref); err != nil {
		t.Fatal(err)
	}
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	// TotalAlloc also observes temporary allocations freed before return.
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 16<<20 {
		t.Fatalf("allocated %d MiB to put and verify a %d MiB stream", allocated>>20, total>>20)
	}
}

// A reader may return (0,nil) for an empty buffer. The writer must validate
// the real EOF, including when the sender supplies more than it declared.
type noEmptyRead struct{ io.Reader }

func (r noEmptyRead) Read(p []byte) (int, error) {
	if len(p) == 0 {
		panic("empty read")
	}
	return r.Reader.Read(p)
}

func TestDeclaredLength(t *testing.T) {
	f := mustFleet(t, mustShard(t, "one", t.TempDir()))
	for _, tc := range []struct {
		name string
		data string
		size int64
		ok   bool
	}{
		{"empty", "", 0, true}, {"exact", "abc", 3, true}, {"short", "ab", 3, false},
		{"over", "abcd", 3, false}, {"notempty", "x", 0, false}, {"unknown", "abc", -1, true},
	} {
		ref, err := f.Put(context.Background(), tc.name, noEmptyRead{strings.NewReader(tc.data)}, tc.size)
		if (err == nil) != tc.ok {
			t.Fatalf("%s: ref=%+v err=%v", tc.name, ref, err)
		}
	}
}

func TestReapFencesActiveAndDelayedWriter(t *testing.T) {
	for _, timed := range []bool{false, true} {
		t.Run(fmt.Sprintf("deadline-%t", timed), func(t *testing.T) {
			root := t.TempDir()
			shard := mustShard(t, "s", root)
			f := mustFleet(t, shard)
			key := "legacy"
			expires := time.Now().Add(250 * time.Millisecond)
			if timed {
				key = uploadObjectKey("0123456789abcdef0123456789abcdef", expires)
			}
			r, w := io.Pipe()
			defer w.Close()
			done := make(chan error, 1)
			go func() { _, err := f.Put(context.Background(), key, r, 2); done <- err }()
			if _, err := w.Write([]byte("a")); err != nil {
				t.Fatal(err)
			}
			if timed {
				time.Sleep(time.Until(expires) + time.Millisecond)
			}
			// A distinct server handle exercises on-disk state across restarts.
			restarted := mustFleet(t, mustShard(t, "s", root))
			removed, err := restarted.DeleteKey(key)
			if !removed || err != nil {
				t.Fatalf("delete pending: %t %v", removed, err)
			}
			if _, err := w.Write([]byte("b")); err != nil {
				t.Fatal(err)
			}
			w.Close()
			if err := <-done; err == nil {
				t.Fatal("late publication succeeded")
			}
			_, err = restarted.Put(context.Background(), key, strings.NewReader("late"), 4)
			if !errors.Is(err, ErrUploadGone) {
				t.Fatalf("delayed put: %v", err)
			}
			for _, p := range []string{shard.pendingPath(key), shard.objectPath(key)} {
				if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("orphan %s: %v", p, err)
				}
			}
		})
	}
}
