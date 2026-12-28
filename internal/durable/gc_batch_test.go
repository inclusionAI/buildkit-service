package durable

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func queueGC(t *testing.T, a *Admission, n int) {
	t.Helper()
	execSQL(t, a.Store, `INSERT INTO durable_file_gc(build_id,file_store_id,object_key,file_bytes,sha256,file_scope)
 SELECT 'build',CASE WHEN i%2=0 THEN 'store-a' ELSE 'store-b' END,'file-'||i,1,repeat('a',64),$1 FROM generate_series(0,$2::int-1)i`, a.EntryScope, n)
}

func TestGCClaimsAreScopedAndFenced(t *testing.T) {
	a, _ := openAdmission(t)
	ctx := t.Context()
	queueGC(t, a, 129)
	execSQL(t, a.Store, `UPDATE durable_file_gc SET file_scope='other' WHERE object_key='file-128'`)
	first, err := a.Store.claimGC(ctx, a.EntryScope, 128)
	if err != nil || len(first) != 128 {
		t.Fatalf("claim %d: %v", len(first), err)
	}
	if n, err := a.GCBatch(ctx); err != nil || n != 0 {
		t.Fatal("lease or scope bypassed", n, err)
	}
	execSQL(t, a.Store, `UPDATE durable_file_gc SET next_try_at=now() WHERE file_scope=$1`, a.EntryScope)
	newer, err := a.Store.claimGC(ctx, a.EntryScope, 128)
	if err != nil || len(newer) != 128 {
		t.Fatal(len(newer), err)
	}
	if err := a.Store.ackGC(ctx, a.EntryScope, first); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := a.Store.pool.QueryRow(ctx, `SELECT count(*) FROM durable_file_gc`).Scan(&count); err != nil || count != 129 {
		t.Fatal("stale acknowledgement", count, err)
	}
	if err := a.Store.ackGC(ctx, a.EntryScope, newer); err != nil {
		t.Fatal(err)
	}
	if err := a.Store.pool.QueryRow(ctx, `SELECT count(*) FROM durable_file_gc`).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
}

func TestGCBatchOwnerFailuresAndRecovery(t *testing.T) {
	a, local := openAdmission(t)
	ctx := t.Context()
	queueGC(t, a, 130)
	urls := map[string]string{}
	var calls atomic.Int32
	var down atomic.Bool
	down.Store(true)
	for _, shard := range local.Shards() {
		handler, err := NewShardHandler(shard, shardTestToken, 1024, 4)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if shard.ID() == "store-b" && down.Load() {
				http.Error(w, "busy", 503)
				return
			}
			handler.ServeHTTP(w, r)
		}))
		t.Cleanup(server.Close)
		urls[shard.ID()] = server.URL
		for _, key := range []string{"file-0", "file-1"} {
			if err := os.WriteFile(shard.objectPath(key), []byte("x"), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	a.Fleet = testRemoteFleet(t, urls)
	if n, err := a.GCBatch(ctx); n != 128 || !errors.Is(err, ErrGCObjectDeferred) {
		t.Fatalf("first batch %d %v", n, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("wanted one request per owner, got %d", calls.Load())
	}
	var leased, ready int
	if err := a.Store.pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE next_try_at>now() AND file_store_id='store-b'),
 count(*) FILTER(WHERE next_try_at<=now()) FROM durable_file_gc`).Scan(&leased, &ready); err != nil || ready != 2 || leased == 0 {
		t.Fatal(leased, ready, err)
	}
	down.Store(false)
	execSQL(t, a.Store, `UPDATE durable_file_gc SET next_try_at=now()`)
	if n, err := a.GCBatch(ctx); err != nil || n != leased+ready {
		t.Fatal(n, err)
	}
	if n, err := a.GCBatch(ctx); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	for i, shard := range local.Shards() {
		for j, key := range []string{"file-0", "file-1"} {
			_, err := os.Stat(shard.objectPath(key))
			if (i == j && !errors.Is(err, os.ErrNotExist)) || (i != j && err != nil) {
				t.Fatal(shard.ID(), key, err)
			}
		}
	}
}

func TestGCPartialFailureRetriedAfterLease(t *testing.T) {
	a, local := openAdmission(t)
	shard := local.Shards()[0]
	srv := testShardServer(t, shard, 1024)
	a.Fleet = testRemoteFleet(t, map[string]string{shard.ID(): srv.URL})
	execSQL(t, a.Store, `INSERT INTO durable_file_gc(build_id,file_store_id,object_key,file_bytes,sha256,file_scope)
 SELECT 'b',$1,key,1,repeat('a',64),$2 FROM unnest(ARRAY['absent','blocked','deletable']) AS k(key)`, shard.ID(), a.EntryScope)
	if err := os.Mkdir(shard.objectPath("blocked"), 0700); err != nil {
		t.Fatal(err)
	}
	nested := shard.objectPath("blocked") + "/child"
	for _, path := range []string{nested, shard.objectPath("deletable")} {
		if err := os.WriteFile(path, []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := a.GCBatch(t.Context()); n != 3 || !errors.Is(err, ErrGCObjectDeferred) {
		t.Fatal(n, err)
	}
	var key string
	if err := a.Store.pool.QueryRow(t.Context(), `SELECT string_agg(object_key,',') FROM durable_file_gc`).Scan(&key); err != nil || key != "blocked" {
		t.Fatal(key, err)
	}
	if n, err := a.GCBatch(t.Context()); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if err := os.Remove(nested); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(shard.objectPath("blocked")); err != nil {
		t.Fatal(err)
	}
	execSQL(t, a.Store, "UPDATE durable_file_gc SET next_try_at=now()")
	if n, err := a.GCBatch(t.Context()); n != 1 || err != nil {
		t.Fatal(n, err)
	}
}

func TestGCBatchLegacyFallbackAndBadReceipts(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		fallback bool
	}{
		{"old shard", 404, "", true},
		{"busy", 503, "", false},
		{"truncated", 200, "[true]", false},
		{"bad json", 200, "[true,", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var single atomic.Int32
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(shardHeader, "s")
				if r.Method == http.MethodDelete && r.URL.Query().Has("committed") {
					single.Add(1)
					w.WriteHeader(204)
					return
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(h.Close)
			remote := testRemoteFleet(t, map[string]string{"s": h.URL})
			a := FileRef{StoreID: "s", Key: "a", SHA256: strings.Repeat("a", 64)}
			b := a
			b.Key = "b"
			ctx, cancel := context.WithTimeout(t.Context(), time.Second*5)
			defer cancel()
			ok, err := remote.deleteCommittedBatch(ctx, []FileRef{a, b})
			if tc.fallback {
				if err != nil || len(ok) != 2 || !ok[0] || !ok[1] || single.Load() != 2 {
					t.Fatal(ok, err, single.Load())
				}
			} else if err == nil || len(ok) != 0 || single.Load() != 0 {
				t.Fatal(ok, err, single.Load())
			}
		})
	}
}

func TestGCClaimSkipsLockedRows(t *testing.T) {
	a, _ := openAdmission(t)
	queueGC(t, a, 3)
	ctx := t.Context()
	tx, err := a.Store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT 1 FROM durable_file_gc WHERE object_key='file-1' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if n, err := a.GCBatch(bounded); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := a.GCBatch(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}
