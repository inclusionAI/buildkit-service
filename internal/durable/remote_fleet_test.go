package durable

import (
	"buildctl-batch/internal/livelimits"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const shardTestToken = "test-shard-credential"

func testShardServer(t *testing.T, shard *Shard, maxBytes int64) *httptest.Server {
	t.Helper()
	h, err := NewShardHandler(shard, shardTestToken, maxBytes, 8)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s
}

func testRemoteFleet(t *testing.T, endpoints map[string]string) *RemoteFleet {
	t.Helper()
	f, err := NewRemoteFleet(endpoints, shardTestToken)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.client.CloseIdleConnections)
	return f
}

func TestRemoteShardStreamsChecksAndRestarts(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	shard, err := NewShard("a", dir)
	if err != nil {
		t.Fatal(err)
	}
	s := testShardServer(t, shard, 1<<20)
	f := testRemoteFleet(t, map[string]string{"a": s.URL})
	payload := bytes.Repeat([]byte("abcdef"), 1<<15)
	ref, err := f.Put(ctx, "ctx", bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.VerifyContext(ctx, ref); err != nil {
		t.Fatal(err)
	}
	s.Close()
	resumed, err := NewShard("a", dir)
	if err != nil {
		t.Fatal(err)
	}
	restarted := testRemoteFleet(t, map[string]string{"a": testShardServer(t, resumed, 1<<20).URL})
	at, err := restarted.OpenReaderAt(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	p := make([]byte, 7)
	n, err := at.ReadAt(p, 131)
	if err != nil || n != len(p) || !bytes.Equal(p, payload[131:138]) {
		t.Fatalf("range n=%d bytes=%q err=%v", n, p, err)
	}
	n, err = at.ReadAt(p, ref.Bytes-3)
	if err != io.EOF || n != 3 || !bytes.Equal(p[:n], payload[len(payload)-3:]) {
		t.Fatalf("short range n=%d bytes=%q err=%v", n, p, err)
	}
	body, err := restarted.OpenStream(ref)
	if err != nil {
		t.Fatal(err)
	}
	nn, err := io.Copy(io.Discard, body)
	body.Close()
	if err != nil || nn != ref.Bytes {
		t.Fatalf("stream n=%d err=%v", nn, err)
	}
	if err := os.WriteFile(resumed.objectPath(ref.Key), []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := restarted.Verify(ref); !errors.Is(err, ErrKeyConflict) {
		t.Fatalf("verify corruption: %v", err)
	}
	if removed, err := restarted.DeleteKey(ref.Key); !removed || err != nil {
		t.Fatalf("delete: %v %v", removed, err)
	}
	if err := restarted.Verify(ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("verify deleted: %v", err)
	}
}

func TestRetiredShardOnlySkipsAbandonedCleanup(t *testing.T) {
	f := NewLiveFleet(shardTestToken)
	dir := map[string]bool{"a": true, "b": false, "c": false}
	if err := f.UpdateDirectory("live-", dir, "c"); err != nil {
		t.Fatal(err)
	}
	s := f.Snapshot()
	if strings.Join(s.reapIDs, ",") != "a,b" || strings.Join(s.ids, ",") != "a,b,c" ||
		strings.Join(s.writeIDs, ",") != "a" {
		t.Fatalf("cleanup %v, readers %v, writers %v", s.reapIDs, s.ids, s.writeIDs)
	}
	for _, invalid := range [][]string{{"missing"}, {"a"}, {"c", "c"}} {
		if err := f.UpdateDirectory("live-", dir, invalid...); err == nil || f.Snapshot() != s {
			t.Fatalf("published invalid retirement %v", invalid)
		}
	}
	if err := f.DeleteAbandoned(t.Context(), ReapedUpload{FileStoreID: "c", ObjectKey: "known"}); !errors.Is(err, ErrNoShard) {
		t.Fatalf("silently discarded a known owner: %v", err)
	}
	if err := f.UpdateDirectory("live-", dir); err != nil || len(f.Snapshot().reapIDs) != 3 {
		t.Fatalf("read-only members must remain in cleanup: %v", err)
	}
}

func TestReapPendingReservationAfterShardRetirement(t *testing.T) {
	a, _ := openAdmission(t)
	ctx := t.Context()
	f := NewLiveFleet(shardTestToken)
	dir := map[string]bool{"a": true, "b": false, "c": false}
	if err := f.UpdateDirectory("live-", dir); err != nil {
		t.Fatal(err)
	}
	a.Fleet = f
	b := mustShard(t, "b", t.TempDir())
	servers := map[string]*httptest.Server{
		"a": testShardServer(t, mustShard(t, "a", t.TempDir()), 4096),
		"b": testShardServer(t, b, 4096),
		"c": testShardServer(t, mustShard(t, "c", t.TempDir()), 4096),
	}
	servers["c"].Close()
	f.Snapshot().client.Transport = &lostShardReply{servers: servers, lost: true}
	id := newBuildID(t)
	key := uploadObjectKey(id, time.Now().Add(-time.Second))
	if err := a.Store.ReserveUpload(ctx, UploadReservation{EntryScope: a.EntryScope, BuildID: id, ObjectKey: key, ExpiresIn: time.Hour}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b.pendingPath(key), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.Store.AbandonUpload(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ReapOne(ctx); !errors.Is(err, ErrGCObjectDeferred) {
		t.Fatalf("offline read-only peer must block acknowledgement: %v", err)
	}
	if _, err := os.Stat(b.pendingPath(key)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read-only shard still has pending bytes: %v", err)
	}
	if err := f.UpdateDirectory("live-", dir, "c"); err != nil {
		t.Fatal(err)
	}
	servers["b"].Close()
	for _, offline := range []bool{true, false} {
		if !offline {
			servers["b"] = testShardServer(t, b, 4096)
		}
		execSQL(t, a.Store, "UPDATE uploads SET reap_after=now() WHERE build_id=$1", id)
		got, err := a.ReapOne(ctx)
		if got != id || (offline && !errors.Is(err, ErrGCObjectDeferred)) || (!offline && err != nil) {
			t.Fatalf("offline=%v, got %q: %v", offline, got, err)
		}
	}
	var exists bool
	if err := a.Store.pool.QueryRow(ctx, "SELECT EXISTS (SELECT FROM uploads WHERE build_id=$1)", id).Scan(&exists); err != nil || exists {
		t.Fatalf("recovered reservation still present: %v", err)
	}
}

func TestRemoteShardFailoverAndSizeLimits(t *testing.T) {
	ctx := context.Background()
	a := mustShard(t, "a", t.TempDir())
	b := mustShard(t, "b", t.TempDir())
	// "foo" hashes to slot one (b); it refuses before the client reads its body.
	b.SetHealthy(false)
	sa, sb := testShardServer(t, a, 32), testShardServer(t, b, 32)
	f := testRemoteFleet(t, map[string]string{"a": sa.URL, "b": sb.URL})
	ref, err := f.Put(ctx, "foo", bytes.NewBufferString("accepted"), -1)
	if err != nil || ref.StoreID != "a" {
		t.Fatalf("failover ref=%+v err=%v", ref, err)
	}
	b.SetHealthy(true)
	if _, err := f.Put(ctx, "large", bytes.NewReader(make([]byte, 64)), -1); !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("oversize unknown stream err=%v", err)
	}
	if _, err := f.Put(ctx, "large", bytes.NewReader(make([]byte, 64)), 64); !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("oversize declared stream err=%v", err)
	}
	a.SetHealthy(false)
	b.SetHealthy(false)
	if err := f.Ready(ctx); err == nil {
		t.Fatal("unhealthy shards look ready")
	}
	reader := bytes.NewBufferString("unconsumed")
	if _, err := f.Put(ctx, "busy", reader, -1); !errors.Is(err, ErrNoShard) || reader.Len() != 10 {
		t.Fatalf("refused upload consumed input: len=%d err=%v", reader.Len(), err)
	}
	// Reaping must retry while a shard is unreachable.
	sb.Close()
	if _, err := f.DeleteKey(ref.Key); err == nil {
		t.Fatal("partial shard delete reported success")
	}
}

func TestRemoteShardRejectsUnauthenticatedOrMisdirectedRequests(t *testing.T) {
	shard := mustShard(t, "a", t.TempDir())
	server := testShardServer(t, shard, 128)
	endpoints := map[string]string{"a": server.URL}
	f, err := NewRemoteFleet(endpoints, "wrong")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Put(context.Background(), "bad", bytes.NewBufferString("data"), 4); err == nil {
		t.Fatal("wrong token accepted")
	}
	if err := f.Ready(context.Background()); err == nil {
		t.Fatal("wrong token reports ready")
	}
	if _, err := os.Stat(shard.objectPath("bad")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unauthorized write: %v", err)
	}
	wrongOwner := testRemoteFleet(t, map[string]string{"b": server.URL})
	if _, err := wrongOwner.Put(context.Background(), "bad", bytes.NewBufferString("data"), 4); err == nil {
		t.Fatal("wrong shard ID accepted")
	}
	good := testRemoteFleet(t, endpoints)
	if _, err := good.Put(context.Background(), "../bad", bytes.NewBufferString("data"), 4); err == nil {
		t.Fatal("unsafe key accepted")
	}
}

func TestRemoteShardNeverReplaysConsumedBody(t *testing.T) {
	shard := mustShard(t, "a", t.TempDir())
	sa := testShardServer(t, shard, 128)
	sb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.CopyN(io.Discard, r.Body, 1); err != nil {
			t.Error(err)
		}
		http.Error(w, "temporary failure after first byte", http.StatusServiceUnavailable)
	}))
	defer sb.Close()
	f := testRemoteFleet(t, map[string]string{"a": sa.URL, "b": sb.URL})
	if _, err := f.Put(context.Background(), "foo", bytes.NewBufferString("hello"), -1); !errors.Is(err, ErrNoShard) {
		t.Fatalf("expected shard failure, got %v", err)
	}
	if _, err := os.Stat(shard.objectPath("foo")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("input replayed on second shard: %v", err)
	}
}

func TestRemoteShardRejectsPostReapUpload(t *testing.T) {
	shard := mustShard(t, "a", t.TempDir())
	f := testRemoteFleet(t, map[string]string{"a": testShardServer(t, shard, 32).URL})
	key := uploadObjectKey("0123456789abcdef0123456789abcdef", time.Now().Add(-time.Second))
	if _, err := f.DeleteKey(key); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Put(context.Background(), key, bytes.NewBufferString("late"), 4); !errors.Is(err, ErrUploadGone) {
		t.Fatalf("late put: %v", err)
	}
}

func TestRemoteShardReapCleansAllOwnersBeforeExpiry(t *testing.T) {
	a := mustShard(t, "a", t.TempDir())
	b := mustShard(t, "b", t.TempDir())
	f := testRemoteFleet(t, map[string]string{
		"a": testShardServer(t, a, 1024).URL,
		"b": testShardServer(t, b, 1024).URL,
	})
	key := uploadObjectKey("0123456789abcdef0123456789abcdef", time.Now().Add(time.Minute))
	for _, s := range []*Shard{a, b} {
		if err := os.WriteFile(s.objectPath(key), []byte("abandoned"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.DeleteKeyContext(context.Background(), key); !errors.Is(err, ErrUploadActive) {
		t.Fatalf("expected retry before deadline, got %v", err)
	}
	for _, s := range []*Shard{a, b} {
		if _, err := os.Stat(s.objectPath(key)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("shard %s retained bytes: %v", s.ID(), err)
		}
	}
}

func TestRemoteFleetWriteSubsetPreservesAllOwners(t *testing.T) {
	ctx := context.Background()
	a := mustShard(t, "a", t.TempDir())
	b := mustShard(t, "b", t.TempDir())
	sa, sb := testShardServer(t, a, 2048), testShardServer(t, b, 2048)
	endpoints := map[string]string{"a": sa.URL, "b": sb.URL}
	single, err := NewRemoteFleet(endpoints, shardTestToken, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer single.client.CloseIdleConnections()
	dual := testRemoteFleet(t, endpoints)
	// "foo" normally starts on b, but is restricted to a on the single-write arm.
	r, err := single.Put(ctx, "foo", bytes.NewBufferString("single"), -1)
	if err != nil || r.StoreID != "a" {
		t.Fatalf("single upload=%+v err=%v", r, err)
	}
	other, err := dual.Put(ctx, "foo", bytes.NewBufferString("dual"), -1)
	if err != nil || other.StoreID != "b" {
		t.Fatalf("dual upload=%+v err=%v", other, err)
	}
	if err := single.VerifyContext(ctx, other); err != nil {
		t.Fatal(err)
	}
	a.SetHealthy(false)
	if err := single.Ready(ctx); !errors.Is(err, ErrNoShard) {
		t.Fatalf("read-only peer affected admission readiness: %v", err)
	}
	if _, err := single.Put(ctx, "another", bytes.NewBufferString("no fallback"), -1); !errors.Is(err, ErrNoShard) {
		t.Fatalf("unexpected write fallback: %v", err)
	}
	if err := single.DeleteCommitted(ctx, other); err != nil {
		t.Fatal(err)
	}
	if err := dual.Verify(other); !errors.Is(err, ErrNotFound) {
		t.Fatalf("b object remains: %v", err)
	}
	// Unassigned uploads must sweep the full registry even when this entry writes only to a.
	if err := os.WriteFile(b.pendingPath("foo"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := single.DeleteKeyContext(ctx, "foo"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(b.pendingPath("foo")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("peer object state: %v", err)
	}
	sb.Close()
	if _, err := single.DeleteKeyContext(ctx, "unconfirmed"); !errors.Is(err, ErrNoShard) {
		t.Fatalf("offline owner acknowledged by GC: %v", err)
	}
	for _, ids := range [][]string{{"bad"}, {"a", "a"}, {""}} {
		if _, err := NewRemoteFleet(endpoints, shardTestToken, ids...); err == nil {
			t.Fatalf("accepted invalid write member list %q", ids)
		}
	}
}

func TestRemoteReaperKeepsReservationUntilEveryOwnerRecovers(t *testing.T) {
	admission, _ := openAdmission(t)
	ctx := context.Background()
	a, b := mustShard(t, "a", t.TempDir()), mustShard(t, "b", t.TempDir())
	sa, sb := testShardServer(t, a, 4096), testShardServer(t, b, 4096)
	buildID := newBuildID(t)
	key := uploadObjectKey(buildID[:32], time.Now().Add(-time.Second))
	if err := admission.Store.ReserveUpload(ctx, UploadReservation{EntryScope: admission.EntryScope, BuildID: buildID, ObjectKey: key, ExpiresIn: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b.pendingPath(key), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := admission.Store.AbandonUpload(ctx, buildID); err != nil {
		t.Fatal(err)
	}
	setFleet := func(peer string) {
		f, err := NewRemoteFleet(map[string]string{"a": sa.URL, "b": peer}, shardTestToken, "a")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(f.client.CloseIdleConnections)
		admission.Fleet = f
	}
	setFleet(sb.URL)
	sb.Close()
	if _, err := admission.ReapOne(ctx); !errors.Is(err, ErrNoShard) {
		t.Fatalf("offline peer acknowledged: %v", err)
	}
	var state string
	if err := admission.Store.pool.QueryRow(ctx, "SELECT state FROM uploads WHERE build_id=$1", buildID).Scan(&state); err != nil || state != "reaping" {
		t.Fatalf("reservation state %q, err=%v", state, err)
	}
	setFleet(testShardServer(t, b, 4096).URL)
	if _, err := admission.Store.pool.Exec(ctx, "UPDATE uploads SET reap_after=now() WHERE build_id=$1", buildID); err != nil {
		t.Fatal(err)
	}
	if got, err := admission.ReapOne(ctx); err != nil || got != buildID {
		t.Fatalf("recover id=%s err=%v", got, err)
	}
	if _, err := os.Stat(b.pendingPath(key)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("peer pending survived: %v", err)
	}
	var count int
	if err := admission.Store.pool.QueryRow(ctx, "SELECT count(*) FROM uploads WHERE build_id=$1", buildID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("reservation remained after recovery: %d %v", count, err)
	}
}

func TestPutRejectsIncorrectDurableReceipt(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(shardHeader, "a")
		size, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		if err := json.NewEncoder(w).Encode(FileRef{StoreID: "a", Key: "input", Bytes: size, SHA256: strings.Repeat("0", 64)}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	fleet := testRemoteFleet(t, map[string]string{"a": server.URL})
	if _, err := fleet.Put(t.Context(), "input", strings.NewReader("source"), 6); err == nil || !strings.Contains(err.Error(), "uploaded bytes do not match") {
		t.Fatalf("unexpected receipt result: %v", err)
	}
}

func TestLiveDirectory(t *testing.T) {
	f := NewLiveFleet(shardTestToken)
	if err := f.UpdateDirectory("live-", map[string]bool{"a": true}); err != nil {
		t.Fatal(err)
	}
	before := f.Snapshot()
	if err := f.UpdateDirectory("live-", map[string]bool{"a": false, "b": true}); err != nil {
		t.Fatal(err)
	}
	after := f.Snapshot()
	if before.writeIDs[0] != "a" || len(after.writeIDs) != 1 || after.writeIDs[0] != "b" || after.endpoints["a"] != before.endpoints["a"] || before.client != after.client {
		t.Fatal("snapshot remapped")
	}
	if err := f.UpdateDirectory("live-", map[string]bool{"b": true}); err == nil || f.Snapshot() != after {
		t.Fatal("lost owner")
	}
	if err := f.UpdateDirectory("live-", map[string]bool{"a": false, "b": false}); err == nil {
		t.Fatal("no writers")
	}
	ctx := t.Context()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 500 {
			r, err := f.request(ctx, "GET", "a", "/readyz", nil)
			if err != nil || r.URL.Host != "live-a:9011" {
				t.Error(err)
				return
			}
		}
	}()
	for range 30 {
		if err := f.UpdateDirectory("live-", map[string]bool{"a": true, "b": false}); err != nil {
			t.Fatal(err)
		}
	}
	<-done
}

func TestLiveDirectoryReadOnlyShard(t *testing.T) {
	a := mustShard(t, "a", t.TempDir())
	var enabled atomic.Bool
	enabled.Store(true)
	h, err := NewShardHandlerWithWriteGate(a, shardTestToken, 2048, livelimits.New(8), enabled.Load)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	f := testRemoteFleet(t, map[string]string{"a": server.URL})
	ref, err := f.Put(t.Context(), "test", strings.NewReader("abc"), 3)
	if err != nil {
		t.Fatal(err)
	}
	enabled.Store(false)
	if _, err = f.Put(t.Context(), "new", strings.NewReader("abc"), 3); !errors.Is(err, ErrNoShard) {
		t.Fatal(err)
	}
	if err = f.Verify(ref); err != nil {
		t.Fatal(err)
	}
	if err = f.DeleteCommitted(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
}

// Discard the first successful reply after the shard has committed the object.
type lostShardReply struct {
	servers map[string]*httptest.Server
	lost    bool
}

func (l *lostShardReply) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	req.URL.Host = l.servers[r.Header.Get(shardHeader)].Listener.Addr().String()
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err == nil && !l.lost && resp.StatusCode < 300 {
		l.lost = true
		resp.Body.Close()
		return nil, io.ErrUnexpectedEOF
	}
	return resp, err
}

func TestLiveDirectoryDrainLostLogReply(t *testing.T) {
	f := NewLiveFleet(shardTestToken)
	if err := f.UpdateDirectory("live-", map[string]bool{"a": true, "b": false}); err != nil {
		t.Fatal(err)
	}
	tr := &lostShardReply{servers: map[string]*httptest.Server{}}
	for _, id := range []string{"a", "b"} {
		tr.servers[id] = testShardServer(t, mustShard(t, id, t.TempDir()), 4096)
	}
	f.Snapshot().client.Transport = tr
	old, done := f.PinWriter()
	defer func() {
		if done != nil {
			done()
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := old.PutLogChunk(ctx, "chunk", strings.NewReader("abc"), 3); err == nil || !tr.lost {
		t.Fatal("missing lost acknowledgement", err)
	}
	applied := make(chan error, 1)
	go func() { applied <- f.UpdateDirectory("live-", map[string]bool{"a": false, "b": true}) }()
	for f.Snapshot() == old {
		select {
		case <-ctx.Done():
			t.Fatal("new writes stalled behind old log")
		case <-time.After(time.Millisecond):
		}
	}
	next, err := f.Put(ctx, "source", strings.NewReader("new"), 3)
	if err != nil || next.StoreID != "b" {
		t.Fatal(next, err)
	}
	ref, err := old.PutLogChunk(ctx, "chunk", strings.NewReader("abc"), 3)
	if err != nil || ref.StoreID != "a" {
		t.Fatal(ref, err)
	}
	select {
	case <-applied:
		t.Fatal("acknowledged with pending log commit")
	default:
	}
	done()
	done = nil
	select {
	case err := <-applied:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("directory did not converge")
	}
	if err := f.VerifyContext(ctx, ref); err != nil {
		t.Fatal(err)
	}
}

func TestCommittedBatchValidatesBeforeUnlink(t *testing.T) {
	s := mustShard(t, "a", t.TempDir())
	h, err := NewShardHandler(s, shardTestToken, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	first := FileRef{StoreID: "a", Key: "keep", Bytes: 1, SHA256: strings.Repeat("a", 64)}
	if err := os.WriteFile(s.objectPath(first.Key), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	second := first
	second.Key = "bad/key"
	foreign := first
	foreign.StoreID = "b"
	encode := func(refs ...FileRef) string {
		b, err := json.Marshal(refs)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	valid := encode(first)
	oversized := strings.Repeat(" ", 64<<10) + valid
	for _, tc := range []struct {
		body, id, token string
		status          int
	}{
		{valid, "a", "bad", 401}, {valid, "b", shardTestToken, 421},
		{encode(first, second), "a", shardTestToken, 400},
		{encode(first, foreign), "a", shardTestToken, 400},
		{valid + "[]", "a", shardTestToken, 400},
		{encode(append([]FileRef{first}, make([]FileRef, gcBatchSize)...)...), "a", shardTestToken, 400},
		{oversized, "a", shardTestToken, 413},
	} {
		r := httptest.NewRequest(http.MethodPost, committedBatchPath, strings.NewReader(tc.body))
		r.Header.Set("Authorization", "Bearer "+tc.token)
		r.Header.Set(shardHeader, tc.id)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("got %d, want %d: %s", w.Code, tc.status, w.Body.String())
		}
		if _, err := os.Stat(s.objectPath(first.Key)); err != nil {
			t.Fatalf("invalid batch touched an object: %v", err)
		}
	}
}

func TestCommittedBatchRequiresDirectoryBarrier(t *testing.T) {
	s := mustShard(t, "a", t.TempDir())
	if err := os.Remove(s.Dir() + "/objects"); err != nil {
		t.Fatal(err)
	}
	refs := []FileRef{{StoreID: "a", Key: "one"}, {StoreID: "a", Key: "two"}}
	if done, err := s.unlinkCommitted(t.Context(), refs); err == nil || len(done) > 0 {
		t.Fatal("acknowledged missing objects without a directory sync", done, err)
	}
}
