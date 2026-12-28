package main

import (
	"buildctl-batch/internal/livelimits"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"buildctl-batch/compat"
	"buildctl-batch/internal/durable"
	"github.com/jackc/pgx/v5"
)

type durableHTTPFixture struct {
	client      *compat.Client
	store       *durable.Store
	files       *durable.RemoteFleet
	admin       *pgx.Conn
	schema      string
	uploadSlots *livelimits.Gate
	server      *buildServer
}

// A routed durable submission leaves routed_target empty. The executor pins it after
// extracting the context and before the first Solve.
func TestDurableEntryAcceptsRoutingMode(t *testing.T) {
	f := newDurableHTTPFixture(t)
	modes, err := parseBuildModes(`{"default_mode":{"concurrency":1},"routed_mode":{"concurrency":1,"routingEnabled":true}}`, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	f.server.modes = modes
	resp, body, msg := compat.CreateBuild(f.client, compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\n"}), map[string]string{"mode": "routed_mode", "image": "registry.example.test/compat/routed:one", "image_type": "oci", "push": "false"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected create 202, got %d: %s: %s", resp.StatusCode, body, msg)
	}
	var created buildTaskView
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatal(err)
	}
	if created.Mode != "routed_mode" {
		t.Fatalf("mode=%s", created.Mode)
	}
	if created.RoutedTarget != "" {
		t.Fatalf("routed_target must stay empty until the executor pins it: %q", created.RoutedTarget)
	}
}

func TestDurableRoutedPushChecksAllDestinations(t *testing.T) {
	f := newDurableHTTPFixture(t)
	modes, err := parseBuildModes(`{"default_mode":{"concurrency":1,"routingEnabled":true}}`, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	f.server.modes = modes
	f.server.router = mustRouter(t, []string{"one.example.org/team", "two.example.org/team"})
	f.server.cfg.Executor.repository = "one.example.org/team/app,two.example.org/team/app,one.example.org/team/partial"
	for _, tc := range []struct {
		path   string
		status int
	}{{"partial", http.StatusBadRequest}, {"app", http.StatusAccepted}, {"team/app", http.StatusAccepted}} {
		resp, body, msg := compat.CreateBuild(f.client, compat.RoundtripZip(), map[string]string{"image": "source.example.org/" + tc.path + ":demo", "image_type": "oci", "push": "true"})
		if msg != "" || resp.StatusCode != tc.status {
			t.Fatalf("%s: %s %s", tc.path, msg, body)
		}
	}
}

func TestDurableCustomDefaultMode(t *testing.T) {
	f := newDurableHTTPFixture(t)
	modes, err := parseBuildModes("", "custom", 0)
	if err != nil {
		t.Fatal(err)
	}
	f.server.modes = modes
	resp, body, msg := compat.CreateBuild(f.client, compat.RoundtripZip(), map[string]string{
		"image": "registry.example.test/compat/app:one", "push": "false",
	})
	if msg != "" || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("create: %s %s", msg, body)
	}
	var created buildTaskView
	if err := json.Unmarshal(body, &created); err != nil || created.Mode != "custom" || created.RoutedTarget != created.Image {
		t.Fatalf("unexpected response: %v %s", err, body)
	}
	assertStored := func(want string) {
		t.Helper()
		rec, err := f.store.GetBuild(t.Context(), "test", created.ID)
		if err != nil || rec.Mode != want {
			t.Fatalf("expected stored mode %q, got %+v, err=%v", want, rec, err)
		}
	}
	assertStored("custom")

	// Simulate a build admitted before the rename. Both APIs should return
	// the original mode without changing the stored record.
	if _, err := f.admin.Exec(t.Context(), "UPDATE "+f.schema+".builds SET mode='former' WHERE id=$1", created.ID); err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"v1", "v2"} {
		resp, body, msg = compat.Do(f.client, http.MethodGet, "/"+version+"/builds/"+created.ID, nil, nil)
		var view buildTaskView
		if msg != "" || resp.StatusCode != http.StatusOK || json.Unmarshal(body, &view) != nil || view.Mode != "former" {
			t.Fatalf("%s historical lookup: %s %s", version, msg, body)
		}
	}
	assertStored("former")
}

func newDurableHTTPFixture(t *testing.T) durableHTTPFixture {
	t.Helper()
	return durableHTTPFixtureWithPool(t, 0)
}
func durableHTTPFixtureWithPool(t *testing.T, maxConns int32) durableHTTPFixture {
	t.Helper()
	dsn := os.Getenv("DURABLE_TEST_DATABASE")
	if dsn == "" {
		t.Skip("set DURABLE_TEST_DATABASE to run PostgreSQL integration tests")
	}
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close(context.Background()) })
	schema := fmt.Sprintf("intake_lock_%x", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		params := u.Query()
		params.Set("search_path", schema)
		u.RawQuery = params.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema
	}
	store, err := durable.Open(ctx, dsn, maxConns)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	shard, err := durable.NewShard("a", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	handler, err := durable.NewShardHandler(shard, compatToken, 1<<20, 2)
	if err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(handler)
	t.Cleanup(host.Close)
	files, err := durable.NewRemoteFleet(map[string]string{"a": host.URL}, compatToken)
	if err != nil {
		t.Fatal(err)
	}
	server := newTestServer(t, compatToken, nil)
	server.cfg.Executor.repository = "registry.example.test/compat"
	server.cfg.DurableUploadTimeout = time.Minute
	server.cfg.DurableSyncWaitTTL = time.Minute
	reads, err := store.OpenDedicatedPool(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(reads.Close)
	server.durable = &durableEntry{reads: reads,
		admission: &durable.Admission{Store: store, Fleet: files, UploadTTL: time.Minute, KeepTTL: time.Hour, EntryScope: "test"},
		files:     files, slots: livelimits.New(1), bodyLimit: 1 << 20,
	}
	entry := httptest.NewServer(server.routes())
	t.Cleanup(entry.Close)
	token := compatToken
	client := &compat.Client{BaseURL: entry.URL, Token: &token, HTTP: &http.Client{Timeout: 12 * time.Second}}
	return durableHTTPFixture{client: client, store: store, files: files, admin: admin, schema: schema, uploadSlots: server.durable.slots, server: server}
}

// Exercise the normal HTTP path with a live PostgreSQL transaction that never
// releases the lock on its own. A client deadline bounds a failing regression.
func TestDurableDatabaseLockReleasesUploadSlot(t *testing.T) {
	f := newDurableHTTPFixture(t)
	ctx := t.Context()
	admin, schema, client := f.admin, f.schema, f.client
	// Let the bounded 30-second commit deadline produce the HTTP response.
	client.HTTP.Timeout = 40 * time.Second
	zip := compat.MetadataZip("registry.example.test/compat/app:tag")
	lock, err := admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	if _, err := lock.Exec(ctx, "LOCK TABLE "+schema+".builds IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	// Queue reads and upload reservations proceed. Only the INSERT of the
	// accepted build is blocked by the test transaction.
	resp, body, msg := compat.CreateBuild(client, zip, nil)
	if msg != "" || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("locked commit: %s %s", msg, body)
	}
	var failed int
	err = lock.QueryRow(ctx, "SELECT count(*) FROM "+schema+".uploads WHERE state='reaping'").Scan(&failed)
	if err != nil || failed != 1 || f.uploadSlots.Used() != 0 {
		t.Fatalf("failed reservations=%d occupied uploads=%d err=%v", failed, f.uploadSlots.Used(), err)
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	resp, body, msg = compat.CreateBuild(client, zip, nil)
	if msg != "" || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("next POST after unlocking: %s %s", msg, body)
	}

	// Once a sync submission commits it releases the input slot and polls
	// its result. Block that read and its disconnect cleanup with a DDL lock.
	waitResult := make(chan error, 1)
	go func() {
		response, body, message := compat.CreateBuild(client, zip, map[string]string{"sync": "true"})
		if message != "" || response.StatusCode != http.StatusServiceUnavailable {
			waitResult <- fmt.Errorf("locked sync read: %s %s", message, body)
			return
		}
		waitResult <- nil
	}()
	registered, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for {
		var exists bool
		if err := admin.QueryRow(registered, "SELECT EXISTS (SELECT 1 FROM "+schema+".builds WHERE sync_wait_token IS NOT NULL)").Scan(&exists); err != nil {
			t.Fatal(err)
		}
		if exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	readLock, err := admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer readLock.Rollback(ctx)
	if _, err := readLock.Exec(ctx, "LOCK TABLE "+schema+".builds IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	if err := <-waitResult; err != nil {
		t.Fatal(err)
	}
}

// A successful commit with a lost ACK must not cause a second object or log index.
type lostAppendAck struct {
	executorLogStore
	lost bool
}

func (s *lostAppendAck) AppendExecutionLog(ctx context.Context, l *durable.ExecutionLease, seq int64, ref durable.FileRef) error {
	if err := s.executorLogStore.AppendExecutionLog(ctx, l, seq, ref); err != nil {
		return err
	}
	if !s.lost {
		s.lost = true
		return context.DeadlineExceeded
	}
	return nil
}

func TestDurableHTTPLogsCatchUpAfterTerminal(t *testing.T) {
	f := newDurableHTTPFixture(t)
	ctx := t.Context()
	resp, body, msg := compat.CreateBuild(f.client, compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\n"}), map[string]string{"image": "registry.example.test/compat/async:one", "image_type": "both", "push": "false", "retry": "0"})
	if msg != "" || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit: %v %s %s", resp, msg, body)
	}
	task, msg := compat.DecodeJSON(body)
	if msg != "" {
		t.Fatal(msg)
	}
	id := task["id"].(string)
	pool := durable.ExecutorPool{Name: "pool", Limit: 1, Workers: []durable.ExecutorWorker{{UID: "w", Node: "n", Addr: "tcp://worker:1234", WorkerLimit: 1, NodeLimit: 1}}}
	if err := f.store.RegisterExecutorPool(ctx, pool); err != nil {
		t.Fatal(err)
	}
	lease, err := f.store.ClaimExecution(ctx, "test", id, "owner", "pool", []string{"w"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	logStore, err := f.store.OpenDedicatedPool(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(logStore.Close)
	ack := &lostAppendAck{executorLogStore: logStore}
	gate := &blockedLogStore{executorLogStore: ack, writing: make(chan struct{}), release: make(chan struct{}), result: make(chan bool, 1)}
	x, _, _, _ := newAttemptFixture(t)
	x.store, x.files, x.logs.store = f.store, f.files, gate
	x.cfg.Executor.ttl = time.Minute
	x.runner = &noisyRunner{x.runner.(*attemptTestRunner), gate.writing, false}
	done := make(chan error, 1)
	go func() { done <- x.execute(ctx, lease, func() {}) }()
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("build waited for log storage")
	}
	rec, err := f.store.GetBuild(ctx, "test", id)
	if err != nil || rec.State != "succeeded" {
		t.Fatalf("build %v %v", rec, err)
	}
	logPath := "/v1/builds/" + id + "/logs"
	f.server.cfg.MaxLogBytes = 32
	resp, _, msg = compat.Do(f.client, http.MethodGet, logPath+"?tail_bytes=64", nil, nil)
	if msg != "" || resp.StatusCode != 400 {
		t.Fatalf("configured cap ignored: %v %s", resp, msg)
	}
	f.server.cfg.MaxLogBytes = defaultMaxLogBytes
	check := func(path, wantStatus, wantBody string) {
		t.Helper()
		resp, body, msg := compat.Do(f.client, http.MethodGet, path, nil, nil)
		if msg != "" || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Buildkit-Log-Status") != wantStatus || string(body) != wantBody {
			t.Fatalf("GET logs: http=%v msg=%s len=%d status wanted=%s", resp, msg, len(body), wantStatus)
		}
	}
	check(logPath, "partial", "")
	release()
	select {
	case complete := <-gate.result:
		if !complete {
			t.Fatal("async log drain failed")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("logs did not catch up")
	}
	oneStage := strings.Repeat("x", executorLogChunk*2) + "fake build complete\n"
	check(logPath, "complete", oneStage+oneStage)
	check(logPath+"?tail_bytes=6", "complete", "plete\n")
	if !ack.lost {
		t.Fatal("lost-ACK path not exercised")
	}
}

func TestReapDurableDrainsFullBatchesAndBacksOffWhenIdle(t *testing.T) {
	durableDiagnostics() // Keep the process-wide log worker outside the synctest bubble.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls atomic.Int32
		go reapDurable(ctx, "test", func(context.Context) (string, error) {
			n := calls.Add(1)
			if n == 1 {
				return "bad-shard", durable.ErrGCObjectDeferred
			}
			if n > 130 {
				return "", nil
			}
			return "expired", nil
		})
		synctest.Wait()
		time.Sleep(time.Minute)
		synctest.Wait()
		if n := calls.Load(); n != 64 {
			t.Fatalf("first batch called cleanup %d times", n)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if n := calls.Load(); n != 131 {
			t.Fatalf("backlog cleanup calls = %d, want 130 files and one empty result", n)
		}
		time.Sleep(59 * time.Second)
		synctest.Wait()
		if n := calls.Load(); n != 131 {
			t.Fatalf("idle cleanup ran early: %d calls", n)
		}
	})
}

func TestUnlimitedIntakeDoesNotWaitForWorkerCapacityLock(t *testing.T) {
	f := newDurableHTTPFixture(t)
	ctx := t.Context()
	worker := durable.ExecutorWorker{UID: "worker", Node: "node", Addr: "tcp://127.0.0.1:9094", WorkerLimit: 1, NodeLimit: 1}
	if err := f.store.RegisterExecutorPool(ctx, durable.ExecutorPool{Name: "pool", Limit: 1, Workers: []durable.ExecutorWorker{worker}}); err != nil {
		t.Fatal(err)
	}
	// The session holds the intake lock throughout. Only the worker lock is
	// released by the rollback below.
	if _, err := f.admin.Exec(ctx, "SELECT pg_advisory_lock(1204437221,2)"); err != nil {
		t.Fatal(err)
	}
	defer f.admin.Exec(context.Background(), "SELECT pg_advisory_unlock(1204437221,2)")
	tx, err := f.admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(1204437221,3)"); err != nil {
		t.Fatal(err)
	}
	f.client.HTTP.Timeout = 3 * time.Second
	resp, body, msg := compat.CreateBuild(f.client, compat.MetadataZip("registry.example.test/job:one"), map[string]string{"push": "false"})
	var task buildTaskView
	if msg != "" || resp.StatusCode != http.StatusAccepted || json.Unmarshal(body, &task) != nil || task.ID == "" {
		t.Fatalf("expected durable acceptance while both locks are held: %s %s", msg, body)
	}
	claim := func(ctx context.Context) error {
		_, err := f.store.ClaimExecution(ctx, "test", task.ID, "executor", "pool", []string{worker.UID}, time.Minute)
		return err
	}
	blocked, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := claim(blocked); err == nil || blocked.Err() != context.DeadlineExceeded {
		t.Fatalf("expected claim to wait for the worker lock, got %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := claim(ctx); err != nil {
		t.Fatalf("claim after releasing just the worker lock: %v", err)
	}
}

func TestSaturatedEntryKeepsHealthAndBuildLookupAvailable(t *testing.T) {
	f := newDurableHTTPFixture(t)
	resp, body, msg := compat.CreateBuild(f.client, compat.MetadataZip("registry.example.test/job:one"), map[string]string{"push": "false"})
	var task buildTaskView
	if msg != "" || resp.StatusCode != http.StatusAccepted || json.Unmarshal(body, &task) != nil || task.ID == "" {
		t.Fatalf("create: %s %s", msg, body)
	}
	f.uploadSlots.Try()
	defer func() { f.uploadSlots.Release() }()
	for path, want := range map[string]int{
		"/healthz": 200, "/v1/intake-ready": 503, "/v1/builds/" + task.ID: 200,
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, f.client.BaseURL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+compatToken)
		res, err := f.client.HTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != want {
			t.Errorf("%s returned %d, want %d", path, res.StatusCode, want)
		}
	}
}

func TestDurablePushAdmissionWithoutExecutors(t *testing.T) {
	f := newDurableHTTPFixture(t)
	zip := compat.MetadataZip("registry.example.test/compat:one")
	f.server.cfg.Executor.repository = ""
	for _, fields := range []map[string]string{nil, {"push": "true"}} {
		resp, _, _ := compat.CreateBuild(f.client, zip, fields)
		if resp.StatusCode != 400 {
			t.Fatalf("disabled push: %d", resp.StatusCode)
		}
	}
	for _, push := range []string{"false", "true"} {
		if push == "true" {
			f.server.cfg.Executor.repository = "registry.example.test/compat"
		}
		resp, _, _ := compat.CreateBuild(f.client, zip, map[string]string{"push": push})
		if resp.StatusCode != 202 {
			t.Fatalf("push=%s: %d", push, resp.StatusCode)
		}
	}
}

func TestDurableLogTailDefaultAndExplicitLimit(t *testing.T) {
	f := newDurableHTTPFixture(t)
	f.server.cfg.MaxLogBytes = 32 << 20
	resp, body, msg := compat.CreateBuild(f.client, compat.MetadataZip("registry.example.test/compat/app:logs"), nil)
	if msg != "" || resp.StatusCode != 202 {
		t.Fatal(msg, string(body))
	}
	var rec buildTaskView
	if err := json.Unmarshal(body, &rec); err != nil {
		t.Fatal(err)
	}
	for query, want := range map[string]int{"": 200, "?tail_bytes=16777217": 400} {
		req, err := http.NewRequestWithContext(t.Context(), "GET", f.client.BaseURL+"/v1/builds/"+rec.ID+"/logs"+query, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+compatToken)
		got, err := f.client.HTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		got.Body.Close()
		if got.StatusCode != want {
			t.Errorf("%s: got %d want %d", query, got.StatusCode, want)
		}
	}
}

func TestDurableStatusWhileOnlyWriteConnectionBlocked(t *testing.T) {
	f := durableHTTPFixtureWithPool(t, 1)
	zip := compat.MetadataZip("registry.example.test/compat/app:status")
	resp, body, msg := compat.CreateBuild(f.client, zip, nil)
	var built buildTaskView
	if msg != "" || resp.StatusCode != 202 || json.Unmarshal(body, &built) != nil {
		t.Fatal(msg, string(body))
	}
	tx, err := f.admin.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context())
	if _, err := tx.Exec(t.Context(), "LOCK TABLE "+f.schema+".builds IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		r, b, m := compat.CreateBuild(f.client, zip, nil)
		if m != "" || r.StatusCode != 202 {
			done <- fmt.Errorf("blocked submit: %s %s", m, b)
			return
		}
		done <- nil
	}()
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	for {
		var blocked bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_locks WHERE relation=$1::regclass AND NOT granted)", f.schema+".builds").Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	req, err := http.NewRequestWithContext(ctx, "GET", f.client.BaseURL+"/v1/builds/"+built.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+compatToken)
	got, err := f.client.HTTP.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	got.Body.Close()
	if got.StatusCode != 200 {
		t.Fatalf("status lookup returned %d", got.StatusCode)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCommittedGCCadence(t *testing.T) {
	durableDiagnostics() // Keep the process-wide log worker outside the synctest bubble.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		wake := make(chan struct{}, 1)
		var calls atomic.Int32
		go reapCommitted(ctx, wake, func(context.Context) (int, error) {
			switch calls.Add(1) {
			case 1:
				return 128, durable.ErrGCObjectDeferred
			case 2:
				return 128, nil
			default:
				return 0, nil
			}
		})
		check := func(elapsed time.Duration, want int32) {
			t.Helper()
			time.Sleep(elapsed)
			synctest.Wait()
			if got := calls.Load(); got != want {
				t.Fatalf("after %v: got %d batches, want %d", elapsed, got, want)
			}
		}
		check(59*time.Second, 0)
		check(time.Second, 1)
		wake <- struct{}{}
		check(249*time.Millisecond, 1)
		check(time.Millisecond, 2)
		check(250*time.Millisecond, 3)
		check(59*time.Second, 3)
		wake <- struct{}{}
		check(0, 4)
		check(time.Minute, 5)
	})
}
