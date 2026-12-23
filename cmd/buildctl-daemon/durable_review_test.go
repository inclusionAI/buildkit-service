package main

import (
	"buildctl-batch/internal/livelimits"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"buildctl-batch/compat"
	"buildctl-batch/internal/durable"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestPGTargetPreflightFailureLeavesTagAvailable(t *testing.T) {
	for _, kind := range []string{"head503", "row-lock"} {
		t.Run(kind, func(t *testing.T) { testPGTargetPreflight(t, kind) })
	}
}
func testPGTargetPreflight(t *testing.T, kind string) {
	f := newDurableHTTPFixture(t)
	ctx := t.Context()
	const raw = `{"schemaVersion":2}`
	hash := digest.FromString(raw).String()
	var heads, puts atomic.Int32
	var recovered atomic.Bool
	unlock := make(chan func(), 1)
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tag := path.Base(r.URL.Path)
		if r.Method == http.MethodPut {
			puts.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Docker-Content-Digest", hash)
			w.WriteHeader(201)
			return
		}
		result := hash
		if tag == "out-one" && puts.Load() == 0 {
			if r.Method == http.MethodHead && heads.Add(1) > 1 && !recovered.Load() {
				if kind == "head503" {
					w.WriteHeader(503)
					return
				}
				if heads.Load() == 2 {
					tx, err := f.admin.Begin(ctx)
					if err == nil {
						_, err = tx.Exec(ctx, "SELECT id FROM "+f.schema+".builds FOR UPDATE")
					}
					if err != nil {
						t.Error(err)
						w.WriteHeader(500)
						return
					}
					unlock <- func() { _ = tx.Rollback(ctx) }
				}
			}
			result = digest.FromString("previous").String()
		}
		w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
		w.Header().Set("Docker-Content-Digest", result)
		w.Header().Set("Content-Length", fmt.Sprint(len(raw)))
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, raw)
		}
	}))
	defer reg.Close()
	host := strings.TrimPrefix(reg.URL, "http://")
	repo := host + "/test/image"
	f.store.EnablePushExecution()
	f.server.cfg.Executor.repository = repo
	pool := durable.ExecutorPool{Name: "p", Limit: 1, Workers: []durable.ExecutorWorker{{UID: "w", Node: "n", Addr: "tcp://local:1234", NodeLimit: 1, WorkerLimit: 1}}}
	if err := f.store.RegisterExecutorPool(ctx, pool); err != nil {
		t.Fatal(err)
	}
	x := &buildExecutor{cfg: config{Executor: executorConfig{repository: repo, tagPrefix: "out-"}}, store: f.store, publication: newTestRegistryImageChecker(host, time.Second, t.TempDir()), publicationSlots: livelimits.New(1)}
	for i := 0; i < 2; i++ {
		rsp, body, msg := compat.CreateBuild(f.client, compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\n"}), map[string]string{"image": repo + ":out-one", "image_type": "oci", "push": "true"})
		if msg != "" || rsp.StatusCode != 202 {
			t.Fatalf("submit: %s %s", msg, body)
		}
		var b buildTaskView
		if err := json.Unmarshal(body, &b); err != nil {
			t.Fatal(err)
		}
		l, err := f.store.ClaimExecution(ctx, "test", b.ID, "exec", "p", []string{"w"}, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err = f.store.StartSolve(ctx, l, "oci"); err != nil {
			t.Fatal(err)
		}
		if err = f.store.SealOutput(ctx, l, durable.Publication{Stage: "oci", Source: repo + ":attempt", Target: repo + ":out-one", Digest: hash}); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			x.publication.timeout = 250 * time.Millisecond
			operation, stop := context.WithTimeout(ctx, 2*time.Second)
			started := time.Now()
			err = x.publishExecution(operation, l)
			stop()
			if kind == "row-lock" {
				select {
				case release := <-unlock:
					release()
				default:
					t.Fatal("did not acquire test lock")
				}
				if time.Since(started) > 1500*time.Millisecond {
					t.Fatal("authorization exceeded registry timeout")
				}
			}
			if err == nil || puts.Load() != 0 {
				t.Fatalf("expected pre-PUT error: %v, puts %d", err, puts.Load())
			}
			var phase string
			if err = f.admin.QueryRow(ctx, "select phase from "+f.schema+".execution_outputs where build_id=$1", b.ID).Scan(&phase); err != nil || phase == "sending" {
				t.Fatalf("phase %q err %v", phase, err)
			}
			recovered.Store(true)
		}
		if err = x.publishExecution(ctx, l); err != nil {
			t.Fatal(err)
		}
		got, err := f.store.GetBuild(ctx, "test", b.ID)
		if err != nil || got.State != "succeeded" {
			t.Fatalf("build %d: %v %v", i, got, err)
		}
	}
}

func TestSynchronousHTTPZeroRetention(t *testing.T) {
	f := newDurableHTTPFixture(t)
	f.server.durable.admission.KeepTTL = 0
	done := make(chan error, 1)
	go func() {
		resp, body, msg := compat.CreateBuild(f.client, compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\n"}), map[string]string{"sync": "true", "push": "false", "image_type": "oci", "image": "registry.example.test/compat/sync:one"})
		var view buildTaskView
		if msg != "" || resp.StatusCode != 200 || json.Unmarshal(body, &view) != nil || view.Status != "succeeded" {
			done <- fmt.Errorf("sync response: %s %s", msg, body)
			return
		}
		done <- nil
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	pool := durable.ExecutorPool{Name: "p", Limit: 1, Workers: []durable.ExecutorWorker{{UID: "w", Node: "n", Addr: "tcp://local:1234", NodeLimit: 1, WorkerLimit: 1}}}
	if err := f.store.RegisterExecutorPool(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var id string
	for id == "" {
		select {
		case err := <-done:
			t.Fatalf("sync returned before completion: %v", err)
		default:
		}
		if err := f.admin.QueryRow(ctx, "select coalesce(max(id),'') from "+f.schema+".builds where state='queued' and sync_wait_token is not null").Scan(&id); err != nil {
			t.Fatal(err)
		}
		if id == "" {
			time.Sleep(10 * time.Millisecond)
		}
	}
	lease, err := f.store.ClaimExecution(ctx, "test", id, "exec", "p", []string{"w"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.store.StartSolve(ctx, lease, "oci"); err != nil {
		t.Fatal(err)
	}
	if err = f.store.FinishExecution(ctx, lease, durable.ExecutionSucceeded, "", 0); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestDurableQueryOverridesMultipart(t *testing.T) {
	f := newDurableHTTPFixture(t)
	const image = "registry.example.test/ns:query"
	method, body, h := compat.CreateBuildRequest(compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\n"}), map[string]string{"push": "true", "sync": "true", "image": "registry.example.test/ns:form"}, nil)
	legacy := httptest.NewServer(newTestServer(t, compatToken, &fakeRunner{}).routes())
	defer legacy.Close()
	for _, client := range []*compat.Client{f.client, {BaseURL: legacy.URL, Token: f.client.Token, HTTP: f.client.HTTP}} {
		resp, raw, msg := compat.Do(client, method, "/v1/builds?push=false&sync=false&image="+image, bytes.NewReader(body), h)
		var b buildTaskView
		if msg != "" || resp.StatusCode != 202 || json.Unmarshal(raw, &b) != nil || b.Image != image || b.RoutedTarget != image || b.Push {
			t.Fatalf("response: %s %s", msg, raw)
		}
		resp, raw, msg = compat.Do(client, method, "/v1/builds?push=false&sync=false&image=", bytes.NewReader(body), h)
		if msg != "" || resp.StatusCode != 400 {
			t.Fatalf("empty query image: %s %s", msg, raw)
		}
	}
}

func TestGatewayExportFailureReturnedByGET(t *testing.T) {
	f := newDurableHTTPFixture(t)
	f.server.cfg.Executor.repository = "registry.example.test/ns"
	f.store.EnablePushExecution()
	ctx := t.Context()
	pool := durable.ExecutorPool{Name: "p", Limit: 1, Workers: []durable.ExecutorWorker{{UID: "w", Node: "n", Addr: "tcp://local:1234", NodeLimit: 1, WorkerLimit: 1}}}
	if err := f.store.RegisterExecutorPool(ctx, pool); err != nil {
		t.Fatal(err)
	}
	resp, raw, msg := compat.CreateBuild(f.client, compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\n"}), map[string]string{"image": "registry.example.test/ns:test", "push": "true", "retry": "0", "image_type": "oci"})
	var b buildTaskView
	if msg != "" || resp.StatusCode != 202 || json.Unmarshal(raw, &b) != nil {
		t.Fatalf("submit: %s %s", msg, raw)
	}
	l, err := f.store.ClaimExecution(ctx, "test", b.ID, "exec", "p", []string{"w"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.store.StartSolve(ctx, l, "oci"); err != nil {
		t.Fatal(err)
	}
	if err = f.store.RecordExportFailure(ctx, l, "oci", "worker-fingerprint", durable.ExportRegistryGateway, nil); err != nil {
		t.Fatal(err)
	}
	pick, err := f.store.ExpiredPush(ctx, "test")
	if err != nil {
		t.Fatal(err)
	}
	if err = f.store.RecoverMissingPush(ctx, pick, false); err != nil {
		t.Fatal(err)
	}

	resp, raw, msg = compat.Do(f.client, "GET", "/v1/builds/"+b.ID, nil, nil)
	if msg != "" || resp.StatusCode != 200 || json.Unmarshal(raw, &b) != nil || b.ErrorCode != "acr_http_502" || b.ErrorPhase != "push" || !b.RegistryError {
		t.Fatalf("query: %s %s", msg, raw)
	}
}

func TestPresentOversizedFinalTagNeverPromoted(t *testing.T) {
	var puts atomic.Int32
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			puts.Add(1)
		}
		w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
		w.Header().Set("Content-Length", "8388608")
		w.Header().Set("Docker-Content-Digest", digest.FromString("already exists").String())
	}))
	defer reg.Close()
	host := strings.TrimPrefix(reg.URL, "http://")
	repo := host + "/test/image"
	x := buildExecutor{cfg: config{Executor: executorConfig{repository: repo, tagPrefix: "out-"}}, publication: newTestRegistryImageChecker(host, time.Second, t.TempDir())}
	ok, err := x.publishOutput(t.Context(), durable.Publication{Source: repo + ":attempt", Target: repo + ":out-one", Phase: "sending", Digest: digest.FromString("new").String()})
	if ok || err == nil || !strings.Contains(err.Error(), "HTTP 200") || puts.Load() != 0 {
		t.Fatalf("published=%v err=%v PUTs=%d", ok, err, puts.Load())
	}
}

// The entire expired prefix must be cleared in one background claim, leaving
// time for a read-only registry check while the caller still sees a live build.
func TestRecoveryChecksSendingTagAfterExpiredPrefix(t *testing.T) {
	f := newDurableHTTPFixture(t)
	ctx := t.Context()
	hash := digest.FromString("published").String()
	var heads, puts atomic.Int32
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			heads.Add(1)
		case http.MethodPut:
			puts.Add(1)
		}
		w.Header().Set("Docker-Content-Digest", hash)
		w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
		w.Header().Set("Content-Length", "2")
	}))
	defer reg.Close()
	host := strings.TrimPrefix(reg.URL, "http://")
	repo := host + "/test/image"
	f.server.cfg.Executor.repository = repo
	f.store.EnablePushExecution()
	pool := durable.ExecutorPool{Name: "p", Limit: 1, Workers: []durable.ExecutorWorker{{UID: "w", Node: "n", Addr: "tcp://local:1234", NodeLimit: 1, WorkerLimit: 1}}}
	if err := f.store.RegisterExecutorPool(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var last string
	for i := range 5 {
		target := fmt.Sprintf("%s:out-%d", repo, i)
		r, raw, msg := compat.CreateBuild(f.client, compat.RoundtripZip(), map[string]string{"image": target, "image_type": "oci", "push": "true"})
		var b buildTaskView
		if msg != "" || r.StatusCode != 202 || json.Unmarshal(raw, &b) != nil {
			t.Fatal(msg, string(raw))
		}
		l, err := f.store.ClaimExecution(ctx, "test", b.ID, "owner", "p", []string{"w"}, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err = f.store.StartSolve(ctx, l, "oci"); err != nil {
			t.Fatal(err)
		}
		if err = f.store.SealOutput(ctx, l, durable.Publication{Stage: "oci", Source: repo + ":attempt", Target: target, Digest: hash}); err != nil {
			t.Fatal(err)
		}
		last = b.ID
		if i < 4 {
			_, err = f.admin.Exec(ctx, "UPDATE "+f.schema+".builds SET deadline_at=now()-interval '1 minute',next_run_at=now()-interval '1 minute' WHERE id=$1", b.ID)
		} else {
			_, err = f.admin.Exec(ctx, "UPDATE "+f.schema+".execution_outputs SET phase='sending' WHERE build_id=$1", b.ID)
			if err == nil {
				_, err = f.admin.Exec(ctx, "UPDATE "+f.schema+".builds SET deadline_at=now()-interval '40 seconds',next_run_at=now() WHERE id=$1", b.ID)
			}
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	p, err := f.store.NextPublication(ctx, "test")
	if err != nil || !p.ReconcileOnly || p.ID != last {
		t.Fatalf("claim=%+v err=%v", p, err)
	}
	x := buildExecutor{cfg: config{Executor: executorConfig{repository: repo, tagPrefix: "out-"}}, store: f.store, publication: newTestRegistryImageChecker(host, time.Second, t.TempDir())}
	ok, err := x.publishOutput(ctx, p)
	if err != nil || !ok || heads.Load() == 0 || puts.Load() != 0 {
		t.Fatalf("verified=%v err=%v heads=%d puts=%d", ok, err, heads.Load(), puts.Load())
	}
	r, raw, msg := compat.Do(f.client, "GET", "/v1/builds/"+last, nil, nil)
	var b buildTaskView
	if msg != "" || r.StatusCode != 200 || json.Unmarshal(raw, &b) != nil || b.Status != "succeeded" {
		t.Fatal(msg, string(raw))
	}
}

func TestSyncWaitReadCannotMaskFailedRenewal(t *testing.T) {
	for _, behavior := range []string{"RAISE EXCEPTION 'renewal failed';", "RETURN NULL;"} {
		t.Run(behavior, func(t *testing.T) {
			f := newDurableHTTPFixture(t)
			f.server.cfg.DurableSyncWaitTTL = 1800 * time.Millisecond
			_, err := f.admin.Exec(t.Context(), fmt.Sprintf(`CREATE FUNCTION %[1]s.fail_renew() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN %[2]s END; $$;
    CREATE TRIGGER fail_renew BEFORE UPDATE OF sync_wait_expires_at ON %[1]s.builds
    FOR EACH ROW WHEN (OLD.sync_wait_token IS NOT NULL AND NEW.sync_wait_expires_at IS NOT NULL)
    EXECUTE FUNCTION %[1]s.fail_renew()`, f.schema, behavior))
			if err != nil {
				t.Fatal(err)
			}
			resp, body, msg := compat.CreateBuild(f.client, compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\n"}), map[string]string{"sync": "true", "push": "false", "image_type": "oci", "image": "registry.example.test/compat/sync:one"})
			if resp == nil || resp.StatusCode != 503 {
				t.Fatalf("want 503: %v %s %s", resp, body, msg)
			}
			var canceled int
			if err := f.admin.QueryRow(t.Context(), "SELECT count(*) FROM "+f.schema+".builds WHERE state='canceled'").Scan(&canceled); err != nil || canceled != 1 {
				t.Fatal(canceled, err)
			}
		})
	}
}

func TestLogStreamsFollowExecutionLimit(t *testing.T) {
	x := &buildExecutor{executionSlots: livelimits.New(32), logs: newExecutorLogs(32, &attemptTestStore{})}
	defer x.logs.shutdown()
	x.resizeExecution(64)
	for range 64 {
		stream := x.logs.start(nil, &durable.ExecutionLease{})
		defer stream.close()
		if stream.records == nil {
			t.Fatal("missing stream after growth")
		}
	}
	x.resizeExecution(32)
	if x.logs.streams.Used() != 64 || !x.logs.streams.Full() {
		t.Fatal("shrink did not retain active streams")
	}
}
