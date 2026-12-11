package builddaemon

import (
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

	"github.com/inclusionAI/buildkit-service/internal/durable"
	"github.com/inclusionAI/buildkit-service/internal/testcompat"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestPGTargetHeadFailureLeavesTagAvailable(t *testing.T) {
	f := newDurableHTTPFixture(t)
	ctx := t.Context()
	const raw = `{"schemaVersion":2}`
	hash := digest.FromString(raw).String()
	var heads, puts atomic.Int32
	var recovered atomic.Bool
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
				w.WriteHeader(503)
				return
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
	x := &buildExecutor{cfg: Config{Executor: executorConfig{repository: repo, tagPrefix: "out-"}}, store: f.store, publication: newTestRegistryImageChecker(t, host, time.Second, ""), publicationSlots: make(chan struct{}, 1)}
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
			if err = x.publishExecution(ctx, l); err == nil || puts.Load() != 0 {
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
