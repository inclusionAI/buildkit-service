package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"buildctl-batch/compat"
	"buildctl-batch/internal/durable"
)

func TestRunFlagsBeforeConditionalAreNotHeredocs(t *testing.T) {
	testRunPassThrough(t, "FROM alpine\nRUN --mount=type=cache,target=/cache if true; then echo '<<'; fi\n")
}

func TestRunShiftWithPythonShell(t *testing.T) {
	testRunPassThrough(t, "FROM python:3.12-alpine\nSHELL [\"python3\", \"-c\"]\nRUN print(1<<3)\n")
}

func testRunPassThrough(t *testing.T, source string) {
	t.Helper()
	const target = "registry.example.com/team/test:v1"
	files := map[string]string{"Dockerfile": source}
	t.Run("standalone", func(t *testing.T) {
		runner := &fakeRunner{}
		server := newTestServer(t, "", runner)
		body, contentType := multipartZipRequest(t, map[string]string{"image": target}, files)
		req := httptest.NewRequest(http.MethodPost, "/v1/builds?sync=true", body)
		req.Header.Set("Content-Type", contentType)
		rec := httptest.NewRecorder()
		server.routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || len(runner.dockerfiles) != 1 || runner.dockerfiles[0] != source {
			t.Fatalf("expected unchanged Dockerfile, got %d: %s, files=%q", rec.Code, rec.Body.String(), runner.dockerfiles)
		}
	})
	t.Run("durable", func(t *testing.T) {
		data := compat.ZipBytes(files)
		if _, err := inspectDurableArchive(bytes.NewReader(data), int64(len(data)), target, 1<<20); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCreateBuildRejectsChainedHeredocBeforeScheduling(t *testing.T) {
	runner := &fakeRunner{}
	server := newTestServer(t, "", runner)
	body, contentType := multipartZipRequest(t, map[string]string{"image": "example.com/ns/repo:tag"}, map[string]string{
		"Dockerfile": "FROM alpine\nRUN mkdir -p /opt/demo && \\\n cat > /opt/demo/app.conf << 'EOF'\nlisten_port=5140\nEOF\n",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/builds", body)
	req.Header.Set("Content-Type", contentType)
	rec := httptest.NewRecorder()
	server.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "Dockerfile line 2:") || !strings.Contains(rec.Body.String(), "standalone RUN cat") {
		t.Fatalf("expected actionable 400 at submit time, got %d: %s", rec.Code, rec.Body.String())
	}
	runner.mu.Lock()
	defer runner.mu.Unlock()
	if len(runner.requests) != 0 {
		t.Fatal("invalid Dockerfile reached the build runner")
	}
	entries, err := os.ReadDir(server.cfg.WorkDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("rejected upload was not cleaned up: %v, %v", entries, err)
	}
}

func TestDurableHeredocAdmissionAndExecution(t *testing.T) {
	const target = "registry.example.com/team/test:v1"
	const limit = 1 << 20
	bad := compat.ZipBytes(map[string]string{"Dockerfile": "FROM scratch\nRUN true && cat > /f <<'EOF'\nhello\nEOF\n"})
	_, err := inspectDurableArchive(bytes.NewReader(bad), int64(len(bad)), target, limit)
	var input *submitInputError
	if !errors.As(err, &input) || input.status != http.StatusBadRequest || !strings.Contains(err.Error(), "Dockerfile line 2:") {
		t.Fatalf("want HTTP 400 with original line number, got %v", err)
	}

	const original = "FROM scratch\nrun cat > /f <<'EOF'\nhello\nEOF\n"
	archive := compat.ZipBytes(map[string]string{"Dockerfile": original})
	ref := durable.FileRef{StoreID: "a", Key: "input", Bytes: int64(len(archive)), SHA256: fmt.Sprintf("%x", sha256.Sum256(archive))}
	if got, err := inspectDurableArchive(bytes.NewReader(archive), ref.Bytes, target, limit); err != nil || got != target {
		t.Fatalf("durable admission: image=%q err=%v", got, err)
	}
	root := t.TempDir()
	spool, err := openExecutorSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	item, err := prepareExecutorInput(t.Context(), fixtureInputStore{archive: archive}, ref, root, &diskBudget{}, limit)
	if err != nil {
		t.Fatal(err)
	}
	defer item.cleanup()
	data, err := os.ReadFile(filepath.Join(item.contextDir, "Dockerfile"))
	if err != nil || string(data) != "FROM scratch\nCOPY <<'EOF' /f\nhello\nEOF\n" {
		t.Fatalf("executor rewrite: %q err=%v", data, err)
	}
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "Dockerfile"), []byte(original), 0644); err != nil {
		t.Fatal(err)
	}
	digest, err := sourceContextContentHash(src)
	if err != nil || item.originalDigest != digest {
		t.Fatalf("routing digest must represent the original source: got %q, want %q, err=%v", item.originalDigest, digest, err)
	}
}
