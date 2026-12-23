package main

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestUploadBudgetAtHTTPBoundary(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		s := newTestServer(t, "", &fakeRunner{})
		s.cfg.InputBudget = 64
		body, ct := multipartZipRequest(t, map[string]string{"image": "example.com/ns/repo:tag"}, map[string]string{"Dockerfile": "FROM scratch"})
		req := httptest.NewRequest(http.MethodPost, "/v1/builds", body)
		req.Header.Set("Content-Type", ct)
		if chunked {
			req.ContentLength = -1
		}
		rec := httptest.NewRecorder()
		s.routes().ServeHTTP(rec, req)
		if rec.Code != 413 || s.disk.held != 0 || len(s.store.list()) != 0 {
			t.Fatalf("chunked=%t response=%d %s held=%d", chunked, rec.Code, rec.Body.String(), s.disk.held)
		}
	}
}
func TestExpandedBudgetRejectsBeforeQueue(t *testing.T) {
	s := newTestServer(t, "", &fakeRunner{})
	s.cfg.InputBudget = 64 << 10
	body, ct := multipartZipRequest(t, map[string]string{"image": "example.com/ns/repo:tag"}, map[string]string{"Dockerfile": "FROM scratch", "model": strings.Repeat("x", 256<<10)})
	req := httptest.NewRequest(http.MethodPost, "/v1/builds", body)
	req.Header.Set("Content-Type", ct)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	if rec.Code != 413 || s.disk.held != 0 {
		t.Fatalf("response=%d held=%d", rec.Code, s.disk.held)
	}
}
func TestSpoolRecoveryOnlyReclaimsOwnedInputs(t *testing.T) {
	t.Setenv("TMPDIR", os.TempDir())
	root := t.TempDir()
	owned := filepath.Join(root, strings.Repeat("a", 32))
	other := filepath.Join(root, strings.Repeat("b", 32))
	for _, dir := range []string{owned, other} {
		if err := os.MkdirAll(filepath.Join(dir, "context"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(owned, ".buildctl-input"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	lock, err := openInputSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if _, err := openInputSpool(root); err == nil {
		t.Fatal("second daemon acquired work root")
	}
	if _, err := os.Stat(filepath.Join(owned, "context")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(other, "context")); err != nil {
		t.Fatal(err)
	}
}
func TestLargeStoredZipLifecycle(t *testing.T) {
	if os.Getenv("BUILDKIT_TEST_LARGE_INPUT") == "" {
		t.Skip("uses 2 GiB temporary storage")
	}
	root := t.TempDir()
	zpath := filepath.Join(root, "source.zip")
	f, err := os.Create(zpath)
	if err != nil {
		t.Fatal(err)
	}
	w := zip.NewWriter(f)
	entry, err := w.CreateHeader(&zip.FileHeader{Name: "model", Method: zip.Store})
	if err != nil {
		t.Fatal(err)
	}
	block := bytes.Repeat([]byte("x"), 1<<20)
	for range 1024 {
		if _, err := entry.Write(block); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := zip.OpenReader(zpath)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	n, err := archiveCharge(r.File)
	if err != nil || n < 1<<30 {
		t.Fatal(n, err)
	}
	b := &diskBudget{}
	if err := b.reserve(root, 3<<30, n); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(root, "context")
	if err := extractZip(&r.Reader, dest); err != nil {
		t.Fatal(err)
	}
	in := &taskInput{dir: root, budget: b, charge: n}
	in.cleanup()
	in.cleanup()
	if b.held != 0 {
		t.Fatal(b.held)
	}
	if _, err := os.Stat(dest); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

// Available space already excludes extracted bytes. Charge only reservations that have not
// materialized yet.
func TestDiskBudgetMaterializedNotCountedTwice(t *testing.T) {
	b := &diskBudget{}
	root := t.TempDir()
	if err := b.reserve(root, 8<<20, 1<<20); err != nil {
		t.Fatal(err)
	}
	if b.held != 1<<20 || b.materialized != 0 {
		t.Fatalf("held=%d materialized=%d", b.held, b.materialized)
	}
	b.markMaterialized(1 << 20)
	if b.materialized != 1<<20 {
		t.Fatalf("materialized=%d", b.materialized)
	}
	// Extracted bytes are on disk: an unrelated in-flight reservation must not
	// compete with them twice. The invariant stays observable here.
	if err := b.reserve(root, 8<<20, 1<<20); err != nil {
		t.Fatal(err)
	}
	if b.held != 2<<20 {
		t.Fatalf("held=%d", b.held)
	}
	b.releaseMaterialized(1 << 20)
	if b.held != 1<<20 || b.materialized != 0 {
		t.Fatalf("held=%d materialized=%d", b.held, b.materialized)
	}
	// Defensive clamp: a failed extraction releases bytes never marked, and
	// the free-space formula must stay conservative, not turn negative.
	b.releaseMaterialized(4 << 20)
	if b.materialized < 0 {
		t.Fatalf("materialized=%d", b.materialized)
	}
	if err := b.reserve(root, 8<<20, 1<<20); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionPressureDoesNotConsumeAnotherReservation(t *testing.T) {
	s := newTestServer(t, "", &fakeRunner{})
	s.cfg.InputBudget = 64 << 10
	if err := s.disk.reserve(s.cfg.WorkDir, s.cfg.InputBudget, s.cfg.InputBudget); err != nil {
		t.Fatal(err)
	}
	body, ct := multipartZipRequest(t, map[string]string{"image": "example.com/ns/repo:tag"}, map[string]string{"Dockerfile": "FROM scratch"})
	req := httptest.NewRequest(http.MethodPost, "/v1/builds", body)
	req.Header.Set("Content-Type", ct)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	if rec.Code != 503 || rec.Header().Get("Retry-After") == "" || s.disk.held != s.cfg.InputBudget || s.disk.rejected != 1 {
		t.Fatal(rec.Code, s.disk.held, s.disk.rejected)
	}
}

func TestCanceledQueuedTaskReturnsBudgetBeforeDispatch(t *testing.T) {
	root := t.TempDir()
	s := newTaskStore()
	d := &diskBudget{}
	const charge = 8192
	if err := d.reserve(root, charge, charge); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "context"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.add(&buildTask{ID: "q", Status: buildStatusQueued, ctx: ctx, cancel: cancel, inputs: &taskInput{dir: root, budget: d, charge: charge}})
	if _, ok := s.cancel("q"); !ok {
		t.Fatal("missing queued build")
	}
	s.cancel("q")
	if d.held != 0 {
		t.Fatal(d.held)
	}
	if _, err := os.Stat(filepath.Join(root, "context")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}
