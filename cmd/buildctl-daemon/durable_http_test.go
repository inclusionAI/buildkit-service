package main

import (
	"archive/zip"
	"buildctl-batch/internal/livelimits"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/labstack/echo/v4"

	"buildctl-batch/compat"
	"buildctl-batch/internal/durable"
)

func TestDurableQueueLimits(t *testing.T) {
	for _, tc := range []struct {
		builds, bytes int64
		valid         bool
	}{
		{1000, 128 << 30, true},
		{0, 0, true},
		{1, 0, false},
		{0, 1, false},
		{-1, -1, false},
		{-1, 1, false},
		{1, -1, false},
	} {
		if got := validDurableQueueLimits(tc.builds, tc.bytes); got != tc.valid {
			t.Errorf("limits (%d, %d): got %t, want %t", tc.builds, tc.bytes, got, tc.valid)
		}
	}
}

func TestDurableArchiveMetadataAndLimits(t *testing.T) {
	const image = "registry.test/foo:tag"
	for _, tt := range []struct {
		name     string
		files    map[string]string
		override string
		limit    int64
		want     string
		status   int
	}{
		{"nested", map[string]string{"ctx/Dockerfile": "FROM scratch", "ctx/metadata.json": `{"target":"registry.test/foo:tag"}`}, "", 1024, image, 0},
		{"override", map[string]string{"Dockerfile": "FROM scratch", "metadata.json": "invalid"}, image, 1024, image, 0},
		{"missing metadata", map[string]string{"Dockerfile": "FROM scratch"}, "", 1024, "", 400},
		{"expanded size", map[string]string{"Dockerfile": "FROM scratch", "huge": strings.Repeat("a", 9000)}, image, 1024, "", 413},
		{"path", map[string]string{"Dockerfile": "FROM scratch", "../unsafe": "a"}, image, 1024, "", 400},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := compat.ZipBytes(tt.files)
			got, err := inspectDurableArchive(bytes.NewReader(b), int64(len(b)), tt.override, tt.limit)
			if tt.status == 0 {
				if err != nil || got != tt.want {
					t.Fatalf("image=%q error=%v", got, err)
				}
				return
			}
			var input *submitInputError
			if !errors.As(err, &input) || input.status != tt.status {
				t.Fatalf("error=%v, want HTTP %d", err, tt.status)
			}
		})
	}
}
func TestDurableMultipartBothFilePositions(t *testing.T) {
	for _, first := range []bool{true, false} {
		var body bytes.Buffer
		m := multipart.NewWriter(&body)
		if !first {
			if err := m.WriteField("image", "image"); err != nil {
				t.Fatal(err)
			}
		}
		part, err := m.CreateFormFile("file", "source.zip")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := part.Write([]byte("zip bytes")); err != nil {
			t.Fatal(err)
		}
		if first {
			if err := m.WriteField("image", "image"); err != nil {
				t.Fatal(err)
			}
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		f := &durableForm{reader: multipart.NewReader(&body, m.Boundary()), values: make(map[string][]string)}
		file, err := f.nextFile()
		if err != nil || file == nil {
			t.Fatalf("file missing: %v", err)
		}
		data, err := io.ReadAll(file)
		if err != nil || string(data) != "zip bytes" {
			t.Fatalf("file=%q error=%v", data, err)
		}
		more, err := f.nextFile()
		if err != nil || more != nil || f.values["image"][0] != "image" {
			t.Fatalf("trailing fields=%v error=%v", f.values, err)
		}
	}
}

// The ZIP64 entry count is untrusted even if its directory claims just a few bytes.
func TestDurableArchiveRejectsUnboundedZIP64Count(t *testing.T) {
	b := make([]byte, 56+20+22)
	copy(b, "PK\x06\x06")
	binary.LittleEndian.PutUint64(b[32:], 1<<31)
	copy(b[56:], "PK\x06\x07")
	copy(b[76:], "PK\x05\x06")
	binary.LittleEndian.PutUint16(b[86:], 65535)
	err := checkDirectoryBounds(bytes.NewReader(b), int64(len(b)))
	var input *submitInputError
	if !errors.As(err, &input) || input.status != 413 {
		t.Fatalf("got %v", err)
	}
}

// Large opaque payloads must not be copied back from the shard into the HTTP entry.
func TestDurableArchiveInspectReadsOnlyBoundedMetadata(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	d, err := zw.Create("Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(d, "FROM scratch"); err != nil {
		t.Fatal(err)
	}
	file, err := zw.CreateHeader(&zip.FileHeader{Name: "payload", Method: zip.Store})
	if err != nil {
		t.Fatal(err)
	}
	word := bytes.Repeat([]byte("x"), 65536)
	for i := 0; i < 64; i++ {
		if _, err := file.Write(word); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	r := &countArchiveReads{at: bytes.NewReader(buf.Bytes())}
	if _, err := inspectDurableArchive(r, int64(buf.Len()), "test:tag", 16<<20); err != nil {
		t.Fatal(err)
	}
	if r.n > 192<<10 {
		t.Fatalf("read %d bytes for a 4MiB archive", r.n)
	}
}

type countArchiveReads struct {
	at io.ReaderAt
	n  int
}

func (r *countArchiveReads) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.at.ReadAt(p, off)
	r.n += n
	return n, err
}

// A read deadline used to abort a partially consumed HTTP/1 request must
// never poison the next request's context on a reused connection.
func TestDurableRejectedMultipartKeepsNextRequestUsable(t *testing.T) {
	s := newTestServer(t, "", &fakeRunner{})
	s.cfg.DurableUploadTimeout = time.Second
	s.durable = &durableEntry{slots: livelimits.New(1), bodyLimit: 1 << 20}
	e := s.routes()
	e.POST("/test-next", func(c echo.Context) error {
		if _, err := io.Copy(io.Discard, c.Request().Body); err != nil {
			return err
		}
		select {
		case <-c.Request().Context().Done():
			return c.NoContent(503)
		case <-time.After(10 * time.Millisecond):
			return c.NoContent(202)
		}
	})
	h := httptest.NewServer(e)
	defer h.Close()
	client := h.Client()
	for _, typ := range []string{"multipart/form-data; boundary=test", "text/plain"} {
		resp, err := client.Post(h.URL+"/v1/builds", typ, strings.NewReader("--test--\r\n"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 400 || !resp.Close {
			t.Fatalf("rejected request: status=%d close=%v read=%v", resp.StatusCode, resp.Close, err)
		}
		resp, err = client.Post(h.URL+"/test-next", "application/octet-stream", strings.NewReader("ok"))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 202 {
			t.Fatalf("next request status = %d", resp.StatusCode)
		}
	}
}

func TestIntakeAdmissionReasons(t *testing.T) {
	base := t.TempDir()

	free := &buildServer{cfg: config{WorkDir: base}, durable: &durableEntry{slots: livelimits.New(1)}}
	if blocked, reason := free.intakeAdmission(); blocked || reason != "" {
		t.Fatalf("open entry: blocked=%t reason=%q", blocked, reason)
	}

	drainingDir := filepath.Join(base, "drained")
	if err := os.Mkdir(drainingDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(drainingDir, ".draining"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	draining := &buildServer{cfg: config{WorkDir: drainingDir}, durable: &durableEntry{slots: livelimits.New(1)}}
	if blocked, reason := draining.intakeAdmission(); !blocked || reason != "draining" {
		t.Fatalf("draining entry: blocked=%t reason=%q", blocked, reason)
	}

	slots := livelimits.New(1)
	slots.Try()
	full := &buildServer{cfg: config{WorkDir: base}, durable: &durableEntry{slots: slots}}
	if blocked, reason := full.intakeAdmission(); !blocked || reason != "upload-slots" {
		t.Fatalf("slots full: blocked=%t reason=%q", blocked, reason)
	}

	if err := os.WriteFile(filepath.Join(base, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	unreadable := &buildServer{cfg: config{WorkDir: filepath.Join(base, "file", ".draining")}, durable: &durableEntry{slots: livelimits.New(1)}}
	if blocked, reason := unreadable.intakeAdmission(); !blocked || reason != "intake-state-error" {
		t.Fatalf("state error: blocked=%t reason=%q", blocked, reason)
	}
}

func TestDurableViewFillsErrorClassification(t *testing.T) {
	failed := durableView(&durable.BuildRecord{State: "failed", Error: "failed to push: HTTP 502 Bad Gateway from registry.example.test/ns/app"})
	if failed.ErrorCode != "acr_http_502" || failed.ErrorPhase != "push" || !failed.RegistryError {
		t.Fatalf("classification: code=%s phase=%s registry=%v", failed.ErrorCode, failed.ErrorPhase, failed.RegistryError)
	}
	clean := durableView(&durable.BuildRecord{State: "succeeded"})
	if clean.ErrorCode != "" || clean.ErrorPhase != "" || clean.RegistryError {
		t.Fatalf("succeeded view must not carry error fields: %+v", clean)
	}
}

// A draining Pod must release keep-alive clients. Check actual connection reuse because
// net/http consumes the Connection header.
func TestDurableDrainingSubmitClosesConnection(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".draining"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	// The admission gate rejects before any database or storage access, so a
	// store-less server exercises the exact draining response path.
	durable := &buildServer{cfg: config{WorkDir: dir}, durable: &durableEntry{slots: livelimits.New(1)}}
	assertDrainingForcesNewConnection(t, httptest.NewServer(durable.routes()))
	v1 := newTestServer(t, "", &fakeRunner{})
	if err := os.WriteFile(filepath.Join(v1.cfg.WorkDir, ".draining"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	assertDrainingForcesNewConnection(t, httptest.NewServer(v1.routes()))
}

func assertDrainingForcesNewConnection(t *testing.T, h *httptest.Server) {
	t.Helper()
	defer h.Close()
	client := &http.Client{}
	var reused []bool
	for i := 0; i < 2; i++ {
		body, ct := multipartZipRequest(t, map[string]string{"image": "example.com/ns/repo:tag"}, map[string]string{"Dockerfile": "FROM scratch"})
		trace := &httptrace.ClientTrace{GotConn: func(ci httptrace.GotConnInfo) { reused = append(reused, ci.Reused) }}
		req, err := http.NewRequestWithContext(httptrace.WithClientTrace(context.Background(), trace), http.MethodPost, h.URL+"/v1/builds", body)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", ct)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status=%d", resp.StatusCode)
		}
	}
	if len(reused) != 2 || reused[0] {
		t.Fatalf("connection trace=%v", reused)
	}
	if reused[1] {
		t.Fatal("draining 503 must close the keep-alive connection: the next request reused it")
	}
}

func TestDurableBuildRouteAliasesRequireAuth(t *testing.T) {
	s := &buildServer{cfg: config{AuthToken: "fixture"}, durable: &durableEntry{}}
	e := s.routes()
	for _, prefix := range []string{"/v1/builds", "/v2/builds"} {
		for _, tc := range []struct{ method, suffix string }{{"POST", ""}, {"GET", ""}, {"GET", "/id"}, {"GET", "/id/logs"}, {"DELETE", "/id"}, {"POST", "/id/cancel"}} {
			res := httptest.NewRecorder()
			e.ServeHTTP(res, httptest.NewRequest(tc.method, prefix+tc.suffix, nil))
			if res.Code != http.StatusUnauthorized {
				t.Errorf("%s %s%s: %d", tc.method, prefix, tc.suffix, res.Code)
			}
		}
	}
}
