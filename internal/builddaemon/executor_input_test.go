package builddaemon

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/inclusionAI/buildkit-service/internal/durable"
)

type fixtureInputStore struct {
	archive []byte
	err     error
}

func (s fixtureInputStore) OpenStreamContext(context.Context, durable.FileRef) (io.ReadCloser, error) {
	if s.err != nil {
		return nil, s.err
	}
	return io.NopCloser(bytes.NewReader(s.archive)), nil
}
func TestExecutorInputBudgetAndRecovery(t *testing.T) {
	root := t.TempDir()
	spool, err := openExecutorSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	if other, err := openExecutorSpool(root); err == nil {
		other.Close()
		t.Fatal("second owner obtained lock")
	}
	var archive bytes.Buffer
	z := zip.NewWriter(&archive)
	for name, data := range map[string]string{"task/Dockerfile": "FROM scratch\nCOPY data /data\n", "task/data": strings.Repeat("x", 200000)} {
		w, err := z.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = io.WriteString(w, data); err != nil {
			t.Fatal(err)
		}
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	s := fixtureInputStore{archive: archive.Bytes()}
	ref := durable.FileRef{Key: "input", StoreID: "a", Bytes: int64(archive.Len()), SHA256: fmt.Sprintf("%x", sha256.Sum256(s.archive))}
	b := &diskBudget{}
	const limit = 300000
	item, err := prepareExecutorInput(context.Background(), s, ref, root, b, limit)
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(filepath.Join(item.contextDir, "data")); err != nil || info.Size() != 200000 {
		t.Fatal("expanded data", err)
	}
	if _, err = os.Stat(filepath.Join(item.dir, "source.zip")); !os.IsNotExist(err) || b.held < 200000 {
		t.Fatalf("archive retained or expansion uncharged: %v %d", err, b.held)
	}
	if _, err = prepareExecutorInput(context.Background(), s, ref, root, b, limit); !errors.Is(err, errExecutorInputUnavailable) {
		t.Fatalf("concurrent capacity: %v", err)
	}
	item.cleanup()
	item.cleanup()
	if b.held != 0 {
		t.Fatal(b.held)
	}
	for _, tc := range []struct {
		name  string
		store fixtureInputStore
		ref   durable.FileRef
		limit int64
		retry bool
	}{
		{"per request expansion cap", s, ref, 32768, false},
		{"unavailable source", fixtureInputStore{err: durable.ErrNoShard}, ref, limit, true},
		{"missing object", fixtureInputStore{err: durable.ErrNotFound}, ref, limit, false},
		{"metadata length mismatch", fixtureInputStore{err: durable.ErrFileLength}, ref, limit, false},
		{"truncated", fixtureInputStore{archive: s.archive[:8]}, ref, limit, false},
		{"corrupt", s, durable.FileRef{Key: ref.Key, StoreID: "a", Bytes: ref.Bytes, SHA256: strings.Repeat("0", 64)}, limit, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := prepareExecutorInput(context.Background(), tc.store, tc.ref, root, b, tc.limit)
			if err == nil || errors.Is(err, errExecutorInputUnavailable) != tc.retry || b.held != 0 {
				t.Fatalf("err=%v held=%d", err, b.held)
			}
			entries, err := os.ReadDir(filepath.Join(root, executorSpool))
			if err != nil || len(entries) != 0 {
				t.Fatalf("leaked input: %v %v", entries, err)
			}
		})
	}
}
func TestExecutorSpoolSweepsAfterOwnerExit(t *testing.T) {
	root := t.TempDir()
	parent := filepath.Join(root, executorSpool)
	left := filepath.Join(parent, "attempt-previous")
	kept := filepath.Join(parent, "unrelated")
	for _, p := range []string{left, kept} {
		if err := os.MkdirAll(p, 0700); err != nil {
			t.Fatal(err)
		}
	}
	lock, err := openExecutorSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if _, err = os.Stat(left); !os.IsNotExist(err) {
		t.Fatal("stale attempt retained", err)
	}
	if _, err = os.Stat(kept); err != nil {
		t.Fatal(err)
	}
}

// Exercise both the remote download and expanded context with an archive larger
// than common HTTP buffer limits. Enable explicitly when local disk is available.
func TestExecutorStreamsLargeStoredContext(t *testing.T) {
	if os.Getenv("BUILDKIT_TEST_LARGE_INPUT") == "" {
		t.Skip("uses approximately 340 MiB of temporary storage")
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "fixture.zip")
	f, err := os.Create(source)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	z := zip.NewWriter(io.MultiWriter(f, hash))
	df, err := z.Create("Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.WriteString(df, "FROM scratch\nCOPY payload /payload\n"); err != nil {
		t.Fatal(err)
	}
	out, err := z.CreateHeader(&zip.FileHeader{Name: "payload", Method: zip.Store})
	if err != nil {
		t.Fatal(err)
	}
	const payload = 112 << 20
	buf := make([]byte, 64<<10)
	for n := 0; n < payload; n += len(buf) {
		if _, err = out.Write(buf); err != nil {
			t.Fatal(err)
		}
	}
	if err = z.Close(); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	files := &boundedFileStore{path: source}
	lock, err := openExecutorSpool(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	b := &diskBudget{}
	input, err := prepareExecutorInput(context.Background(), files, durable.FileRef{StoreID: "a", Key: "fixture", Bytes: info.Size(), SHA256: fmt.Sprintf("%x", hash.Sum(nil))}, dir, b, 260<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer input.cleanup()
	p, err := os.Stat(filepath.Join(input.contextDir, "payload"))
	if err != nil || p.Size() != payload || files.largestRead > 128<<10 || b.held >= payload+(1<<20) {
		t.Fatalf("payload, bounded read or disk reservation: %v, read=%d reserved=%d", err, files.largestRead, b.held)
	}
	input.cleanup()
	if b.held != 0 {
		t.Fatal("unreleased disk reservation")
	}
}

type boundedFileStore struct {
	path        string
	f           *os.File
	largestRead int
}

func (b *boundedFileStore) OpenStreamContext(context.Context, durable.FileRef) (io.ReadCloser, error) {
	f, err := os.Open(b.path)
	b.f = f
	return b, err
}
func (b *boundedFileStore) Read(p []byte) (int, error) {
	b.largestRead = max(b.largestRead, len(p))
	if len(p) > 128<<10 {
		return 0, errors.New("unbounded stream read")
	}
	return b.f.Read(p)
}
func (b *boundedFileStore) Close() error { return b.f.Close() }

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
