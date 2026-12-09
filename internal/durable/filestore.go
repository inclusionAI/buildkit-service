package durable

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// FileRef identifies an object inside the file service: the reference carries its owning instance, and reads route by it.
type FileRef struct {
	StoreID string `json:"store_id"`
	Key     string `json:"key"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
}

// ErrNoShard reports that no healthy shard capable of reserving budget is available.
var ErrNoShard = errors.New("no healthy file store shard with free budget")

// ErrBudgetExhausted reports the budget could not be extended mid-stream: the upload stream is already consumed,
// so a different shard cannot take over the remainder; the caller must retry the whole upload.
var ErrBudgetExhausted = errors.New("file store budget exhausted mid-upload")

// ErrKeyConflict reports that the same key exists with different content; a key admits identical content only.
var ErrKeyConflict = errors.New("object key already holds different content")

// ErrUploadActive means current files were removed but the issued write deadline
// has not yet elapsed. Retain the cleanup record and repeat after expiry.
var ErrUploadActive = errors.New("object write deadline is still active")

// chunkSize is the fixed streaming write buffer; no path materializes a whole object.
const chunkSize = 64 * 1024

// defaultTranche is the incremental billing granularity for uploads of unknown length.
const defaultTranche = 8 << 20

// Shard is one file service instance: it exclusively owns a directory plus its own byte budget and health bit.
type Shard struct {
	id     string
	dir    string
	budget int64 // cap of concurrently in-flight bytes; <=0 means unlimited

	volume   volumeBudget
	inflight atomic.Int64
	healthy  atomic.Bool
}

// ShardOption customizes shard behavior (tests inject budget, bandwidth and health).
type ShardOption func(*Shard)

// WithShardBudget sets the concurrent in-flight byte budget.
func WithShardBudget(bytes int64) ShardOption {
	return func(s *Shard) { s.budget = bytes }
}

// NewShard creates a shard instance; the directory initializes with objects/ and pending/.
func NewShard(id, dir string, opts ...ShardOption) (*Shard, error) {
	shard := &Shard{id: id, dir: dir, volume: volumeBudget{stat: freeVolume}}
	shard.healthy.Store(true)
	for _, opt := range opts {
		opt(shard)
	}
	if shard.volume.minFree < 0 {
		return nil, errors.New("negative minimum free volume bytes")
	}
	if err := makeDurableDir(dir); err != nil {
		return nil, fmt.Errorf("init shard %s: %w", id, err)
	}
	for _, sub := range []string{filepath.Join(dir, "objects"), filepath.Join(dir, "pending"), filepath.Join(dir, "sealed")} {
		if err := os.MkdirAll(sub, 0o755); err != nil {
			return nil, fmt.Errorf("init shard %s: %w", id, err)
		}
	}
	if err := syncDir(dir); err != nil {
		return nil, err
	}
	return shard, nil
}

// ID returns the shard identifier.
func (s *Shard) ID() string { return s.id }

// Inflight returns the currently in-flight byte count.
func (s *Shard) Inflight() int64 { return s.inflight.Load() }

// SetHealthy toggles the health bit; an unhealthy shard refuses new uploads while already committed files stay readable.
func (s *Shard) SetHealthy(ok bool) { s.healthy.Store(ok) }

// Dir returns the instance root directory so tests can inspect the on-disk layout.
func (s *Shard) Dir() string { return s.dir }

func (s *Shard) objectPath(key string) string {
	return filepath.Join(s.dir, "objects", key)
}

func (s *Shard) pendingPath(key string) string {
	return filepath.Join(s.dir, "pending", key)
}

// shardReservation tracks logical upload bytes and physical space not yet allocated.
type shardReservation struct {
	shard                                      *Shard
	charged, unallocated, accounted, nextCheck int64
}

// Fleet is a set of shard file service instances: shard selection happens before reading the stream, and each
// file reference records its owning instance. One instance saturating, exiting or going unhealthy only
// affects shard selection of new requests; the remaining instances keep admitting.
type Fleet struct {
	shards []*Shard
}

// NewFleet registers shards in order; at least one instance is required.
func NewFleet(shards ...*Shard) (*Fleet, error) {
	if len(shards) == 0 {
		return nil, errors.New("file store fleet requires at least one shard")
	}
	return &Fleet{shards: shards}, nil
}

// Shards exposes the shard list so tests can inject state.
func (f *Fleet) Shards() []*Shard { return f.shards }

// New uploads include their write deadline in an opaque object key. Reads stay
// valid after expiry. This lets reapers fence stale writers without retaining
// a permanent tombstone for each failed upload.
func uploadObjectKey(id string, expires time.Time) string {
	return "u" + strconv.FormatInt(expires.UnixNano(), 10) + "-" + id
}

func keyExpiry(key string) (time.Time, bool) {
	prefix, id, ok := strings.Cut(key, "-")
	if !ok || len(prefix) < 2 || prefix[0] != 'u' || len(id) != 32 {
		return time.Time{}, false
	}
	n, err := strconv.ParseInt(prefix[1:], 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(0, n), true
}

func validKey(key string) bool {
	return len(key) > 0 && len(key) <= 128 && strings.IndexFunc(key, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-')
	}) < 0
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// Persist each newly created parent entry, including when the caller names a
// new directory below the mounted volume.
func makeDurableDir(path string) error {
	path = filepath.Clean(path)
	info, err := os.Stat(path)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", path)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(path)
	if err := makeDurableDir(parent); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return syncDir(parent)
}

// This lock covers only creation/removal of directory entries, never the
// upload body. A replacement process mounting the same PV uses the same lock.
func (s *Shard) lockDirectory() (*os.File, error) {
	dir, err := os.Open(s.dir)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(dir.Fd()), unix.LOCK_EX); err != nil {
		dir.Close()
		return nil, err
	}
	return dir, nil
}

func (s *Shard) startWrite(key string) (*os.File, os.FileInfo, error) {
	lock, err := s.lockDirectory()
	if err != nil {
		return nil, nil, err
	}
	defer lock.Close()
	if expiry, ok := keyExpiry(key); ok {
		if !time.Now().Before(expiry) {
			return nil, nil, ErrUploadGone
		}
	} else {
		_, err := os.Stat(filepath.Join(s.dir, "sealed", key))
		if err == nil {
			return nil, nil, ErrUploadGone
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, nil, err
		}
	}
	info, err := os.Stat(s.objectPath(key))
	if err == nil {
		return nil, info, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	file, err := os.OpenFile(s.pendingPath(key), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	return file, nil, err
}

// Put streams an object to disk and returns a reference carrying its owning instance. Selection skips
// unhealthy instances and picks the first one able to hold the budget; a failed pre-flight reroutes to
// the next instance. Once the stream starts being read, any failure (I/O, ctx cancellation, mid-stream
// budget shortfall) returns immediately and the caller retries the whole upload.
// Known lengths reserve the budget once; unknown lengths bill incrementally in 8 MiB tranches.
func (f *Fleet) Put(ctx context.Context, key string, r io.Reader, expected int64) (FileRef, error) {
	if !validKey(key) || r == nil || expected < -1 {
		return FileRef{}, errors.New("invalid object upload")
	}
	lastErr := error(ErrNoShard)
	for _, shard := range f.shards {
		if !shard.healthy.Load() {
			continue
		}
		res, ok := shard.tryReserve(expected)
		if !ok {
			// A pre-flight failure happens before the stream is consumed, so further instances may be tried.
			lastErr = ErrNoShard
			continue
		}
		return shard.putReserved(ctx, res, key, r, expected)
	}
	return FileRef{}, lastErr
}

// tryReserve pre-flights and reserves the first tranche; unknown lengths start at defaultTranche.
func (s *Shard) tryReserve(expected int64) (*shardReservation, bool) {
	tranche := expected
	if tranche < 0 {
		tranche = defaultTranche
	}
	res := &shardReservation{shard: s}
	if !res.grow(tranche, true) {
		return nil, false
	}
	return res, true
}

// putReserved writes the stream to an object on the instance whose budget is reserved:
// chunked writes + fsync + atomic rename + directory fsync; a ctx cancellation interrupts and cleans up pending.
func (s *Shard) putReserved(ctx context.Context, res *shardReservation, key string, r io.Reader, expected int64) (FileRef, error) {
	defer res.release()
	if expiry, ok := keyExpiry(key); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, expiry)
		defer cancel()
	}
	file, info, err := s.startWrite(key)
	if errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT) {
		return FileRef{}, ErrNoShard
	}
	if err != nil {
		return FileRef{}, err
	}
	if info != nil {
		if expected >= 0 && expected != info.Size() {
			return FileRef{}, ErrKeyConflict
		}
		digest, err := s.confirmExisting(key, info.Size(), r)
		if err != nil {
			return FileRef{}, err
		}
		if err := syncDir(filepath.Join(s.dir, "objects")); err != nil {
			return FileRef{}, err
		}
		return FileRef{StoreID: s.id, Key: key, Bytes: info.Size(), SHA256: digest}, nil
	}

	pending := s.pendingPath(key)
	cleanup := func(cause error) (FileRef, error) {
		_ = file.Close()
		_ = os.Remove(pending)
		return FileRef{}, cause
	}

	hasher := sha256.New()
	buffer := make([]byte, chunkSize)
	emptyReads := 0
	written := int64(0)
	for {
		if ctx.Err() != nil {
			return cleanup(ctx.Err())
		}
		read, readErr := r.Read(buffer)
		if err := ctx.Err(); err != nil {
			return cleanup(err)
		}
		if read == 0 && readErr == nil {
			emptyReads++
			if emptyReads >= 100 {
				return cleanup(io.ErrNoProgress)
			}
			continue
		}
		emptyReads = 0
		if read > 0 {
			if expected >= 0 && int64(read) > expected-written {
				return cleanup(fmt.Errorf("upload exceeds declared length %d", expected))
			}
			if expected < 0 && int64(read) > res.charged-written {
				if !res.grow(defaultTranche, false) {
					return cleanup(ErrBudgetExhausted)
				}
			}
			if _, err := file.Write(buffer[:read]); err != nil {
				return cleanup(fmt.Errorf("write pending object: %w", err))
			}
			_, _ = hasher.Write(buffer[:read])
			written += int64(read)
			if err := res.observe(file, written); err != nil {
				return cleanup(err)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return cleanup(fmt.Errorf("read upload stream: %w", readErr))
		}
	}
	if expected >= 0 && written != expected {
		return cleanup(fmt.Errorf("upload stream ended at %d bytes, declared %d", written, expected))
	}
	if err := file.Sync(); err != nil {
		return cleanup(fmt.Errorf("fsync pending object: %w", err))
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(pending)
		return FileRef{}, err
	}
	if err := os.Rename(pending, s.objectPath(key)); err != nil {
		_ = os.Remove(pending)
		return FileRef{}, fmt.Errorf("commit object: %w", err)
	}
	for _, sub := range []string{"objects", "pending"} {
		if err := syncDir(filepath.Join(s.dir, sub)); err != nil {
			return FileRef{}, fmt.Errorf("sync %s: %w", sub, err)
		}
	}
	return FileRef{
		StoreID: s.id,
		Key:     key,
		Bytes:   written,
		SHA256:  hex.EncodeToString(hasher.Sum(nil)),
	}, nil
}

// confirmExisting performs an idempotent check of a same-key object: it reads the stream back and compares
// length and SHA-256. Identical content returns the stored digest; a mismatch returns ErrKeyConflict.
func (s *Shard) confirmExisting(key string, size int64, r io.Reader) (string, error) {
	file, err := os.Open(s.objectPath(key))
	if err != nil {
		return "", err
	}
	defer file.Close()

	incoming := sha256.New()
	written, err := io.CopyN(incoming, r, size)
	if err == nil {
		var extra [1]byte
		n, readErr := io.ReadFull(r, extra[:])
		if n > 0 {
			return "", ErrKeyConflict
		}
		if readErr != io.EOF {
			return "", readErr
		}
	}
	if err != nil && err != io.EOF {
		return "", err
	}
	if written != size {
		return "", ErrKeyConflict
	}
	stored := sha256.New()
	if _, err := io.Copy(stored, file); err != nil {
		return "", err
	}
	digest := hex.EncodeToString(stored.Sum(nil))
	if digest != hex.EncodeToString(incoming.Sum(nil)) {
		return "", ErrKeyConflict
	}
	return digest, nil
}

// OpenStream routes by reference and returns a read-only stream; a reference not matching its instance returns ErrNotFound.
func (f *Fleet) OpenStream(ref FileRef) (io.ReadCloser, error) {
	if !validKey(ref.Key) {
		return nil, errors.New("invalid object key")
	}
	for _, shard := range f.shards {
		if shard.ID() != ref.StoreID {
			continue
		}
		return os.Open(shard.objectPath(ref.Key))
	}
	return nil, ErrNotFound
}

// Verify streams the object back and checks length and SHA-256 without materializing it;
// this is the shared primitive for confirming on the intake side that file content is recoverable and for accepting a recovery window.
func (f *Fleet) Verify(ref FileRef) error { return f.VerifyContext(context.Background(), ref) }

func (f *Fleet) VerifyContext(ctx context.Context, ref FileRef) error {
	stream, err := f.OpenStream(ref)
	if err != nil {
		return err
	}
	defer stream.Close()
	hasher := sha256.New()
	buffer := make([]byte, chunkSize)
	var size int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := stream.Read(buffer)
		if n > 0 {
			_, _ = hasher.Write(buffer[:n])
			size += int64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	if ref.Bytes >= 0 && size != ref.Bytes {
		return fmt.Errorf("object %s/%s size mismatch: stored %d, reference %d: %w",
			ref.StoreID, ref.Key, size, ref.Bytes, ErrKeyConflict)
	}
	digest := hex.EncodeToString(hasher.Sum(nil))
	if ref.SHA256 != "" && digest != ref.SHA256 {
		return fmt.Errorf("object %s/%s sha mismatch: stored %s, reference %s: %w",
			ref.StoreID, ref.Key, digest, ref.SHA256, ErrKeyConflict)
	}
	return nil
}

// Delete removes the object; a missing file reports nil (recovery must still clear rows in an interrupted-upload window).
func (f *Fleet) Delete(ref FileRef) error { return f.DeleteCommitted(context.Background(), ref) }

// DeleteCommitted removes an immutable terminal object from its recorded owner.
// Sync even after ENOENT: a previous caller may have unlinked it before losing its reply.
func (f *Fleet) DeleteCommitted(ctx context.Context, ref FileRef) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !validKey(ref.Key) {
		return errors.New("invalid object key")
	}
	for _, shard := range f.shards {
		if shard.ID() != ref.StoreID {
			continue
		}
		if err := os.Remove(shard.objectPath(ref.Key)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return syncDir(filepath.Join(shard.dir, "objects"))
	}
	return ErrNotFound
}

// DeleteKey deletes the object under this key on every shard and reports whether any instance succeeded.
// Recovery uses it: uploads may have rerouted after pre-flight failures, so the intended shard recorded
// in the reservation row is not necessarily authoritative.
func (f *Fleet) DeleteKey(key string) (bool, error) {
	return f.DeleteKeyContext(context.Background(), key)
}

func (f *Fleet) DeleteKeyContext(ctx context.Context, key string) (bool, error) {
	if !validKey(key) {
		return false, errors.New("invalid object key")
	}
	removed := false
	var active error
	for _, shard := range f.shards {
		if err := ctx.Err(); err != nil {
			return removed, err
		}
		ok, err := shard.reap(key)
		removed = removed || ok
		if errors.Is(err, ErrUploadActive) {
			active = err
			continue
		}
		if err != nil {
			return removed, err
		}
	}
	return removed, active
}

func (s *Shard) reap(key string) (bool, error) {
	lock, err := s.lockDirectory()
	if err != nil {
		return false, err
	}
	defer lock.Close()
	expiry, timed := keyExpiry(key)
	if !timed {
		// Old reservations carry no deadline. Seal these keys across restarts.
		file, err := os.OpenFile(filepath.Join(s.dir, "sealed", key), os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return false, err
		}
		if err = file.Close(); err != nil {
			return false, err
		}
		if err = syncDir(filepath.Join(s.dir, "sealed")); err != nil {
			return false, err
		}
	}
	removed := false
	// Unlink pending first: a writer that already holds an open descriptor
	// can no longer rename it after the sweep has removed the final object.
	for _, sub := range []string{"pending", "objects"} {
		dir := filepath.Join(s.dir, sub)
		err = os.Remove(filepath.Join(dir, key))
		if err == nil {
			removed = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return removed, err
		}
		if err = syncDir(dir); err != nil {
			return removed, err
		}
	}
	if timed && time.Now().Before(expiry) {
		return removed, ErrUploadActive
	}
	return removed, nil
}
