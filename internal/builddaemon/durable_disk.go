package builddaemon

import (
	"archive/zip"
	"errors"
	"math"
	"sync"
	"syscall"
)

var errInputTooLarge = errors.New("build input exceeds the configured disk budget")

var errDiskBusy = errors.New("build input disk budget exhausted")

// Reservations span multipart parsing, queueing and all Solve attempts.
// The configured budget leaves room for logs, filesystem metadata and other
// ephemeral storage that statfs cannot attribute to a Kubernetes container.
type diskBudget struct {
	mu           sync.Mutex
	materialized int64
	held         int64
	rejected     uint64
	uploaded     uint64
	expanded     uint64
	cleanups     uint64
	cleanupNanos int64
}

func (b *diskBudget) reserve(path string, limit, n int64) error {
	if limit == 0 {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if n < 0 || n > limit {
		return errInputTooLarge
	}
	if n > limit-b.held {
		b.rejected++
		return errDiskBusy
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return err
	}
	// Reservations that have not materialized yet compete with the new one for
	// free space; materialized ones are already reflected in statfs and must
	// not be counted a second time. Clamping keeps a future call-site that
	// violates the materialized<=held invariant conservative, never permissive.
	unmaterialized := b.held - b.materialized
	if unmaterialized < 0 {
		unmaterialized = 0
	}
	if uint64(n+unmaterialized) > uint64(stat.Bavail)*uint64(stat.Bsize) {
		b.rejected++
		return errDiskBusy
	}
	b.held += n
	return nil
}

// Mark reserved bytes as present on disk: statfs already accounts for them,
// so they must not be added to the free-space check a second time.
func (b *diskBudget) markMaterialized(n int64) {
	if n < 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.materialized += n
	if b.materialized > b.held {
		b.materialized = b.held
	}
}

// Release a reservation whose bytes have been removed from disk again. A
// clamped materialized counter only keeps the statfs formula conservative.
func (b *diskBudget) releaseMaterialized(n int64) {
	if n < 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.held -= n
	if n > b.materialized {
		b.materialized = 0
		return
	}
	b.materialized -= n
}

func (b *diskBudget) release(n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.held -= n
}

func archiveCharge(files []*zip.File) (int64, error) {
	var total int64
	for _, f := range files {
		if f.UncompressedSize64 > math.MaxInt64-4096 {
			return 0, errInputTooLarge
		}
		size := (int64(f.UncompressedSize64)/4096 + 1) * 4096
		if size > math.MaxInt64-total {
			return 0, errInputTooLarge
		}
		total += size
	}
	return total, nil
}
