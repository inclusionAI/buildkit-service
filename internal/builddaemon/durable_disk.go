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
	// Conservative when existing reservations have already materialized.
	if uint64(n+b.held) > uint64(stat.Bavail)*uint64(stat.Bsize) {
		b.rejected++
		return errDiskBusy
	}
	b.held += n
	return nil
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
