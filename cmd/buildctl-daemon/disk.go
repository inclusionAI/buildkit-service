package main

import (
	"archive/zip"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

var errInputTooLarge = errors.New("build input exceeds the configured disk budget")

var errDiskBusy = errors.New("build input disk budget exhausted")

// Reservations span multipart parsing, queueing and all Solve attempts.
// The configured budget leaves room for logs, filesystem metadata and other
// ephemeral storage that statfs cannot attribute to a Kubernetes container.
type diskBudget struct {
	mu           sync.Mutex
	held         int64
	materialized int64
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

type uploadReservation struct {
	io.ReadCloser
	server *buildServer
	held   int64
}

func (r *uploadReservation) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		if int64(n) > r.server.cfg.InputBudget-r.held {
			return 0, errInputTooLarge
		}
		if reserveErr := r.server.disk.reserve(r.server.cfg.WorkDir, r.server.cfg.InputBudget, int64(n)); reserveErr != nil {
			return 0, reserveErr
		}
		r.held += int64(n)
	}
	return n, err
}

// Charge at least one filesystem block per entry, including empty files.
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

type taskInput struct {
	sourceKey string
	mu        sync.Mutex
	released  bool
	dir       string
	budget    *diskBudget
	charge    int64
}

func (in *taskInput) cleanup() {
	if in == nil {
		return
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.released {
		return
	}
	started := time.Now()
	for _, name := range []string{"context", "nydus-from-oci"} {
		if err := os.RemoveAll(filepath.Join(in.dir, name)); err != nil {
			fmt.Fprintf(os.Stderr, "remove build inputs: %v\n", err)
			return
		}
	}
	in.budget.mu.Lock()
	in.budget.held -= in.charge
	if in.charge > in.budget.materialized {
		in.budget.materialized = 0
	} else {
		in.budget.materialized -= in.charge
	}
	in.budget.cleanups++
	in.budget.cleanupNanos += int64(time.Since(started))
	in.budget.mu.Unlock()
	in.released = true
}

// Keep multipart spill files on the same volume as the input budget. A Pod
// restart can reuse its writable volume. Only reclaim directories marked by
// this daemon; concurrent processes must use separate work roots.
func openInputSpool(root string) (*os.File, error) {
	lock, err := os.OpenFile(filepath.Join(root, ".buildctl-daemon.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			lock.Close()
		}
	}()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, fmt.Errorf("lock input work directory: %w", err)
	}
	spool := filepath.Join(root, ".multipart")
	if err = os.MkdirAll(spool, 0700); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(spool)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.Type().IsRegular() && strings.HasPrefix(e.Name(), "multipart-") {
			if err = os.Remove(filepath.Join(spool, e.Name())); err != nil {
				return nil, err
			}
		}
	}
	entries, err = os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if !e.IsDir() || len(e.Name()) != 32 {
			continue
		}
		if _, err := hex.DecodeString(e.Name()); err != nil {
			continue
		}
		dir := filepath.Join(root, e.Name())
		marker, err := os.Lstat(filepath.Join(dir, ".buildctl-input"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !marker.Mode().IsRegular() {
			continue
		}
		for _, name := range []string{"context", "nydus-from-oci"} {
			if err = os.RemoveAll(filepath.Join(dir, name)); err != nil {
				return nil, err
			}
		}
	}
	if err = os.Setenv("TMPDIR", spool); err != nil {
		return nil, err
	}
	ok = true
	return lock, nil
}
