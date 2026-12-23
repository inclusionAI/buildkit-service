package main

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"buildctl-batch/internal/durable"
	"buildctl-batch/pkg/dockerfilepreprocess"
)

const executorSpool = ".executor-inputs"

var errExecutorInputUnavailable = errors.New("executor input temporarily unavailable")

type executorInputStore interface {
	OpenStreamContext(context.Context, durable.FileRef) (io.ReadCloser, error)
}

// A Pod can restart with its previous ephemeral volume. Exclude other processes
// before sweeping attempt directories left by a hard exit.
func openExecutorSpool(root string) (io.Closer, error) {
	spool := filepath.Join(root, executorSpool)
	if err := os.MkdirAll(spool, 0700); err != nil {
		return nil, err
	}
	lock, err := os.Open(spool)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("lock executor spool: %w", err)
	}
	entries, err := os.ReadDir(spool)
	if err == nil {
		for _, entry := range entries {
			if entry.IsDir() && strings.HasPrefix(entry.Name(), "attempt-") {
				if err = os.RemoveAll(filepath.Join(spool, entry.Name())); err != nil {
					break
				}
			}
		}
	}
	if err != nil {
		lock.Close()
		return nil, err
	}
	return lock, nil
}

type executorInput struct {
	dir, contextDir, sourceKey, originalDigest string
	budget                                     *diskBudget
	charge, materialized                       int64
}

func (in *executorInput) cleanup() {
	if in.dir == "" {
		return
	}
	if err := os.RemoveAll(in.dir); err != nil {
		// Keep the reservation charged until the spool is reclaimed at restart.
		durableDiagnosticf("remove executor input: %v\n", err)
		return
	}
	in.budget.releaseMaterialized(in.materialized)
	in.budget.release(in.charge - in.materialized)
	in.dir = ""
}

func prepareExecutorInput(ctx context.Context, files executorInputStore, ref durable.FileRef, root string, budget *diskBudget, limit int64) (_ *executorInput, resultErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 || ref.Bytes <= 0 || ref.Bytes > math.MaxInt64-16384 {
		return nil, errInputTooLarge
	}
	spool := filepath.Join(root, executorSpool)
	// Round up the ZIP and allow blocks for temporary attempt directories.
	zipCharge := (ref.Bytes/4096+1)*4096 + 8192
	if err := budget.reserve(spool, limit, zipCharge); err != nil {
		return nil, executorDiskError(err)
	}
	dir, err := os.MkdirTemp(spool, "attempt-")
	if err != nil {
		budget.release(zipCharge)
		return nil, executorDiskError(err)
	}
	in := &executorInput{dir: dir, sourceKey: "buildctl-zip-v1:" + ref.SHA256, budget: budget, charge: zipCharge}
	defer func() {
		if resultErr != nil {
			in.cleanup()
			resultErr = executorDiskError(resultErr)
		}
	}()
	path := filepath.Join(dir, "source.zip")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if err := copyExecutorArchive(ctx, files, ref, file); err != nil {
		return nil, err
	}
	at := &executorArchiveReader{ctx: ctx, source: file}
	// Limit directory parsing even for persisted archives created before the
	// current intake limits. Extraction below only starts after size admission.
	gate := &zipInspectionReader{source: file, allowed: maxDurableDirectory + (1 << 20)}
	at.source = gate
	if err = checkDirectoryBounds(at, ref.Bytes); err != nil {
		return nil, err
	}
	archive, err := zip.NewReader(at, ref.Bytes)
	if err != nil {
		return nil, err
	}
	if len(archive.File) > maxDurableZipEntries {
		return nil, errInputTooLarge
	}
	at.source = file
	charge, err := executorExpansionCharge(archive.File)
	if err != nil {
		return nil, err
	}
	if charge > limit-in.charge {
		return nil, errInputTooLarge
	}
	if err = budget.reserve(spool, limit, charge); err != nil {
		return nil, err
	}
	in.charge += charge
	dest := filepath.Join(dir, "context")
	if err = extractZip(archive, dest); err != nil {
		return nil, err
	}
	// The extracted tree is on disk now: statfs already reflects it, so the
	// charged reservation must stop competing with free space twice.
	budget.markMaterialized(charge)
	in.materialized += charge
	if err = file.Close(); err != nil {
		return nil, err
	}
	if err = os.Remove(path); err != nil {
		return nil, err
	}
	// Only the archive's data blocks are released. Attempt metadata remains.
	budget.release(zipCharge - 8192)
	in.charge -= zipCharge - 8192
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	in.contextDir, err = findBuildContext(dest)
	if err != nil {
		return nil, err
	}
	dockerfile := filepath.Join(in.contextDir, "Dockerfile")
	info, err := os.Stat(dockerfile)
	if err != nil {
		return nil, err
	}
	if info.Size() > maxDurableDockerfile {
		return nil, errInputTooLarge
	}
	raw, err := os.ReadFile(dockerfile)
	if err != nil {
		return nil, err
	}
	processed, changed, err := dockerfilepreprocess.TransformLegacyHeredocs(raw)
	if err != nil {
		return nil, err
	}
	if changed {
		in.originalDigest, err = sourceContextContentHash(in.contextDir)
		if err != nil {
			return nil, err
		}
		growth := int64(len(processed)) - int64(len(raw))
		if growth > 0 {
			growth = (growth/4096 + 1) * 4096
			if growth > limit-in.charge {
				return nil, errInputTooLarge
			}
			if err = budget.reserve(spool, limit, growth); err != nil {
				return nil, err
			}
			in.charge += growth
		}
		if err = os.WriteFile(dockerfile, processed, info.Mode()); err != nil {
			return nil, err
		}
		if growth > 0 {
			budget.markMaterialized(growth)
			in.materialized += growth
		}
	}
	return in, ctx.Err()
}

func executorDiskError(err error) error {
	if errors.Is(err, errDiskBusy) || errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return fmt.Errorf("%w: %w", errExecutorInputUnavailable, err)
	}
	return err
}

type executorArchiveReader struct {
	ctx    context.Context
	source io.ReaderAt
}

func (r *executorArchiveReader) ReadAt(p []byte, off int64) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.source.ReadAt(p, off)
}

func copyExecutorArchive(ctx context.Context, files executorInputStore, ref durable.FileRef, dst *os.File) error {
	stream, err := files.OpenStreamContext(ctx, ref)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, durable.ErrNotFound) || errors.Is(err, durable.ErrFileLength) {
			return err
		}
		return fmt.Errorf("%w: %w", errExecutorInputUnavailable, err)
	}
	defer stream.Close()
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, hash), io.LimitReader(stream, ref.Bytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var local *os.PathError
		if errors.As(err, &local) && local.Op == "write" {
			return err
		}
		return fmt.Errorf("%w: %w", errExecutorInputUnavailable, err)
	}
	if n != ref.Bytes || hex.EncodeToString(hash.Sum(nil)) != ref.SHA256 {
		return errors.New("persisted ZIP length or SHA-256 mismatch")
	}
	return nil
}

func executorExpansionCharge(files []*zip.File) (int64, error) {
	total, err := archiveCharge(files)
	if err != nil {
		return 0, err
	}
	// ZIPs may omit directory entries. Include each distinct parent in the
	// reservation before creating any path on the local volume.
	dirs := make(map[string]bool)
	for _, f := range files {
		if err := validateBuildArchivePath(f.Name); err != nil {
			return 0, err
		}
		for parent := filepath.Dir(filepath.Clean(f.Name)); parent != "." && !dirs[parent]; parent = filepath.Dir(parent) {
			if len(dirs) >= maxDurableZipEntries || total > math.MaxInt64-4096 {
				return 0, errInputTooLarge
			}
			dirs[parent] = true
			total += 4096
		}
	}
	return total, nil
}
