//go:build !linux

package durable

import "golang.org/x/sys/unix"

func volumeBlockSize(s *unix.Statfs_t) int64 { return int64(s.Bsize) }
