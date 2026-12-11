package durable

import (
	"math"
	"os"
	"sync"

	"golang.org/x/sys/unix"
)

// freeVolume reports space available to the process, excluding blocks reserved
// for filesystem administration. The allocation unit accounts for short files.
type volumeSpace struct{ available, block int64 }

func freeVolume(dir string) (volumeSpace, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(dir, &stat); err != nil {
		return volumeSpace{}, err
	}
	block := volumeBlockSize(&stat)
	if block <= 0 {
		return volumeSpace{}, unix.EIO
	}
	count := uint64(stat.Bavail)
	if count > math.MaxInt64 {
		return volumeSpace{0, block}, nil
	}
	if count > uint64(math.MaxInt64/block) {
		return volumeSpace{math.MaxInt64, block}, nil
	}
	return volumeSpace{int64(count) * block, block}, nil
}

type volumeBudget struct {
	mu      sync.Mutex
	minFree int64
	// Outstanding data and metadata reservations that may not yet appear in statfs.
	promised int64
	stat     func(string) (volumeSpace, error)
}

// WithShardMinFreeBytes keeps a configurable amount available on the shard PV.
func WithShardMinFreeBytes(bytes int64) ShardOption {
	return func(s *Shard) { s.volume.minFree = bytes }
}

// prospective estimates data blocks and reserves space for pending/final directory updates.
func (s *Shard) prospective(want int64, first bool) (int64, bool) {
	space, err := s.volume.stat(s.dir)
	if err != nil || space.block <= 0 || space.available < s.volume.minFree {
		return 0, false
	}
	available := space.available - s.volume.minFree - s.volume.promised
	if want < 0 || want > math.MaxInt64-s.Inflight() {
		return 0, false
	}
	if s.budget > 0 && want > s.budget-s.Inflight() {
		return 0, false
	}
	if want > math.MaxInt64-(space.block-1) {
		return 0, false
	}
	blocks := (want + space.block - 1) / space.block
	if first {
		if blocks > math.MaxInt64-2 {
			return 0, false
		}
		blocks += 2
	}
	if available < 0 || blocks > available/space.block {
		return 0, false
	}
	return blocks * space.block, true
}

func (s *Shard) canStartUpload() bool {
	s.volume.mu.Lock()
	defer s.volume.mu.Unlock()
	_, ok := s.prospective(defaultTranche, true)
	return s.healthy.Load() && ok
}

func (r *shardReservation) grow(want int64, first bool) bool {
	s := r.shard
	s.volume.mu.Lock()
	defer s.volume.mu.Unlock()
	charge, ok := s.prospective(want, first)
	if !ok {
		return false
	}
	s.volume.promised += charge
	r.unallocated += charge
	r.charged += want
	s.inflight.Add(want)
	return true
}

// Refine the promise using blocks actually allocated to this file. Until the
// filesystem reports allocation, even bytes already written remain reserved.
// Refreshing every MiB also detects unrelated consumption during long uploads.
func (r *shardReservation) observe(file *os.File, written int64) error {
	if written < r.nextCheck {
		return nil
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &st); err != nil {
		return err
	}
	s := r.shard
	s.volume.mu.Lock()
	defer s.volume.mu.Unlock()
	space, err := s.volume.stat(s.dir)
	if err != nil {
		return err
	}
	// st_blocks includes whole blocks and sometimes preallocated extents. It
	// can discharge our data reservation, but never our directory allowance.
	allocated := r.accounted + r.unallocated - 2*space.block
	if st.Blocks <= math.MaxInt64/512 {
		allocated = min(allocated, st.Blocks*512)
	}
	if delta := allocated - r.accounted; delta > 0 {
		r.unallocated -= delta
		s.volume.promised -= delta
		r.accounted = allocated
	}
	r.nextCheck = written + (1 << 20)
	if space.available < s.volume.minFree || space.available-s.volume.minFree < s.volume.promised {
		return ErrBudgetExhausted
	}
	return nil
}

func (r *shardReservation) release() {
	s := r.shard
	s.volume.mu.Lock()
	defer s.volume.mu.Unlock()
	s.volume.promised -= r.unallocated
	s.inflight.Add(-r.charged)
}
