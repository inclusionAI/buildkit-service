package builddaemon

import (
	"sync"
	"time"
)

// One executor publishes to one repository. Only new push claims use this window.
type registryWindow struct {
	mu                            sync.Mutex
	ceiling, limit                int
	generation                    uint64
	since, lastBusy, lastResult   time.Time
	finished, succeeded, gateways int
}

func newRegistryWindow(ceiling int, now time.Time) *registryWindow {
	return &registryWindow{ceiling: ceiling, limit: min(64, ceiling), since: now}
}

func (w *registryWindow) permits(active int, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if active >= w.limit {
		w.lastBusy = now
	}
	return active < w.limit
}

func (w *registryWindow) startSolve() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.generation
}

// Older solves can finish minutes after a reduction. Their errors still go
// through normal recovery; they cannot reduce the new window a second time.
func (w *registryWindow) observe(epoch uint64, now time.Time, success, gateway bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if epoch != w.generation {
		return
	}
	if !w.lastResult.IsZero() && now.Sub(w.lastResult) > time.Minute {
		w.finished, w.succeeded, w.gateways = 0, 0, 0
	}
	w.lastResult = now
	w.finished++
	if success {
		w.succeeded++
	}
	if gateway {
		w.gateways++
	}
	if now.Sub(w.since) < 15*time.Second {
		return
	}
	before := w.limit
	// The dispatcher keeps recording saturation while pending solves are slow.
	busy := !w.lastBusy.IsZero() && now.Sub(w.lastBusy) < time.Minute
	samples := min(8, max(1, w.limit/8))
	switch {
	case w.gateways >= 3 && w.gateways*10 >= w.finished:
		w.limit = max(min(8, w.ceiling), w.limit/2)
		if w.limit < before {
			w.generation++
		}
	case busy && w.gateways == 0 && w.succeeded >= samples && w.succeeded*100 >= w.finished*95:
		w.limit = min(w.ceiling, w.limit+max(8, w.limit/4))
	case now.Sub(w.since) < time.Minute:
		// Sparse healthy completions must accumulate across 15-second intervals.
		return
	}
	if before != w.limit {
		durableDiagnosticf("executor registry window %d -> %d; solves=%d succeeded=%d gateway=%d\n", before, w.limit, w.finished, w.succeeded, w.gateways)
	}
	w.since, w.finished, w.succeeded, w.gateways = now, 0, 0, 0
}
