package builddaemon

import (
	"testing"
	"time"
)

func TestRegistryWindowPressureAndRecovery(t *testing.T) {
	t0 := time.Unix(0, 0)
	w := newRegistryWindow(128, t0)
	if !w.permits(63, t0) || w.permits(64, t0) {
		t.Fatal("initial window")
	}
	epoch := w.startSolve()
	for i := 0; i < 12; i++ {
		w.observe(epoch, t0.Add(time.Second), i >= 4, i < 4)
	}
	w.observe(epoch, t0.Add(15*time.Second), true, false)
	if w.permits(32, t0.Add(20*time.Second)) || !w.permits(31, t0.Add(20*time.Second)) {
		t.Fatal("expected one decrease")
	}
	for i := 0; i < 60; i++ {
		w.observe(epoch, t0.Add(50*time.Second), false, true)
	}
	if w.permits(32, t0.Add(55*time.Second)) || !w.permits(31, t0.Add(55*time.Second)) {
		t.Fatal("stale completions caused a second decrease")
	}
	epoch = w.startSolve()
	for i := 0; i < 4; i++ {
		w.observe(epoch, t0.Add(time.Duration(56+i)*time.Second), true, false)
	}
	if !w.permits(39, t0.Add(time.Minute)) || w.permits(40, t0.Add(time.Minute)) {
		t.Fatal("expected gradual recovery")
	}
}

func TestRegistryWindowRecoversWithSlowSolves(t *testing.T) {
	t0 := time.Unix(0, 0)
	w := newRegistryWindow(128, t0)
	w.limit = 8
	w.permits(8, t0.Add(3*time.Minute))
	w.observe(w.startSolve(), t0.Add(3*time.Minute+time.Second), true, false)
	if !w.permits(15, t0.Add(3*time.Minute+time.Second)) {
		t.Fatal("one healthy slow probe should reopen a saturated minimum window")
	}
	w.permits(16, t0.Add(4*time.Minute))
	w.observe(w.startSolve(), t0.Add(4*time.Minute), true, false)
	w.observe(w.startSolve(), t0.Add(4*time.Minute+16*time.Second), true, false)
	if !w.permits(23, t0.Add(4*time.Minute+16*time.Second)) {
		t.Fatal("two sparse successes should accumulate")
	}
}

func TestRegistryWindowSmallCeilingAndIdle(t *testing.T) {
	t0 := time.Unix(0, 0)
	w := newRegistryWindow(3, t0)
	w.permits(3, t0)
	for i := 0; i < 4; i++ {
		w.observe(w.startSolve(), t0.Add(time.Second), false, true)
	}
	w.observe(w.startSolve(), t0.Add(15*time.Second), false, true)
	if !w.permits(2, t0) || w.permits(3, t0) {
		t.Fatal("small ceiling")
	}
	other := newRegistryWindow(128, t0)
	for i := 0; i < 10; i++ {
		other.observe(0, t0.Add(time.Second), true, false)
	}
	other.observe(0, t0.Add(16*time.Second), true, false)
	if other.permits(64, t0.Add(16*time.Second)) {
		t.Fatal("idle window should not grow")
	}
	other.observe(0, t0.Add(2*time.Minute), true, false)
	if other.permits(64, t0.Add(2*time.Minute)) {
		t.Fatal("discard stale evidence")
	}
}
