package nodepressure

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRecovery(t *testing.T) {
	var state State
	s := Sample{Total: 100, Min: 5, Low: 12, Free: 18, At: time.Now(), Boot: "boot"}
	step := func(want int) {
		t.Helper()
		s.At = s.At.Add(10 * time.Second)
		if got, r := state.Update(s, 1000); got != want {
			t.Fatalf("%s: cap=%d want=%d", r, got, want)
		}
	}
	step(-1)
	s.OOM++
	step(-1)
	s.Free = 4
	step(-1)
	step(0)
	s.Free = 20
	for i := 1; i < 30; i++ {
		step(0)
	}
	step(1)
	for _, n := range []int{1, 2, 4, 8} {
		for i := 1; i < 12; i++ {
			step(n)
		}
		if n == 8 {
			step(-1)
		} else {
			step(2 * n)
		}
	}
	s.Reclaim = 90
	s.Free = 10
	for i := 0; i < 4; i++ {
		s.Stall += 11000
		if i < 3 {
			step(-1)
		} else {
			step(0)
		}
	}
	s.Boot = "new"
	step(-1)
	s.OOM++
	step(0)
	s.At = s.At.Add(time.Minute)
	step(-1)
}

func TestRead(t *testing.T) {
	root := t.TempDir()
	write := func(p, v string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, p), []byte(v), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(root, "sys/kernel/random"), 0700); err != nil {
		t.Fatal(err)
	}
	write("sys/kernel/random/boot_id", "boot")
	write("meminfo", "MemTotal: 100 kB\nSReclaimable: 88 kB")
	write("vmstat", "allocstall_normal 11\noom_kill 0")
	write("zoneinfo", "Node 0, zone Normal\npages free 300\nmin 20\nlow 50\nNode 1, zone Normal\npages free 9\nmin 10\nlow 30")
	x, err := Read(root)
	if err != nil || x.Free != 9 || x.Min != 10 || x.Low != 30 || x.Stall != 11 || x.Reclaim != 88 || x.Valid(x.At.Add(time.Minute)) {
		t.Fatal(x, err)
	}
	write("vmstat", "oom_kill 1")
	if _, err := Read(root); err == nil {
		t.Fatal("incomplete sample accepted")
	}
}
