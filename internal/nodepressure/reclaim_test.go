package nodepressure

import (
	"testing"
	"time"
)

func TestReclaim(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		rate, free, pages, slab uint64
		trigger                 int
	}{
		{"cache", 0, 2, 30, 100, 0}, {"room", 6000, 10, 30, 90, 0}, {"small", 5000, 2, 1, 4, 0},
		{"stalled", 1100, 2, 12, 90, 5}, {"critical", 0, 2, 1, 90, 2}, {"severe", 4500, 2, 30, 90, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r Reclaimer
			x := Sample{At: time.Now(), Boot: "a", Total: 128 << 20, Reclaim: tc.slab << 20, HasFree: true, AvailFree: tc.free << 20, Free: tc.pages, Min: 5, Low: 15}
			for i := 0; i < 400; i++ {
				x.At = x.At.Add(2 * time.Second)
				x.Stall += tc.rate * 2
				if i == 15 {
					r.Observe(Sample{}, 1000)
				}
				if got := r.Observe(x, 1000); (got != "") != (i == tc.trigger && i > 0) {
					t.Fatalf("step %d: %s", i, got)
				}
			}
		})
	}
}
func TestCacheOnly(t *testing.T) {
	var s State
	x := Sample{At: time.Now(), Boot: "a", Total: 128 << 20, Reclaim: 110 << 20, HasFree: true, AvailFree: 2 << 20, Free: 30, Min: 5, Low: 15}
	s.Update(x, 1000)
	x.OOM++
	x.At = x.At.Add(10 * time.Second)
	if _, why := s.Update(x, 1000); why != "healthy" {
		t.Fatal(why)
	}
}
