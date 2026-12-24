package nodepressure

import "time"

// Reclaimer is local to one host. All meminfo sizes are KiB.
// Invalid samples break consecutive observations but never reset cooldown.
type Reclaimer struct {
	last              Sample
	danger, emergency int
	until             time.Time
}

const Cooldown = 15 * time.Minute

func (r *Reclaimer) Observe(x Sample, high float64) string {
	prev := r.last
	r.last = x
	dt := x.At.Sub(prev.At)
	if prev.Boot != x.Boot || dt < time.Second || dt > 4*time.Second || x.Stall < prev.Stall || x.Total != prev.Total || !x.Valid(x.At) || !x.HasFree || !prev.HasFree || x.AvailFree > x.Total || x.Reclaim < x.Total/8 {
		r.danger, r.emergency = 0, 0
		return ""
	}
	rate := float64(x.Stall-prev.Stall) / dt.Seconds()
	// Scale the 4 GiB danger threshold down on smaller machines.
	low := x.AvailFree < min(x.Total/32, 4<<20)
	if low && rate >= high && (x.Free < x.Low || x.AvailFree <= prev.AvailFree) {
		r.danger++
	} else {
		r.danger = 0
	}
	if low && (x.Free < x.Min || rate >= 4*high) {
		r.emergency++
	} else {
		r.emergency = 0
	}
	if x.At.Before(r.until) {
		return ""
	}
	reason := ""
	if r.emergency >= 2 {
		reason = "emergency"
	} else if r.danger >= 5 {
		reason = "sustained"
	}
	if reason != "" {
		r.until = x.At.Add(Cooldown)
	}
	return reason
}
