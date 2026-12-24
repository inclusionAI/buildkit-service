// Package nodepressure evaluates host counters independently of build claims.
package nodepressure

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Sample struct {
	AvailFree                                  uint64
	HasFree                                    bool
	Total, Reclaim, Stall, OOM, Free, Min, Low uint64
	At                                         time.Time
	Boot                                       string
}

// Read uses the most constrained Normal zone, with page counts in the same units.
// The host may have no PSI support. Never substitute MemAvailable for zone free.
func Read(root string) (Sample, error) {
	var s Sample
	var gotFree, gotStall, gotOOM, gotReclaim bool
	for _, name := range []string{"meminfo", "vmstat", "zoneinfo", "sys/kernel/random/boot_id"} {
		data, err := os.ReadFile(root + "/" + name)
		if err != nil {
			return s, err
		}
		if strings.HasSuffix(name, "boot_id") {
			s.Boot = strings.TrimSpace(string(data))
			continue
		}
		var normal bool
		var free, min uint64
		for _, line := range strings.Split(string(data), "\n") {
			f := strings.Fields(line)
			if len(f) < 2 {
				continue
			}
			if name == "zoneinfo" && f[0] == "Node" {
				normal = f[len(f)-1] == "Normal"
				free, min = 0, 0
				gotFree = false
				continue
			}
			if name == "zoneinfo" && !normal {
				continue
			}
			n, e := strconv.ParseUint(f[len(f)-1], 10, 64)
			if name == "meminfo" {
				n, e = strconv.ParseUint(f[1], 10, 64)
			}
			if e != nil {
				continue
			}
			switch f[0] {
			case "MemFree:":
				s.AvailFree, s.HasFree = n, true
			case "MemTotal:":
				s.Total = n
			case "SReclaimable:":
				s.Reclaim = n
				gotReclaim = true
			case "allocstall_normal":
				s.Stall = n
				gotStall = true
			case "oom_kill":
				s.OOM = n
				gotOOM = true
			case "pages":
				if f[1] == "free" {
					free = n
					gotFree = true
				}
			case "min":
				min = n
			case "low":
				if gotFree && min > 0 && n >= min && (s.Low == 0 || float64(free)/float64(n) < float64(s.Free)/float64(s.Low)) {
					s.Free, s.Min, s.Low = free, min, n
				}
			}
		}
	}
	s.At = time.Now()
	if !gotStall || !gotOOM || !gotReclaim || !s.Valid(s.At) {
		return s, fmt.Errorf("incomplete host counters")
	}
	return s, nil
}
func (s Sample) Valid(now time.Time) bool {
	return s.Total > 0 && s.Min > 0 && s.Low >= s.Min && s.Reclaim <= s.Total && s.Boot != "" && now.Sub(s.At) < 20*time.Second && s.At.Sub(now) < 5*time.Second
}

type State struct {
	Last             Sample
	Hot, Safe, Since time.Time
	Critical         int
	// Cap is meaningful only while protecting. -1 means de-prioritize only.
	Cap        int
	Protecting bool
}

func (s *State) Update(x Sample, high float64) (int, string) {
	prev := s.Last
	dt := x.At.Sub(prev.At)
	if prev.Boot == x.Boot && dt <= 0 {
		return -1, "warmup"
	}
	if prev.Boot != x.Boot || dt > 25*time.Second || x.Stall < prev.Stall || x.OOM < prev.OOM {
		*s = State{Last: x}
		return -1, "warmup"
	}
	s.Last = x
	rate := float64(x.Stall-prev.Stall) / dt.Seconds()
	ratio := float64(x.Reclaim) / float64(x.Total)
	if x.Free < x.Min {
		s.Critical++
	} else {
		s.Critical = 0
	}
	lowFree := x.HasFree && x.AvailFree < min(x.Total/32, 4<<20)
	hot := rate >= high && (lowFree || (ratio >= .83 && x.Free < x.Low))
	if !hot {
		s.Hot = time.Time{}
	} else if s.Hot.IsZero() {
		s.Hot = x.At
	}
	// oom_kill includes cgroup OOMs. Require independent host pressure.
	if s.Critical >= 2 || (x.OOM > prev.OOM && (x.Free < x.Low || (lowFree && rate >= high/2))) || (!s.Hot.IsZero() && x.At.Sub(s.Hot) >= 30*time.Second) {
		s.Protecting = true
		s.Cap = 0
		s.Since = x.At
		s.Safe = time.Time{}
		return 0, "pressure"
	}
	if s.Protecting {
		if x.Free < x.Low || rate >= high/2 || x.OOM > prev.OOM {
			s.Safe = time.Time{}
			if s.Cap > 0 {
				s.Cap = 0
				s.Since = x.At
			}
		} else if s.Safe.IsZero() {
			s.Safe = x.At
		}
		if !s.Safe.IsZero() && s.Cap == 0 && x.At.Sub(s.Safe) >= 3*time.Minute && x.At.Sub(s.Since) >= 5*time.Minute {
			s.Cap = 1
			s.Since = x.At
		} else if s.Cap > 0 && x.At.Sub(s.Since) >= 2*time.Minute {
			s.Cap *= 2
			s.Since = x.At
			if s.Cap > 8 {
				s.Protecting = false
			}
		}
		if s.Protecting {
			return s.Cap, "recovering"
		}
	}
	if rate >= high/2 && (x.Free < x.Low || (x.HasFree && x.AvailFree < min(x.Total/16, 8<<20))) {
		return -1, "watch"
	}
	return -1, "healthy"
}
