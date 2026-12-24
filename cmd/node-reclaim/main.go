// Command node-reclaim runs independently of HTTP, database and scheduling.
package main

import (
	"flag"
	"log"
	"os"
	"time"

	"buildctl-batch/internal/nodepressure"
)

func drop() error {
	f, err := os.OpenFile("/reclaim-slab", os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString("2\n")
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}
func main() {
	mode := flag.String("mode", "shadow", "shadow or active")
	high := flag.Int("stall-rate", 1000, "allocation stalls per second")
	flag.Parse()
	if (*mode != "shadow" && *mode != "active") || *high <= 0 {
		log.Fatal("invalid reclaim settings")
	}
	if os.Getenv("EXPECTED_NODE") == "" || os.Getenv("EXPECTED_NODE") != os.Getenv("ACTUAL_NODE") {
		log.Fatal("node identity mismatch")
	}
	var state nodepressure.Reclaimer
	// A restart must not allow another global reclaim inside the cooldown.
	armed := time.Now().Add(nodepressure.Cooldown)
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for range tick.C {
		x, err := nodepressure.Read("/proc")
		if err != nil || !x.HasFree {
			log.Printf("missing counters err=%v", err)
			state.Observe(nodepressure.Sample{}, float64(*high))
			continue
		}
		if *mode == "active" && x.At.Before(armed) {
			continue
		}
		why := state.Observe(x, float64(*high))
		if why == "" {
			continue
		}
		execute := *mode == "active"
		log.Printf("mode=%s execute=%t reason=%s freeKiB=%d slabKiB=%d normalPages=%d min=%d low=%d", *mode, execute, why, x.AvailFree, x.Reclaim, x.Free, x.Min, x.Low)
		if !execute {
			continue
		}
		start := time.Now()
		err = drop()
		elapsed := time.Since(start)
		after, readErr := nodepressure.Read("/proc")
		log.Printf("elapsed=%v err=%v freeKiB=%d slabKiB=%d readErr=%v", elapsed, err, after.AvailFree, after.Reclaim, readErr)
	}
}
