package main

import (
	"testing"
	"time"
)

func TestPressureInterval(t *testing.T) {
	for mode, want := range map[string]time.Duration{"shadow": 20 * time.Second, "enforce": 10 * time.Second} {
		if got := pressureInterval(mode); got != want {
			t.Errorf("%s interval = %v, want %v", mode, got, want)
		}
	}
}

func TestPressureBudgetKeepsMissingNode(t *testing.T) {
	held := map[string]bool{"missing": true}
	if reservePressureSlot(2, held, "other") {
		t.Fatal("overcommitted while first hold is live")
	}
	if !reservePressureSlot(2, held, "missing") {
		t.Fatal("could not renew existing hold")
	}
	delete(held, "missing")
	if !reservePressureSlot(2, held, "other") || reservePressureSlot(1, held, "other") {
		t.Fatal("incorrect capacity after expiry or pool shrink")
	}
}
