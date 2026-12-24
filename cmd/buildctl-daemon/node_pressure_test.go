package main

import "testing"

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
