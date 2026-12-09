package main

import "testing"

func TestVolumeClaimSurvivesRestartAndRejectsSecondWriter(t *testing.T) {
	dir := t.TempDir()
	owner, err := claimVolume(dir, "a")
	if err != nil {
		t.Fatal(err)
	}
	if other, err := claimVolume(dir, "a"); err == nil {
		other.Close()
		t.Fatal("overlapping owner accepted")
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if other, err := claimVolume(dir, "b"); err == nil {
		other.Close()
		t.Fatal("wrong identity accepted")
	}
	resumed, err := claimVolume(dir, "a")
	if err != nil {
		t.Fatal(err)
	}
	resumed.Close()
}
