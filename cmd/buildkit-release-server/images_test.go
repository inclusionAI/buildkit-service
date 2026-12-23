package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestReleaseImages(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm unavailable")
	}
	digest := "example.invalid/service@sha256:" + strings.Repeat("a", 64)
	for _, combined := range []bool{true, false} {
		args := append([]string{"template", "release", "../../chart", "--set", "buildctlDaemon.image=old,buildctlDaemonCanary.enabled=true,buildctlDaemonCanary.image=canary"}, releaseImageArgs(digest, combined)...)
		raw, err := exec.Command("helm", args...).Output()
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "manifest")
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		ws, err := releaseWorkloads(path, digest, combined)
		if err != nil || len(ws) != 2 {
			t.Fatalf("workloads %v, error %v", ws, err)
		}
		for _, w := range ws {
			if w.container == "buildkitd" && (w.image == digest) != combined {
				t.Fatal(w)
			}
		}
		if _, err = releaseWorkloads(path, "other", combined); err == nil {
			t.Fatal("accepted stale API")
		}
		if !combined {
			if _, err = releaseWorkloads(path, digest, true); err == nil {
				t.Fatal("accepted stale worker")
			}
		}
	}
}

func TestSourceAndExternalImageBuilds(t *testing.T) {
	cfg := testConfig(t)
	cfg.ContextZip = ""
	if _, err := newServer(cfg, []byte(strings.Repeat("x", 32))); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.imageBuildArgs(t.TempDir(), "test"); err == nil {
		t.Fatal("accepted source without Dockerfile")
	}
	root := filepath.Join("..", "..")
	cfg.BaseImage = "example.invalid/base:1"
	args, err := cfg.imageBuildArgs(root, "test")
	if err != nil || strings.Join(args, " ") != "build --pull=false -t test -f ../../chart/images/buildkit/Dockerfile --build-arg BASE_IMAGE=example.invalid/base:1 ../.." {
		t.Fatal(args, err)
	}
	cfg.ContextZip = filepath.Join(t.TempDir(), "missing.zip")
	if _, err := newServer(cfg, []byte(strings.Repeat("x", 32))); err == nil {
		t.Fatal("ignored missing custom context")
	}
	args, err = cfg.imageBuildArgs("external", "test")
	if err != nil || strings.Join(args, " ") != "build --pull=false -t test external" {
		t.Fatal(args, err)
	}
}
