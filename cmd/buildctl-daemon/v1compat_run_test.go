package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"buildctl-batch/compat"
)

const (
	compatToken     = "compat-suite-token"
	compatPollLimit = 10 * time.Second
)

// TestV1CompatSuite runs the shared HTTP contract plus cases that require control over the
// entry process.
func TestV1CompatSuite(t *testing.T) {
	for _, tt := range []struct{ setting, expected string }{{"", "nydus"}, {"oci", "oci"}, {"nydus", "nydus"}} {
		t.Run("default_"+tt.setting, func(t *testing.T) {
			t.Setenv("BUILDCTL_DAEMON_DEFAULT_IMAGE_TYPE", tt.setting)
			runV1Compat(t, tt.expected)
		})
	}
}
func runV1Compat(t *testing.T, expected string) {
	server := newTestServer(t, compatToken, &fakeRunner{})

	// Allow only the test registry so the unlisted-host case exercises the real checker.
	registryDigest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/compat/ns/manifests/exists" {
			w.Header().Set("Docker-Content-Digest", registryDigest)
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.Header().Set("Content-Length", "456")
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer registry.Close()
	registryHost := strings.TrimPrefix(registry.URL, "http://")
	server.images = newTestRegistryImageChecker(registryHost, 2*time.Second, t.TempDir())

	oversizeServer := newCompatBudgetServer(t, compatToken, 32)
	oversizeEntry := httptest.NewServer(oversizeServer.routes())
	defer oversizeEntry.Close()

	entry := httptest.NewServer(server.routes())
	defer entry.Close()

	token := compatToken
	client := &compat.Client{BaseURL: entry.URL, Token: &token}

	cases := append(compat.ProtocolCases(), compat.IntakeCases(compat.Params{
		ExpectedImageType: expected,
		Image:             registryHost + "/compat/ns:roundtrip",
		SyncImage:         registryHost + "/compat/ns:roundtrip",
		PollTimeout:       compatPollLimit,
		RegistryExisting:  registryHost + "/compat/ns:exists",
		RegistryMissing:   registryHost + "/compat/ns:missing",
	})...)
	cases = append(cases, compat.LocalCases(compat.LocalEnv{
		SetDraining: func(on bool) error {
			marker := filepath.Join(server.cfg.WorkDir, ".draining")
			if on {
				return os.WriteFile(marker, nil, 0o644)
			}
			if err := os.Remove(marker); err != nil && !os.IsNotExist(err) {
				return err
			}
			return nil
		},
		SetImagesDisabled: func(on bool) error {
			if on {
				server.images = nil
			} else {
				server.images = newTestRegistryImageChecker(registryHost, 2*time.Second, t.TempDir())
			}
			return nil
		},
		OversizeBaseURL: oversizeEntry.URL,
		OversizeToken:   &token,
	})...)

	results := compat.Run(cases, client)
	if pass, failures := compat.Failures(results); !pass {
		t.Fatalf("v1 compat suite failed:\n%s", strings.Join(failures, "\n"))
	}
	for _, result := range results {
		if result.Skipped == "" {
			continue
		}
		t.Logf("skipped [%s] %s: %s", result.Class, result.Name, result.Skipped)
	}
}

func TestV1CompatReportShape(t *testing.T) {
	results := []compat.Result{{
		Name: "sample", Class: "protocol", Pass: true, Duration: time.Millisecond,
	}, {
		Name: "sample-failure", Class: "protocol", Pass: false,
		Failures: []string{"status = 500, want 400"},
	}}
	if _, err := json.Marshal(results); err != nil {
		t.Fatalf("marshal results: %v", err)
	}
}

func newCompatBudgetServer(t *testing.T, token string, budgetBytes int64) *buildServer {
	t.Helper()
	addrs, err := parseBuildkitAddrs("127.0.0.1:9094")
	if err != nil {
		t.Fatal(err)
	}
	modes, err := parseBuildModes("", defaultBuildMode, 0)
	if err != nil {
		t.Fatal(err)
	}
	return &buildServer{
		cfg: config{
			WorkDir:     t.TempDir(),
			AuthToken:   token,
			KeepTTL:     defaultKeepTTL,
			MaxLogBytes: defaultMaxLogBytes,
			InputBudget: budgetBytes,
		},
		store:  newTaskStore(),
		pool:   newAddrPool(addrs, 4),
		runner: &fakeRunner{},
		images: &fakeImageChecker{result: imageCheckResult{Size: -1}},
		modes:  modes,
	}
}
