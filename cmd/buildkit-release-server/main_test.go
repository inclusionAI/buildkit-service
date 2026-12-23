package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestConfigRequiresReleaseRepository(t *testing.T) {
	t.Setenv("BUILDKIT_RELEASE_IMAGE_REPOSITORY", "  ")
	if _, err := configFromEnv(); err == nil || !strings.Contains(err.Error(), "BUILDKIT_RELEASE_IMAGE_REPOSITORY") {
		t.Fatalf("missing repository should fail before loading targets, got %v", err)
	}
}

func TestMetricsIdle(t *testing.T) {
	idle := `
buildctl_daemon_builds_queued 0
buildctl_daemon_builds_running 0
buildctl_daemon_builds_active 0
buildctl_daemon_mode_builds_running{mode="routed_mode"} 123
`
	if !metricsIdle(idle) {
		t.Fatal("expected idle metrics")
	}
	if metricsIdle(strings.Replace(idle, "buildctl_daemon_builds_running 0", "buildctl_daemon_builds_running 1", 1)) {
		t.Fatal("expected busy metrics")
	}
	if metricsIdle("# no expected gauges\n") {
		t.Fatal("missing gauges must not be treated as idle")
	}
	if metricsIdle("buildctl_daemon_builds_queued 0\n") {
		t.Fatal("missing running gauge must not be treated as idle")
	}
}

func TestValidateZipRejectsTraversalAndSymlink(t *testing.T) {
	t.Run("traversal", func(t *testing.T) {
		path := testZip(t, map[string]string{"../escape": "bad"}, nil)
		if err := validateZip(path, 10, 1024); err == nil {
			t.Fatal("expected traversal rejection")
		}
	})
	t.Run("symlink", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "source.zip")
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		zw := zip.NewWriter(f)
		header := &zip.FileHeader{Name: "link", Method: zip.Store}
		header.SetMode(os.ModeSymlink | 0o777)
		entry, err := zw.CreateHeader(header)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = entry.Write([]byte("target"))
		_ = zw.Close()
		_ = f.Close()
		if err := validateZip(path, 10, 1024); err == nil {
			t.Fatal("expected symlink rejection")
		}
	})
}

func TestFindProjectRoot(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "buildkit-service")
	if err := os.Mkdir(project, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(project, "go.mod"), []byte("module test\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := findProjectRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	if got != project {
		t.Fatalf("got %q, want %q", got, project)
	}
}

func TestRewriteDockerfileBase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "Dockerfile")
	input := "FROM --platform=linux/amd64 old.example/base:tag AS builder\nRUN true\n"
	if err := os.WriteFile(path, []byte(input), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := rewriteDockerfileBase(path, "new.example/base:tag"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := "FROM --platform=linux/amd64 new.example/base:tag AS builder\nRUN true\n"
	if string(data) != want {
		t.Fatalf("got %q, want %q", data, want)
	}
}

func TestCreateReleaseRequiresAuthAndIsIdempotent(t *testing.T) {
	cfg := testConfig(t)
	s, err := newServer(cfg, []byte(strings.Repeat("a", 32)))
	if err != nil {
		t.Fatal(err)
	}

	unauthorized := httptest.NewRequest(http.MethodPost, "/v1/releases", nil)
	unauthorizedRec := httptest.NewRecorder()
	s.routes().ServeHTTP(unauthorizedRec, unauthorized)
	if unauthorizedRec.Code != http.StatusUnauthorized {
		t.Fatalf("unexpected unauthorized status: %d", unauthorizedRec.Code)
	}

	sourceZip := testZip(t, map[string]string{
		"go.mod":           "module test\n",
		"Makefile":         "all:\n\ttrue\n",
		"chart/Chart.yaml": "apiVersion: v2\nname: test\nversion: 0.1.0\n",
	}, nil)
	first := createReleaseRequest(t, sourceZip, "v0.2.0", "same-key")
	firstRec := httptest.NewRecorder()
	s.routes().ServeHTTP(firstRec, first)
	if firstRec.Code != http.StatusAccepted {
		t.Fatalf("unexpected create status: %d: %s", firstRec.Code, firstRec.Body.String())
	}

	second := createReleaseRequest(t, sourceZip, "v0.2.0", "same-key")
	secondRec := httptest.NewRecorder()
	s.routes().ServeHTTP(secondRec, second)
	if secondRec.Code != http.StatusOK {
		t.Fatalf("unexpected idempotent status: %d: %s", secondRec.Code, secondRec.Body.String())
	}
	if firstRec.Body.String() != secondRec.Body.String() {
		t.Fatalf("idempotent response differs:\nfirst=%s\nsecond=%s", firstRec.Body, secondRec.Body)
	}

	unknown := createReleaseRequestWithOptions(t, sourceZip, "v0.2.1", "unknown-target", "missing", false)
	unknownRec := httptest.NewRecorder()
	s.routes().ServeHTTP(unknownRec, unknown)
	if unknownRec.Code != http.StatusBadRequest {
		t.Fatalf("unexpected unknown target status: %d: %s", unknownRec.Code, unknownRec.Body.String())
	}

	production := createReleaseRequestWithOptions(t, sourceZip, "v0.2.1", "production-disabled", "production", true)
	productionRec := httptest.NewRecorder()
	s.routes().ServeHTTP(productionRec, production)
	if productionRec.Code != http.StatusBadRequest || !strings.Contains(productionRec.Body.String(), "complete pipeline") {
		t.Fatalf("unexpected single-target deploy status: %d: %s", productionRec.Code, productionRec.Body.String())
	}

	pipeline := createDefaultReleaseRequest(t, sourceZip, "v0.2.1", "pipeline-disabled")
	pipelineRec := httptest.NewRecorder()
	s.routes().ServeHTTP(pipelineRec, pipeline)
	if pipelineRec.Code != http.StatusForbidden || !strings.Contains(pipelineRec.Body.String(), "production") {
		t.Fatalf("unexpected disabled pipeline status: %d: %s", pipelineRec.Code, pipelineRec.Body.String())
	}

	targets := httptest.NewRequest(http.MethodGet, "/v1/targets", nil)
	targets.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	targetsRec := httptest.NewRecorder()
	s.routes().ServeHTTP(targetsRec, targets)
	if targetsRec.Code != http.StatusOK {
		t.Fatalf("unexpected targets status: %d: %s", targetsRec.Code, targetsRec.Body.String())
	}
	if strings.Contains(targetsRec.Body.String(), "kubeconfig") || strings.Contains(targetsRec.Body.String(), "values_file") || strings.Contains(targetsRec.Body.String(), "full_test") || strings.Contains(targetsRec.Body.String(), "token") {
		t.Fatalf("targets response leaked private file paths: %s", targetsRec.Body.String())
	}
}

func TestCreateReleaseDefaultsToOrderedDeploymentPipeline(t *testing.T) {
	cfg := testConfig(t)
	production := cfg.Targets["production"]
	production.DeployEnabled = true
	production.DrainMetricsURL = "http://127.0.0.1/metrics"
	production.HealthURL = "http://127.0.0.1/healthz"
	production.FullTest = cfg.Targets["staging"].FullTest
	cfg.Targets["production"] = production
	s, err := newServer(cfg, []byte(strings.Repeat("a", 32)))
	if err != nil {
		t.Fatal(err)
	}
	sourceZip := testZip(t, map[string]string{
		"go.mod":           "module test\n",
		"Makefile":         "all:\n\ttrue\n",
		"chart/Chart.yaml": "apiVersion: v2\nname: test\nversion: 0.1.0\n",
	}, nil)
	req := createDefaultReleaseRequest(t, sourceZip, "v0.3.0", "pipeline-key")
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("unexpected create status: %d: %s", rec.Code, rec.Body.String())
	}
	var job releaseJob
	if err := json.Unmarshal(rec.Body.Bytes(), &job); err != nil {
		t.Fatal(err)
	}
	if !job.Deploy || job.Target != "" {
		t.Fatalf("expected full deployment pipeline, got deploy=%v target=%q", job.Deploy, job.Target)
	}
	wantTargets := []string{"staging", "production"}
	if strings.Join(job.Targets, ",") != strings.Join(wantTargets, ",") {
		t.Fatalf("got targets %v, want %v", job.Targets, wantTargets)
	}
	if len(job.TargetResults) != 2 || job.TargetResults[0].Name != "staging" || job.TargetResults[1].Name != "production" {
		t.Fatalf("unexpected target results: %+v", job.TargetResults)
	}
}

func TestRunTargetPipelineStopsAfterFailure(t *testing.T) {
	var called []string
	failedTarget, err := runTargetPipeline([]string{"staging", "production"}, func(target string) error {
		called = append(called, target)
		if target == "staging" {
			return fmt.Errorf("full test failed")
		}
		return nil
	})
	if err == nil || failedTarget != "staging" {
		t.Fatalf("got failed target %q, error %v", failedTarget, err)
	}
	if strings.Join(called, ",") != "staging" {
		t.Fatalf("production ran after staging failure: %v", called)
	}
}

func TestRunFullTestCoversLegacyBothAndManifests(t *testing.T) {
	token := "daemon-test-token"
	manifestChecks := make(map[string]int)
	previousTransport := http.DefaultTransport
	http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/healthz" && r.Header.Get("Authorization") != "Bearer "+token {
			return testHTTPResponse(r, http.StatusUnauthorized, "unauthorized"), nil
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/healthz":
			return testJSONResponse(t, r, http.StatusOK, map[string]string{"status": "ok"}), nil
		case r.Method == http.MethodPost && r.URL.Path == "/v1/builds":
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				return nil, err
			}
			image := r.FormValue("image")
			mode := r.FormValue("mode")
			imageType := r.FormValue("image_type")
			if mode == "" {
				return testJSONResponse(t, r, http.StatusOK, smokeBuild{ID: "legacy-build", Status: "succeeded", Image: image, Mode: "primary", RoutedTarget: image, ImageType: imageType}), nil
			}
			if mode != "custom" {
				t.Fatalf("unexpected mode %q", mode)
			}
			return testJSONResponse(t, r, http.StatusOK, smokeBuild{ID: "both-build", Status: "succeeded", Image: image, Mode: mode, RoutedTarget: "registry.example.com/team/demo:both", ImageType: imageType}), nil
		case r.Method == http.MethodGet && r.URL.Path == "/v1/builds/both-build/logs":
			routed := "registry.example.com/team/demo:both"
			return testHTTPResponse(r, http.StatusOK, fmt.Sprintf("build oci image %s on worker\nbuild nydus from OCI image %s@sha256:abc\nbuild nydus image %s_nydus_v3 on worker\n", routed, routed, routed)), nil
		case r.Method == http.MethodHead && r.URL.Path == "/v1/images":
			manifestChecks[r.URL.Query().Get("image")]++
			return testHTTPResponse(r, http.StatusOK, ""), nil
		default:
			return testHTTPResponse(r, http.StatusNotFound, "not found"), nil
		}
	})
	defer func() { http.DefaultTransport = previousTransport }()
	tokenFile := filepath.Join(t.TempDir(), "daemon-token")
	if err := os.WriteFile(tokenFile, []byte(token), 0o600); err != nil {
		t.Fatal(err)
	}
	s := &server{}
	var logs bytes.Buffer
	cfg := fullTestConfig{
		APIURL: "http://release-test.invalid", APITokenFile: tokenFile,
		ImageRepository: "registry.example.com/team/release-smoke",
		BaseImage:       "registry.example.com/team/base:latest",
		DefaultMode:     "primary",
	}
	if err := s.runFullTest(context.Background(), &logs, filepath.Join(t.TempDir(), "single.zip"), "rel-one", "staging", cfg); err != nil || len(manifestChecks) != 1 {
		t.Fatalf("OCI-only smoke: %v %v", err, manifestChecks)
	}
	clear(manifestChecks)
	cfg.RoutedMode = "custom"
	err := s.runFullTest(context.Background(), &logs, filepath.Join(t.TempDir(), "smoke.zip"), "rel-test", "staging", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifestChecks) != 3 {
		t.Fatalf("got manifest checks %v, want three distinct images", manifestChecks)
	}
	if !strings.Contains(logs.String(), "passed legacy_oci and routed_both") {
		t.Fatalf("missing full-test completion log: %s", logs.String())
	}
}

func TestSmokeModeValidation(t *testing.T) {
	for _, cfg := range []fullTestConfig{{}, {DefaultMode: "main", RoutedMode: "fast"}} {
		if err := cfg.validateModes(); err != nil {
			t.Fatal(err)
		}
	}
	for _, cfg := range []fullTestConfig{{RoutedMode: "default_mode"}, {DefaultMode: "bad name"}, {RoutedMode: "bad name"}} {
		if cfg.validateModes() == nil {
			t.Fatalf("invalid modes accepted: %+v", cfg)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func testHTTPResponse(req *http.Request, status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    req,
	}
}

func testJSONResponse(t *testing.T, req *http.Request, status int, value any) *http.Response {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	response := testHTTPResponse(req, status, string(data))
	response.Header.Set("Content-Type", "application/json")
	return response
}

func testConfig(t *testing.T) config {
	t.Helper()
	root := t.TempDir()
	contextZip := testZip(t, map[string]string{
		"buildkit-service/Dockerfile": "FROM scratch\n",
		"buildkit-service/buildkitd":  "binary",
	}, nil)
	values := filepath.Join(root, "values.yaml")
	kubeconfig := filepath.Join(root, "kubeconfig")
	daemonToken := filepath.Join(root, "daemon-token")
	for _, path := range []string{values, kubeconfig, daemonToken} {
		if err := os.WriteFile(path, []byte("test\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return config{
		DataDir:         filepath.Join(root, "data"),
		ContextZip:      contextZip,
		DefaultTarget:   "staging",
		PipelineTargets: []string{"staging", "production"},
		Targets: map[string]deploymentTarget{
			"staging": {
				ValuesFiles: []string{values}, Kubeconfig: kubeconfig,
				Namespace: "buildkit-service", HelmRelease: "buildkit-service",
				DrainMetricsURL: "http://127.0.0.1/metrics", HealthURL: "http://127.0.0.1/healthz",
				DeployEnabled: true,
				FullTest: fullTestConfig{
					APIURL: "http://127.0.0.1", APITokenFile: daemonToken,
					ImageRepository: "registry.example.com/team/release-smoke", BaseImage: "registry.example.com/team/base:latest",
				},
			},
			"production": {
				ValuesFiles: []string{values}, Kubeconfig: kubeconfig,
				Namespace: "buildkit-service", HelmRelease: "buildkit-service",
				DeployEnabled: false,
			},
		},
		MaxUploadBytes:  10 << 20,
		MaxExtractBytes: 10 << 20,
		MaxArchiveFiles: 100,
		JobTimeout:      time.Minute,
	}
}

func createReleaseRequest(t *testing.T, sourceZip, version, idempotencyKey string) *http.Request {
	return createReleaseRequestWithOptions(t, sourceZip, version, idempotencyKey, "staging", false)
}

func createDefaultReleaseRequest(t *testing.T, sourceZip, version, idempotencyKey string) *http.Request {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	_ = mw.WriteField("version", version)
	part, err := mw.CreateFormFile("source", "source.zip")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(sourceZip)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/releases", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	req.Header.Set("Idempotency-Key", idempotencyKey)
	return req
}

func createReleaseRequestWithOptions(t *testing.T, sourceZip, version, idempotencyKey, target string, deploy bool) *http.Request {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	_ = mw.WriteField("version", version)
	_ = mw.WriteField("target", target)
	_ = mw.WriteField("deploy", strconv.FormatBool(deploy))
	part, err := mw.CreateFormFile("source", "source.zip")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(sourceZip)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/releases", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+strings.Repeat("a", 32))
	req.Header.Set("Idempotency-Key", idempotencyKey)
	return req
}

func testZip(t *testing.T, files map[string]string, modes map[string]os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "source.zip")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	for name, content := range files {
		header := &zip.FileHeader{Name: name, Method: zip.Deflate}
		if mode := modes[name]; mode != 0 {
			header.SetMode(mode)
		}
		entry, err := zw.CreateHeader(header)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}
