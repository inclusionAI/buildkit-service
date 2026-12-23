package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"buildctl-batch/compat"
	"buildctl-batch/internal/durable"
	"buildctl-batch/internal/livelimits"
)

func TestDurableConversionRoutes(t *testing.T) {
	standalone := newTestServer(t, compatToken, nil).routes()
	s := newTestServer(t, compatToken, nil)
	s.durable = &durableEntry{slots: livelimits.New(1)}
	entry := s.routes()
	check := func(handler http.Handler, method, path string, auth bool, want int) {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		if auth {
			req.Header.Set("Authorization", "Bearer "+compatToken)
		}
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != want {
			t.Errorf("%s %s (authenticated=%t): got %d want %d", method, path, auth, res.Code, want)
		}
	}
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/v2/intake-ready"},
		{http.MethodHead, "/v2/images?image=registry.example.test/compat:v1"},
		{http.MethodPost, "/v2/conversions"},
	} {
		check(entry, route.method, route.path, false, http.StatusUnauthorized)
		check(standalone, route.method, route.path, true, http.StatusNotFound)
	}
	for _, handler := range []http.Handler{standalone, entry} {
		check(handler, http.MethodPost, "/v1/conversions", true, http.StatusNotFound)
	}
	check(entry, http.MethodHead, "/v2/images?image=registry.example.test/compat:v1", true, http.StatusOK)
}

const conversionPayload = `{"image":"registry.example.test/compat:Release","image_type":"nydus"}`

func TestDurableConversionAdmissionPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, repo, prefix string
		routed             bool
		want               int
	}{
		{"disabled", "", "", false, http.StatusBadRequest},
		{"other repository", "registry.example.test/other", "", false, http.StatusForbidden},
		{"wrong prefix", "registry.example.test/compat", "out-", false, http.StatusForbidden},
		{"routed default", "registry.example.test/compat", "", true, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestServer(t, compatToken, nil)
			s.images = newTestRegistryImageChecker("registry.example.test", time.Second, t.TempDir())
			s.cfg.Executor.repository, s.cfg.Executor.tagPrefix = tc.repo, tc.prefix
			// Policy decisions must precede any store or file access.
			s.durable = &durableEntry{slots: livelimits.New(1)}
			if tc.routed {
				modes, err := parseBuildModes(`{"default_mode":{"concurrency":1,"routingEnabled":true}}`, "", 0)
				if err != nil {
					t.Fatal(err)
				}
				s.modes = modes
			}
			req := httptest.NewRequest(http.MethodPost, "/v2/conversions", strings.NewReader(conversionPayload))
			req.Header.Set("Authorization", "Bearer "+compatToken)
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			s.routes().ServeHTTP(rec, req)
			if rec.Code != tc.want || s.durable.slots.Used() != 0 {
				t.Fatalf("status=%d, slots=%d: %s", rec.Code, s.durable.slots.Used(), rec.Body)
			}
		})
	}
}

func TestDurableConversionLifecycle(t *testing.T) {
	f := newDurableHTTPFixture(t)
	f.server.images = newTestRegistryImageChecker("registry.example.test", time.Second, t.TempDir())
	f.server.cfg.DurableMaxQueuedBuilds, f.server.cfg.DurableMaxQueuedBytes = 1, 1<<20
	f.server.durable.admission.MaxQueuedBuilds = f.server.cfg.DurableMaxQueuedBuilds
	f.server.durable.admission.MaxQueuedBytes = f.server.cfg.DurableMaxQueuedBytes
	resp, _, msg := compat.Do(f.client, http.MethodGet, "/v2/intake-ready", nil, nil)
	if msg != "" || resp.StatusCode != http.StatusOK {
		t.Fatalf("intake readiness: %s %v", msg, resp)
	}
	request := func(method, path, payload string, status int) buildTaskView {
		t.Helper()
		resp, body, msg := compat.Do(f.client, method, path, strings.NewReader(payload), map[string]string{"Content-Type": "application/json"})
		var view buildTaskView
		if msg != "" || resp.StatusCode != status || json.Unmarshal(body, &view) != nil || view.ID == "" {
			t.Fatalf("%s %s: %s %v %s", method, path, msg, resp, body)
		}
		return view
	}
	post := func(payload string) buildTaskView {
		t.Helper()
		return request(http.MethodPost, "/v2/conversions", payload, http.StatusAccepted)
	}
	first := post(conversionPayload)
	if first.Image != "registry.example.test/compat:Release" || first.RoutedTarget != first.Image || first.Status != "queued" || first.ImageType != "nydus" || !first.Push {
		t.Fatalf("unexpected conversion: %+v", first)
	}
	stored, err := f.store.GetBuild(t.Context(), "test", first.ID)
	if err != nil {
		t.Fatal(err)
	}
	var opts httpBuildOptions
	if json.Unmarshal(stored.Options, &opts) != nil || !opts.Conversion || opts.SourceDigest != "" || stored.FileBytes <= 0 {
		t.Fatalf("missing native conversion marker or upload receipt: %s, bytes=%d", stored.Options, stored.FileBytes)
	}
	resp, _, msg = compat.Do(f.client, http.MethodGet, "/v2/intake-ready", nil, nil)
	if msg != "" || resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("X-Buildkit-Admission") != "queue-full" {
		t.Fatalf("intake readiness with a full queue: %s %v", msg, resp)
	}
	// A duplicate must fit even when the only queue slot is occupied.
	if duplicate := post(strings.Replace(conversionPayload, "registry.", "REGISTRY.", 1)); duplicate.ID != first.ID {
		t.Fatalf("duplicate task ID changed: %s -> %s", first.ID, duplicate.ID)
	}
	path := "/v2/builds/" + first.ID
	if canceled := request(http.MethodDelete, path, "", http.StatusAccepted); canceled.ID != first.ID || canceled.Status != "canceled" {
		t.Fatalf("cancel: %+v", canceled)
	}
	if snapshot := request(http.MethodGet, path, "", http.StatusOK); snapshot.Status != "canceled" {
		t.Fatalf("cancel not persisted: %+v", snapshot)
	}
	if next := post(conversionPayload); next.ID == first.ID {
		t.Fatal("terminal conversion was reused")
	}
}

func TestDurableConversionRedactionPreservesFailure(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		direct, exporter, recovery bool
	}{
		{"direct_solve", true, false, false},
		{"direct_export", true, true, false},
		{"staged_missing", false, true, false},
		{"staged_recovery", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testConversionFailure(t, tc.direct, tc.exporter, tc.recovery)
		})
	}
}

func testConversionFailure(t *testing.T, direct, exporter, recovery bool) {
	f := newDurableHTTPFixture(t)
	ctx := t.Context()
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if recovery && strings.Contains(r.URL.Path, "/manifests/durable-") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, conversionUnknownManifest)
	}))
	defer reg.Close()
	host := strings.TrimPrefix(reg.URL, "http://")
	repo := host + "/team/app"
	image := repo + ":v1"
	f.store.EnablePushExecution()
	pool := durable.ExecutorPool{Name: "p", Limit: 1, Workers: []durable.ExecutorWorker{{UID: "w", Node: "n", Addr: "tcp://local:1234", NodeLimit: 1, WorkerLimit: 1}}}
	if err := f.store.RegisterExecutorPool(ctx, pool); err != nil {
		t.Fatal(err)
	}
	archive, err := conversionArchive(image)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := json.Marshal(httpBuildOptions{Conversion: true, SourceDigest: fakeImageDigest, Retry: 0})
	if err != nil {
		t.Fatal(err)
	}
	rec, _, err := f.server.durable.admission.Submit(ctx, durable.SubmitRequest{
		ConversionKey: image, Image: image, RoutedTarget: image, ImageType: imageTypeNydus, Mode: defaultBuildMode,
		Push: true, Zip: archive, ZipBytes: int64(archive.Len()), Options: opts,
	})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := f.store.ClaimExecution(ctx, "test", rec.ID, "exec", "p", []string{"w"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// Exercise runStages, terminal storage and the public task view together.
	x, _, _, runner := newAttemptFixture(t)
	x.store, x.files = f.store, f.files
	x.cfg.Executor.repository, x.cfg.Executor.directPush, x.cfg.Executor.ttl = repo, direct, time.Minute
	x.publication = newTestRegistryImageChecker(host, time.Second, t.TempDir())
	runner.err = errors.New("failed to push: unexpected status from PUT request to https://registry.example.test/v2/team/app/blobs/upload?sig=private-query: 403 Forbidden")
	if exporter {
		runner.err = &workerExportFailure{cause: runner.err, kind: exportErrorKind(runner.err.Error())}
	}
	checkSafe := func(value string) {
		t.Helper()
		if strings.Contains(value, "https://") || strings.Contains(value, "private-query") {
			t.Fatal("stored or returned a signed registry URL")
		}
	}
	err = x.execute(ctx, lease, func() {})
	if recovery {
		if err == nil {
			t.Fatal("expected an inconclusive private tag lookup")
		}
		checkSafe(err.Error())
		pick, err := f.store.ExpiredPush(ctx, "test")
		if err != nil {
			t.Fatal(err)
		}
		if err := f.store.RecoverMissingPush(ctx, pick, false); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admin.Exec(ctx, "UPDATE "+f.schema+".execution_solves SET manifest_missing_since=clock_timestamp()-interval '16 seconds' WHERE build_id=$1", rec.ID); err != nil {
			t.Fatal(err)
		}
		if err := f.store.RecoverMissingPush(ctx, pick, true); err != nil {
			t.Fatal(err)
		}
	} else if err != nil {
		t.Fatal(err)
	}
	stored, err := f.store.GetBuild(ctx, "test", rec.ID)
	want := durable.BuildFailureInfo{Code: "acr_http_403", Phase: "push", RegistryError: true}
	if err != nil || stored.FailureInfo == nil || *stored.FailureInfo != want {
		t.Fatalf("lost terminal classification: %+v (%v)", stored.FailureInfo, err)
	}
	for _, version := range []string{"v1", "v2"} {
		resp, body, msg := compat.Do(f.client, http.MethodGet, "/"+version+"/builds/"+rec.ID, nil, nil)
		checkSafe(string(body))
		var view buildTaskView
		if msg != "" || resp.StatusCode != http.StatusOK || json.Unmarshal(body, &view) != nil || view.Status != "failed" {
			t.Fatalf("invalid %s task response: %s %s", version, msg, body)
		}
		if view.ErrorCode != want.Code || view.ErrorPhase != want.Phase || !view.RegistryError {
			t.Fatalf("%s lost registry classification: %s", version, body)
		}
	}
	var detail, solve string
	if err := f.admin.QueryRow(ctx, "SELECT a.detail,to_jsonb(s)::text FROM "+f.schema+".execution_attempts a JOIN "+f.schema+".execution_solves s USING(build_id,generation) WHERE build_id=$1", rec.ID).Scan(&detail, &solve); err != nil {
		t.Fatal(err)
	}
	checkSafe(detail)
	checkSafe(solve)
}

func TestDurableConversionRetryUsesPinnedSource(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		body string
		want durable.ExecutionOutcome
	}{
		{"absent", 404, conversionUnknownManifest, ""},
		{"appeared", 200, conversionTestManifest(`{"config":{}}`), durable.ExecutionConversionSkipped},
		{"ambiguous", 404, `{}`, durable.ExecutionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/v2/team/app/manifests/v1_nydus_v3" {
					t.Errorf("retry must only check the destination, got %s %s", r.Method, r.URL.Path)
				}
				w.WriteHeader(tc.code)
				io.WriteString(w, tc.body)
			}))
			defer reg.Close()
			host := strings.TrimPrefix(reg.URL, "http://")
			image := host + "/team/app:v1"
			x := buildExecutor{publication: newTestRegistryImageChecker(host, time.Second, t.TempDir())}
			lease := &durable.ExecutionLease{Build: &durable.BuildRecord{Image: image}}
			in := &executorInput{contextDir: t.TempDir()}
			got := x.prepareConversion(t.Context(), lease, in, fakeImageDigest, io.Discard)
			file := filepath.Join(in.contextDir, "Dockerfile")
			if tc.want != "" {
				if got == nil || got.outcome != tc.want {
					t.Fatalf("outcome=%+v want %s", got, tc.want)
				}
				if _, err := os.Stat(file); !os.IsNotExist(err) {
					t.Fatalf("unexpected Dockerfile: %v", err)
				}
				return
			}
			raw, err := os.ReadFile(file)
			base := image + "@" + fakeImageDigest
			if got != nil || err != nil || !strings.HasPrefix(string(raw), "FROM "+base+"\n") || !strings.HasSuffix(in.sourceKey, base) {
				t.Fatalf("retry lost source checkpoint: result=%+v, input=%q, key=%q, err=%v", got, raw, in.sourceKey, err)
			}
		})
	}
}
