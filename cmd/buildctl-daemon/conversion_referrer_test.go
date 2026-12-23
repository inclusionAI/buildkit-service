package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"buildctl-batch/compat"
	"buildctl-batch/internal/durable"
	"github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestDurableDigestConversionAdmission(t *testing.T) {
	f := newDurableHTTPFixture(t)
	f.server.images = newTestRegistryImageChecker("registry.example.test", time.Second, t.TempDir())
	const repo = "registry.example.test/compat"
	d := digest.FromString("source")
	submit := func(image string, status int) buildTaskView {
		t.Helper()
		payload := fmt.Sprintf(`{"image":%q,"image_type":"nydus"}`, image)
		res, body, msg := compat.Do(f.client, http.MethodPost, "/v2/conversions", strings.NewReader(payload), map[string]string{"Content-Type": "application/json"})
		if msg != "" || res.StatusCode != status {
			t.Fatalf("got %s %s, want %d: %s", msg, res.Status, status, body)
		}
		var view buildTaskView
		if status == 202 && (json.Unmarshal(body, &view) != nil || view.ID == "") {
			t.Fatalf("invalid admission: %s", body)
		}
		return view
	}
	src := repo + "@" + d.String()
	view := submit(src, 202)
	if view.Image != src || view.RoutedTarget != repo+":sha256-"+d.Encoded() || submit(src, 202).ID != view.ID {
		t.Fatalf("digest admission: %+v", view)
	}
	submit(repo+"@sha256:123", 400)
	submit(repo+":tag@"+d.String(), 400)
	submit("other.example.test/compat@"+d.String(), 403)
	f.server.cfg.Executor.tagPrefix = "restricted-"
	submit(src, 403)
	if _, _, err := normalizeRegistryImageReference(src); err == nil {
		t.Fatal("generic API accepted a digest")
	}
	if base, err := writeConversionDockerfile(t.TempDir(), src, d.String()); err != nil || base != src {
		t.Fatalf("unstable pin %q: %v", base, err)
	}
	if _, err := writeConversionDockerfile(t.TempDir(), src, digest.FromString("moved").String()); err == nil {
		t.Fatal("accepted a different pin")
	}
}

func TestDigestConversionPublicationAndRecovery(t *testing.T) {
	const cfgJSON = `{"config":{}}`
	original := strings.Replace(conversionTestManifest(cfgJSON), `"schemaVersion":2`, `"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"`, 1)
	attempt := strings.Replace(original, `"layers":[]`, `"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","size":5,"digest":"`+digest.FromString("layer").String()+`","annotations":{"containerd.io/snapshot/nydus-bootstrap":"true","containerd.io/snapshot/nydus-fs-version":"5"}}]`, 1)
	srcDigest := digest.FromString(original)
	exporter := digest.FromString(attempt)
	target := "sha256-" + srcDigest.Encoded() + "_nydus_v3"
	var mu sync.Mutex
	manifests := map[string]string{srcDigest.String(): original, exporter.String(): attempt, "durable-test": attempt, digest.FromString(cfgJSON).String(): cfgJSON}
	var puts, targetGets int
	var injectConflict bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/v2/" {
			return
		}
		ref := path.Base(r.URL.Path)
		if ref == target && r.Method == http.MethodGet {
			targetGets++
			// Simulate another writer winning after the initial check.
			if injectConflict && targetGets == 2 {
				manifests[target] = attempt
			}
		}
		if r.Method == http.MethodPut {
			if r.Header.Get("If-None-Match") != "*" {
				t.Error("referrer PUT missing If-None-Match")
			}
			if ref != target {
				t.Errorf("unexpected write to %q", ref)
			}
			body, _ := io.ReadAll(r.Body)
			puts++
			manifests[ref] = string(body)
			w.Header().Set("Docker-Content-Digest", digest.FromBytes(body).String())
			w.WriteHeader(201)
			return
		}
		data, found := manifests[ref]
		if !found {
			w.WriteHeader(404)
			io.WriteString(w, conversionUnknownManifest)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(data)))
		w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
		if r.Method == http.MethodGet {
			io.WriteString(w, data)
		} else {
			w.Header().Set("Docker-Content-Digest", digest.FromString(data).String())
		}
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	repo := host + "/team/app"
	image := repo + "@" + srcDigest.String()
	checker := newTestRegistryImageChecker(host, 2*time.Second, t.TempDir())
	ctx := t.Context()
	if got, err := checker.conversionSource(ctx, image); err != nil || got != srcDigest.String() {
		t.Fatalf("source: %s %v", got, err)
	}
	p := durable.Publication{ID: "test", Image: image, Conversion: true, Stage: "nydus", Phase: "selected", Source: repo + ":durable-test", Target: repo + ":" + target, Digest: exporter.String()}
	store := &directPublicationTestStore{pending: []durable.Publication{p}}
	x := &buildExecutor{cfg: config{Executor: executorConfig{repository: repo}}, publication: checker, store: store}
	if ok, err := x.publishOutput(ctx, p); !ok || err != nil {
		t.Fatalf("publication: %v %v", ok, err)
	}
	mu.Lock()
	out := manifests[target]
	mu.Unlock()
	var attached v1.Manifest
	if json.Unmarshal([]byte(out), &attached) != nil || attached.ArtifactType != nydusReferrerType ||
		attached.Subject == nil || attached.Subject.Digest != srcDigest || attached.Subject.Size != int64(len(original)) ||
		attached.Subject.MediaType != v1.MediaTypeImageManifest || !isNydusV5(attached) {
		t.Fatalf("wrong referrer: %s", out)
	}
	if got, err := checker.conversionSource(ctx, image); err != nil || got != "" {
		t.Fatalf("idempotent retry: %q %v", got, err)
	}
	// Lose the receipt after the PUT. Reconciliation must recognize the
	// transformed bytes while still fencing on the original exporter digest.
	p.Phase = "sending"
	store.pending = []durable.Publication{p}
	if ok, err := x.publishOutput(ctx, p); !ok || err != nil || len(store.pending) != 0 {
		t.Fatalf("reconciliation: %v %v", ok, err)
	}
	mu.Lock()
	if puts != 1 || manifests[srcDigest.String()] != original || manifests["durable-test"] != attempt {
		t.Fatal("unexpected write during recovery")
	}
	delete(manifests, target)
	injectConflict, targetGets = true, 0
	mu.Unlock()
	p.Phase = "selected"
	store.pending = []durable.Publication{p}
	if ok, err := x.publishOutput(ctx, p); ok || err == nil {
		t.Fatalf("conflicting publication: %v %v", ok, err)
	}
	mu.Lock()
	if puts != 1 || manifests[target] != attempt {
		t.Fatal("publisher failed to preserve the competing manifest")
	}
	mu.Unlock()
	if _, err := checker.conversionSource(ctx, image); err == nil {
		t.Fatal("accepted a conflicting artifact")
	}
	mu.Lock()
	manifests[srcDigest.String()] = original + " "
	mu.Unlock()
	if _, err := checker.conversionSource(ctx, image); err == nil || !strings.Contains(err.Error(), "source digest mismatch") {
		t.Fatalf("corrupt source: %v", err)
	}
}
