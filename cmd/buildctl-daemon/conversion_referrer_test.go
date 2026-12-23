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
	if view.Image != src || view.RoutedTarget != src || submit(src, 202).ID != view.ID {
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
	manifest := func(cfg string) string {
		return strings.Replace(conversionTestManifest(cfg), `"schemaVersion":2`, `"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"`, 1)
	}
	original := manifest(cfgJSON)
	srcDigest := digest.FromString(original)
	nydusConfig := fmt.Sprintf(`{"config":{"Labels":{"io.akernel.nydus.source-digest":%q}}}`, srcDigest)
	attempt := strings.Replace(manifest(nydusConfig), `"layers":[]`, `"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","size":5,"digest":"`+digest.FromString("layer").String()+`","annotations":{"containerd.io/snapshot/nydus-bootstrap":"true","containerd.io/snapshot/nydus-fs-version":"5"}}]`, 1)
	exporter := digest.FromString(attempt)
	var mu sync.Mutex
	objects := map[string]string{srcDigest.String(): original, exporter.String(): attempt, digest.FromString(cfgJSON).String(): cfgJSON, digest.FromString(nydusConfig).String(): nydusConfig}
	var refs []v1.Descriptor
	add := func(raw string) {
		d := digest.FromString(raw)
		objects[d.String()] = raw
		refs = append(refs, v1.Descriptor{MediaType: v1.MediaTypeImageManifest, ArtifactType: nydusReferrerType, Digest: d, Size: int64(len(raw))})
	}
	var puts int
	var lost, delayed bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/v2/team/app/referrers/"+srcDigest.String() {
			w.Header().Set("Content-Type", v1.MediaTypeImageIndex)
			entries := refs
			if delayed {
				entries = nil
			}
			json.NewEncoder(w).Encode(map[string]any{"schemaVersion": 2, "mediaType": v1.MediaTypeImageIndex, "manifests": entries})
			return
		}
		ref := path.Base(r.URL.Path)
		if r.Method == http.MethodPut {
			body, _ := io.ReadAll(r.Body)
			if r.URL.Path != "/v2/team/app/manifests/"+digest.FromBytes(body).String() || r.Header.Get("Content-Type") != v1.MediaTypeImageManifest {
				t.Errorf("unexpected publication: %s", r.URL.Path)
			}
			puts++
			add(string(body))
			if lost {
				w.WriteHeader(503)
				return
			}
			w.Header().Set("Docker-Content-Digest", ref)
			w.WriteHeader(201)
			return
		}
		data, ok := objects[ref]
		if !ok {
			t.Errorf("unexpected lookup %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
		io.WriteString(w, data)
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
	p := durable.Publication{ID: "test", Conversion: true, Stage: "nydus", Phase: "selected", Source: repo + ":durable-test", Target: image, Digest: exporter.String()}
	store := &conversionPublicationStore{}
	x := &buildExecutor{cfg: config{Executor: executorConfig{repository: repo}}, publication: checker, store: store}
	for _, tc := range []string{"acknowledged", "lost response", "delayed index"} {
		t.Run(tc, func(t *testing.T) {
			mu.Lock()
			refs, puts = nil, 0
			lost, delayed = tc == "lost response", tc == "delayed index"
			mu.Unlock()
			store.pending = []durable.Publication{p}
			ok, err := x.publishOutput(ctx, p)
			if tc == "acknowledged" {
				if !ok || err != nil {
					t.Fatal(ok, err)
				}
			} else {
				if ok || len(store.pending) != 1 || store.pending[0].Phase != "sending" {
					t.Fatalf("released before confirmation: %v %v", ok, err)
				}
				mu.Lock()
				delayed = false
				mu.Unlock()
				if ok, err := x.publishOutput(ctx, store.pending[0]); !ok || err != nil {
					t.Fatal(ok, err)
				}
			}
			if got, err := checker.conversionSource(ctx, image); err != nil || got != "" {
				t.Fatalf("retry: %q %v", got, err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(store.pending) != 0 || puts != 1 || len(refs) != 1 || objects[srcDigest.String()] != original || objects[exporter.String()] != attempt {
				t.Fatalf("unexpected writes: %d", puts)
			}
			var m v1.Manifest
			if json.Unmarshal([]byte(objects[refs[0].Digest.String()]), &m) != nil || m.ArtifactType != nydusReferrerType || m.Subject == nil || m.Subject.Digest != srcDigest || m.Subject.Size != int64(len(original)) || !isNydusV5(m) {
				t.Fatalf("wrong referrer: %+v", m)
			}
		})
	}
	// Another scope published a different, valid result while this solve ran.
	mu.Lock()
	other := objects[refs[0].Digest.String()] + " "
	refs = nil
	add(other)
	mu.Unlock()
	store.pending = []durable.Publication{p}
	if ok, err := x.publishOutput(ctx, p); !ok || err != nil || store.skips != 1 {
		t.Fatalf("existing referrer: %v %v skips=%d", ok, err, store.skips)
	}
	mu.Lock()
	add(other + " ")
	mu.Unlock()
	if ok, err := x.publishOutput(ctx, p); ok || err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("two candidates: %v %v", ok, err)
	}
	mu.Lock()
	if puts != 1 {
		t.Fatalf("duplicate PUT: %d", puts)
	}
	objects[srcDigest.String()] = original + " "
	mu.Unlock()
	if _, err := checker.conversionSource(ctx, image); err == nil || !strings.Contains(err.Error(), "source digest mismatch") {
		t.Fatalf("corrupt source: %v", err)
	}
}

func TestDigestReferrerIndexRequiresAuthoritativeMiss(t *testing.T) {
	for _, tc := range []struct {
		name, body    string
		status        int
		partial, miss bool
	}{
		{"empty", `"manifests":[]`, 200, false, true},
		{"ACR null", `"manifests":null`, 200, false, true},
		{"other artifact", `"manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":42,"digest":"` + fakeImageDigest + `","artifactType":"other"}]`, 200, false, true},
		{"partial", `"manifests":[]`, 200, true, false},
		{"missing", `"annotations":{}`, 200, false, false},
		{"unsupported", `"manifests":[]`, 404, false, false},
		{"denied", `"manifests":[]`, 403, false, false},
		{"broken descriptor", `"manifests":[{}]`, 200, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v2/team/app/referrers/"+fakeImageDigest {
					t.Errorf("unexpected URL %s", r.URL.Path)
				}
				w.Header().Set("Content-Type", v1.MediaTypeImageIndex)
				if tc.partial {
					w.Header().Set("Link", `</next>; rel="next"`)
				}
				w.WriteHeader(tc.status)
				fmt.Fprintf(w, `{"schemaVersion":2,"mediaType":%q,%s}`, v1.MediaTypeImageIndex, tc.body)
			}))
			defer srv.Close()
			host := strings.TrimPrefix(srv.URL, "http://")
			checker := newTestRegistryImageChecker(host, time.Second, t.TempDir())
			exists, err := checker.conversionDestinationExists(t.Context(), host+"/team/app@"+fakeImageDigest)
			if exists || (err == nil) != tc.miss {
				t.Fatalf("exists=%v err=%v", exists, err)
			}
		})
	}
}
