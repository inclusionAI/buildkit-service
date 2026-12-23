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

func TestConversionAdmissionRegistryAliases(t *testing.T) {
	f := newDurableHTTPFixture(t)
	checker := newTestRegistryImageChecker("registry-1.docker.io", time.Second, t.TempDir())
	checker.hostRules["docker.io"] = checker.hostRules["registry-1.docker.io"]
	f.server.images = checker
	f.server.cfg.Executor.repository = "docker.io/team/app,registry-1.docker.io/team/app"
	submit := func(image string, want int) string {
		t.Helper()
		payload := fmt.Sprintf(`{"image":%q,"image_type":"nydus"}`, image)
		res, body, msg := compat.Do(f.client, http.MethodPost, "/v2/conversions", strings.NewReader(payload), map[string]string{"Content-Type": "application/json"})
		if msg != "" || res.StatusCode != want {
			t.Fatalf("submit %q: %s %v %s", image, msg, res, body)
		}
		return strings.TrimSpace(string(body))
	}
	for _, suffix := range []string{":Release", "@" + fakeImageDigest} {
		f.server.durable.admission.EntryScope = "first"
		var view buildTaskView
		if json.Unmarshal([]byte(submit("docker.io/team/app"+suffix, 202)), &view) != nil || view.ID == "" {
			t.Fatal(view)
		}
		f.server.durable.admission.EntryScope = "second"
		if got := submit("registry-1.docker.io/team/app"+suffix, 202); got != `{"accepted":true}` {
			t.Fatal(got)
		}
	}
	f.server.cfg.Executor.repository = "*"
	for _, tc := range []struct{ host, port, other string }{
		{"registry.example.test", ":443", ":80"},
		{"localhost", ":80", ":443"},
	} {
		for _, h := range []string{tc.host, tc.host + tc.port, tc.host + tc.other} {
			checker.hostRules[h] = map[string]struct{}{h: {}}
		}
		for _, suffix := range []string{"/team/app:Release", "/team/app@" + fakeImageDigest} {
			f.server.durable.admission.EntryScope = "first"
			submit(tc.host+suffix, 202)
			f.server.durable.admission.EntryScope = "second"
			if got := submit(tc.host+tc.port+suffix, 202); got != `{"accepted":true}` {
				t.Fatal(got)
			}
			var view buildTaskView
			if json.Unmarshal([]byte(submit(tc.host+tc.other+suffix, 202)), &view) != nil || view.ID == "" {
				t.Fatal(view)
			}
		}
	}
	f.server.cfg.Executor.repository = "docker.io/team/app,registry.example.test/team/app"
	submit("registry-1.docker.io/team/app@"+fakeImageDigest, 403)
	submit("registry.example.test:443/team/app@"+fakeImageDigest, 403)
}

func TestDigestConversionPublicationAndRecovery(t *testing.T) {
	const cfgJSON = `{"os":"linux","architecture":"amd64","config":{}}`
	manifest := func(cfg string) string {
		return strings.Replace(conversionTestManifest(cfg), `"schemaVersion":2`, `"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"`, 1)
	}
	original := conversionTestManifest(cfgJSON)
	srcDigest := digest.FromString(original)
	nydusConfig := fmt.Sprintf(`{"os":"linux","architecture":"amd64","config":{"Labels":{"io.akernel.nydus.source-digest":%q}}}`, srcDigest)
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
	var denied int
	var lost, delayed, missingBootstrap, concurrent bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/v2/team/app/referrers/"+srcDigest.String() {
			w.Header().Set("Content-Type", v1.MediaTypeImageIndex)
			entries := refs
			if delayed {
				entries = nil
			}
			json.NewEncoder(w).Encode(map[string]any{"schemaVersion": 2, "manifests": entries})
			return
		}
		ref := path.Base(r.URL.Path)
		if r.Method == http.MethodHead && ref == digest.FromString("layer").String() {
			if missingBootstrap {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Docker-Content-Digest", ref)
			w.Header().Set("Content-Length", "5")
			return
		}
		if r.Method == http.MethodPut {
			if denied != 0 {
				w.WriteHeader(denied)
				return
			}
			body, _ := io.ReadAll(r.Body)
			if r.URL.Path != "/v2/team/app/manifests/"+digest.FromBytes(body).String() || r.Header.Get("Content-Type") != v1.MediaTypeImageManifest {
				t.Errorf("unexpected publication: %s", r.URL.Path)
			}
			puts++
			if concurrent {
				// A competing valid result is listed before our own.
				add(string(body) + " ")
			}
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
	for _, bad := range []string{
		strings.Replace(nydusConfig, srcDigest.String(), fakeImageDigest, 1),
		strings.Replace(nydusConfig, "amd64", "arm64", 1),
		strings.Replace(nydusConfig, "linux", "other", 1),
	} {
		raw := strings.Replace(attempt, digest.FromString(nydusConfig).String(), digest.FromString(bad).String(), 1)
		q := p
		q.Digest = digest.FromString(raw).String()
		mu.Lock()
		objects[digest.FromString(bad).String()] = bad
		objects[q.Digest] = raw
		mu.Unlock()
		if ok, err := x.publishOutput(ctx, q); ok || err == nil || !strings.Contains(err.Error(), "invalid Nydus config") || store.arms != 0 {
			t.Fatal(ok, err)
		}
	}
	var candidate v1.Manifest
	if err := json.Unmarshal([]byte(attempt), &candidate); err != nil {
		t.Fatal(err)
	}
	candidate.Annotations = map[string]string{"padding": ""}
	base, _ := json.Marshal(candidate)
	candidate.Annotations["padding"] = strings.Repeat("x", conversionMetadataLimit-len(base))
	large, _ := json.Marshal(candidate)
	q := p
	q.Digest = digest.FromBytes(large).String()
	mu.Lock()
	objects[q.Digest] = string(large)
	mu.Unlock()
	if ok, err := x.publishOutput(ctx, q); ok || err == nil || !strings.Contains(err.Error(), "oversized Nydus referrer") || store.arms != 0 {
		t.Fatal(ok, err)
	}
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		mu.Lock()
		denied = code
		mu.Unlock()
		store.pending = []durable.Publication{p}
		ok, err := x.publishOutput(ctx, p)
		want := durable.BuildFailureInfo{Code: fmt.Sprintf("acr_http_%d", code), Phase: "push", RegistryError: true}
		if ok || err != referrerDenied(code) || len(store.pending) != 0 || store.denial != want || strings.Contains(err.Error(), host) {
			t.Fatal(ok, err, store.denial)
		}
	}
	mu.Lock()
	denied = 0
	mu.Unlock()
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
				delete(objects, exporter.String())
				mu.Unlock()
				if ok, err := x.publishOutput(ctx, store.pending[0]); !ok || err != nil {
					t.Fatal(ok, err)
				}
			}
			mu.Lock()
			objects[exporter.String()] = attempt
			mu.Unlock()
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
	mu.Lock()
	missingBootstrap = true
	mu.Unlock()
	if _, err := checker.conversionSource(ctx, image); err == nil || !strings.Contains(err.Error(), "bootstrap") {
		t.Fatal(err)
	}
	// An external writer published a different, valid result while this solve ran.
	mu.Lock()
	missingBootstrap = false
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
	if got, err := checker.conversionSource(ctx, image); err != nil || got != "" {
		t.Fatalf("two valid results: %q %v", got, err)
	}
	if ok, err := x.publishOutput(ctx, p); !ok || err != nil || store.skips != 2 {
		t.Fatalf("two candidates: %v %v", ok, err)
	}
	mu.Lock()
	objects[refs[0].Digest.String()] = "corrupt"
	mu.Unlock()
	if got, err := checker.conversionSource(ctx, image); err != nil || got != "" {
		t.Fatalf("valid second result: %q %v", got, err)
	}
	mu.Lock()
	objects[refs[1].Digest.String()] = "corrupt"
	mu.Unlock()
	if ok, err := x.publishOutput(ctx, p); ok || err == nil {
		t.Fatal("invalid candidates authorized publication")
	}
	mu.Lock()
	if puts != 1 {
		t.Fatalf("duplicate PUT: %d", puts)
	}
	concurrent = true
	mu.Unlock()
	for _, loseReceipt := range []bool{false, true} {
		mu.Lock()
		refs, puts, lost = nil, 0, loseReceipt
		mu.Unlock()
		store.pending = []durable.Publication{p}
		skips := store.skips
		ok, err := x.publishOutput(ctx, p)
		if loseReceipt {
			if ok || err == nil || len(store.pending) != 1 {
				t.Fatal(ok, err)
			}
			mu.Lock()
			// Only the other result is visible during recovery.
			refs = refs[:1]
			mu.Unlock()
			ok, err = x.publishOutput(ctx, store.pending[0])
		}
		if !ok || err != nil || store.skips != skips+1 || len(store.pending) != 0 {
			t.Fatalf("concurrent publication (lost receipt=%v): %v %v", loseReceipt, ok, err)
		}
		mu.Lock()
		if puts != 1 {
			t.Fatalf("unexpected PUT count: %d", puts)
		}
		mu.Unlock()
	}
	mu.Lock()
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
		{"filtered", `"manifests":[]`, 200, false, false},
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
				if tc.name == "filtered" {
					w.Header().Add("OCI-Filters-Applied", "artifactType")
				}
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
			if tc.status == 403 && err != nil {
				info := classifyBuildFailure(err.Error())
				if info.Code != "acr_http_403" || info.Phase != "pull" || !info.RegistryError || strings.Contains(err.Error(), host) {
					t.Fatal(info, err)
				}
			}
			if exists || (err == nil) != tc.miss {
				t.Fatalf("exists=%v err=%v", exists, err)
			}
		})
	}
}
