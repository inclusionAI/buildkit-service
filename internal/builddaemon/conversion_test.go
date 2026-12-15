package builddaemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const unknownManifest = `{"errors":[{"code":"MANIFEST_UNKNOWN"}]}`

func postConversion(t *testing.T, h http.Handler, body string, status int) buildTaskView {
	t.Helper()
	req := httptest.NewRequest("POST", "/v1/conversions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer test")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != status {
		t.Fatalf("want %d, got %d: %s", status, rec.Code, rec.Body.String())
	}
	var task buildTaskView
	if status == http.StatusAccepted && (json.Unmarshal(rec.Body.Bytes(), &task) != nil || task.ID == "") {
		t.Fatalf("missing conversion task ID: %s", rec.Body.String())
	}
	return task
}

func conversionBody(image string) string {
	return fmt.Sprintf(`{"image":%q,"image_type":"nydus"}`, image)
}

func conversionManifest(config string) string {
	return fmt.Sprintf(`{"schemaVersion":2,"layers":[],"config":{"mediaType":%q,"size":%d,"digest":%q}}`, ocispec.MediaTypeImageConfig, len(config), digest.FromString(config))
}

func TestConversionAPI(t *testing.T) {
	const config = `{"config":{}}`
	manifest := conversionManifest(config)
	ready, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer access" && r.URL.Path != "/token" {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="http://%s/token",service="test",scope="repository:team/app:pull"`, r.Host))
			w.WriteHeader(401)
			return
		}
		switch r.URL.Path {
		case "/token":
			io.WriteString(w, `{"token":"access"}`)
		case "/v2/team/app/manifests/v1":
			close(ready)
			<-release
			w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
			io.WriteString(w, manifest)
		case "/v2/team/app/blobs/" + digest.FromString(config).String():
			io.WriteString(w, config)
		case "/v2/team/app/manifests/v1_nydus_v3":
			w.WriteHeader(404)
			io.WriteString(w, unknownManifest)
		default:
			http.NotFound(w, r)
		}
	}))
	defer reg.Close()
	defer unblock()
	host := strings.TrimPrefix(reg.URL, "http://")
	image := host + "/team/app:v1"
	runner := &fakeRunner{}
	s := newTestServer(t, "test", runner)
	s.images = newTestRegistryImageChecker(t, host, 3*time.Second, "")
	s.cfg.MaxRetainedTasks = 1
	h := s.routes()
	first := postConversion(t, h, conversionBody(image), 202)
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("source lookup never started")
	}
	// Both requests complete while the registry is blocked. Duplicates bypass the task limit.
	if dup := postConversion(t, h, conversionBody(image), 202); dup.ID != first.ID {
		t.Fatalf("duplicate task %s", dup.ID)
	}
	postConversion(t, h, conversionBody(image+"2"), 429)
	unblock()
	waitForTaskStatus(t, s, first.ID, buildStatusSucceeded)
	if s.store.pendingConversion(image) != nil {
		t.Fatal("finished conversion still pending")
	}
	reqs := runner.snapshot()
	if len(reqs) != 1 || reqs[0].Image != image+"_nydus_v3" || reqs[0].Format != "nydus" {
		t.Fatalf("unexpected builds: %#v", reqs)
	}
	body, err := os.ReadFile(filepath.Join(reqs[0].ContextDir, "Dockerfile"))
	d := digest.FromString(manifest).String()
	if err != nil || string(body) != "FROM "+image+"@"+d+"\nLABEL io.akernel.nydus.source-digest="+d+"\n" {
		t.Fatalf("Dockerfile %q: %v", body, err)
	}
}

func TestConversionBlobRedirect(t *testing.T) {
	const config = `{"config":{}}`
	var hits atomic.Int32
	storage := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("Authorization") != "" || r.Referer() != "" || r.URL.Query().Get("sig") != "private" {
			t.Error("unexpected storage credentials or missing signature")
		}
		if r.URL.Path == "/again" {
			http.Redirect(w, r, "/data", 307)
			return
		}
		io.WriteString(w, config)
	}))
	defer storage.Close()
	var location atomic.Value
	location.Store(storage.URL + "/data?sig=private")
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/token":
			io.WriteString(w, `{"token":"access"}`)
		case r.Header.Get("Authorization") != "Bearer access":
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="http://%s/token",service="test"`, r.Host))
			w.WriteHeader(401)
		case strings.Contains(r.URL.Path, "/blobs/"):
			http.Redirect(w, r, location.Load().(string), 307)
		case strings.HasSuffix(r.URL.Path, "_nydus_v3"):
			w.WriteHeader(404)
			io.WriteString(w, unknownManifest)
		default:
			w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
			io.WriteString(w, conversionManifest(config))
		}
	}))
	defer reg.Close()
	host := strings.TrimPrefix(reg.URL, "http://")
	checker := newTestRegistryImageChecker(t, host, 2*time.Second, "")
	checker.transport = storage.Client().Transport
	check := func(wantOK bool, wantHits int32) {
		t.Helper()
		value, err := checker.conversionSource(context.Background(), host+"/team/app:v1")
		if (err == nil && value != "") != wantOK || hits.Load() != wantHits || strings.Contains(fmt.Sprint(err), "private") {
			t.Fatalf("redirect result %q, err=%v, hits=%d", value, err, hits.Load())
		}
	}
	check(false, 0)
	u, _ := url.Parse(storage.URL)
	checker.hostRules[host][u.Host] = struct{}{}
	check(true, 1)
	location.Store(storage.URL + "/again?sig=private")
	check(false, 2)
	location.Store("http://" + u.Host + "/data?sig=private")
	check(false, 2)
}

func TestConversionCancelWhileQueued(t *testing.T) {
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a queued conversion contacted the registry before acquiring a slot")
	}))
	defer reg.Close()
	host := strings.TrimPrefix(reg.URL, "http://")
	s := newTestServer(t, "", &fakeRunner{})
	s.images = newTestRegistryImageChecker(t, host, time.Second, "")
	s.globalSem = newGlobalSem(1)
	s.globalSem <- struct{}{}
	h := s.routes()
	body := conversionBody(host + "/team/app:v1")
	var previous string
	for range 2 {
		task := postConversion(t, h, body, 202)
		if task.ID == previous {
			t.Fatal("canceled task reused")
		}
		previous = task.ID
		snapshot, _ := s.store.get(task.ID)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("DELETE", "/v1/builds/"+task.ID, nil))
		if rec.Code != 202 || s.store.pendingConversion(task.Image) != nil {
			t.Fatalf("cancellation failed: %d %s", rec.Code, rec.Body.String())
		}
		select {
		case <-snapshot.done:
		case <-time.After(2 * time.Second):
			t.Fatal("canceled task did not exit")
		}
	}
}

func TestConversionGuards(t *testing.T) {
	const config = `{"config":{}}`
	manifest := conversionManifest(config)
	onbuild := `{"config":{"OnBuild":["RUN false"]}}`
	bootstrap := strings.Replace(manifest, `"layers":[]`, `"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar","annotations":{"containerd.io/snapshot/nydus-bootstrap":"true"}}]`, 1)
	for _, tc := range []struct {
		name, source, blob string
		code               int
		dest, status       string
	}{
		{"published", manifest, config, 200, manifest, buildStatusSucceeded},
		{"ambiguous 404", manifest, config, 404, "not found", buildStatusFailed},
		{"mixed error", manifest, config, 404, `{"errors":[{"code":"MANIFEST_UNKNOWN"},{"code":"DENIED"}]}`, buildStatusFailed},
		{"unauthorized", manifest, config, 401, unknownManifest, buildStatusFailed},
		{"redirect", manifest, config, 307, unknownManifest, buildStatusFailed},
		{"onbuild", conversionManifest(onbuild), onbuild, 404, unknownManifest, buildStatusFailed},
		{"nydus", bootstrap, config, 404, unknownManifest, buildStatusFailed},
		{"config mismatch", manifest, `{"config":{ }}`, 404, unknownManifest, buildStatusFailed},
		{"index", `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}`, config, 404, unknownManifest, buildStatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/manifests/v1"):
					w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
					io.WriteString(w, tc.source)
				case strings.Contains(r.URL.Path, "/blobs/"):
					io.WriteString(w, tc.blob)
				case strings.HasSuffix(r.URL.Path, "/manifests/v1_nydus_v3"):
					w.WriteHeader(tc.code)
					io.WriteString(w, tc.dest)
				default:
					http.NotFound(w, r)
				}
			}))
			defer reg.Close()
			runner := &fakeRunner{}
			s := newTestServer(t, "test", runner)
			host := strings.TrimPrefix(reg.URL, "http://")
			s.images = newTestRegistryImageChecker(t, host, time.Second, "")
			s.globalSem = newGlobalSem(1)
			image := host + "/team/app:v1"
			task := postConversion(t, s.routes(), conversionBody(image), 202)
			waitForTaskStatus(t, s, task.ID, tc.status)
			if len(runner.snapshot()) != 0 || s.store.pendingConversion(image) != nil || len(s.globalSem) != 0 {
				t.Fatal("unexpected build or leaked slot")
			}
		})
	}
}

func TestConversionValidation(t *testing.T) {
	s := newTestServer(t, "test", &fakeRunner{})
	s.images = newTestRegistryImageChecker(t, "reg.local", time.Second, "")
	h := s.routes()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/conversions", nil))
	if rec.Code != 401 {
		t.Fatalf("auth: got %d", rec.Code)
	}
	for _, image := range []string{"app:tag", "reg.local:5000/team/app", "reg.local/team/app@" + fakeImageDigest, "reg.local/team/app:v1_nydus_v3", "reg.local/team/app:" + strings.Repeat("t", 128)} {
		postConversion(t, h, conversionBody(image), 400)
	}
	valid := conversionBody("reg.local/team/app:v1")
	postConversion(t, h, strings.Replace(valid, "nydus", "oci", 1), 400)
	postConversion(t, h, valid+"{}", 400)
	postConversion(t, h, strings.Replace(valid, "{", `{"target":"other",`, 1), 400)
	postConversion(t, h, valid+strings.Repeat(" ", 4096), 413)
	postConversion(t, h, conversionBody("other.local/team/app:v1"), 403)
	s.modes.configs[defaultBuildMode] = buildModeConfig{RoutingEnabled: true}
	postConversion(t, h, valid, 503)
	if s.store.len() != 0 {
		t.Fatal("invalid request created a task")
	}
}
