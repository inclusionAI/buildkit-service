package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/distribution/reference"
	"github.com/labstack/echo/v4"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const conversionUnknownManifest = `{"errors":[{"code":"MANIFEST_UNKNOWN"}]}`

func conversionTestManifest(config string) string {
	return fmt.Sprintf(`{"schemaVersion":2,"layers":[],"config":{"mediaType":%q,"size":%d,"digest":%q}}`, ocispec.MediaTypeImageConfig, len(config), digest.FromString(config))
}

func TestParseConversionRequest(t *testing.T) {
	const image = "registry.example.com:5000/team/app:ReleaseV1"
	const media = "application/json"
	source := func(ref string) string { return fmt.Sprintf(`{"image":%q,"image_type":"nydus"}`, ref) }
	valid := source(image)
	checker := newTestRegistryImageChecker("registry.example.com:5000", time.Second, t.TempDir())
	server := &buildServer{images: checker}
	for _, tc := range []struct {
		name, contentType, body string
		status                  int
	}{
		{"valid", media + "; charset=utf-8", valid, 200},
		{"mixed host and tag case", media, source("REGISTRY.Example.COM:5000/team/app:ReleaseV1"), 200},
		{"repository case preserved", media, source("registry.example.com:5000/Team/app:ReleaseV1"), 400},
		{"domain with unicode", media, source("K.example.com:5000/team/app:v1"), 400},
		{"escaped duplicate key", media, strings.Replace(valid, "{", `{"im\u0061ge":"other",`, 1), 400},
		{"boundary", media, valid + strings.Repeat(" ", 4096-len(valid)), 200},
		{"oversize", media, valid + strings.Repeat(" ", 4097-len(valid)), 413},
		{"content type", "text/plain", valid, 415},
		{"missing type", media, `{"image":"registry.example.com:5000/team/app:v1"}`, 400},
		{"wrong type", media, strings.Replace(valid, "nydus", "oci", 1), 400},
		{"nested field", media, `{"image":{},"image_type":"nydus"}`, 400},
		{"unknown field", media, strings.Replace(valid, "{", `{"target":"other",`, 1), 400},
		{"duplicate field", media, strings.Replace(valid, "{", `{"image":"other",`, 1), 400},
		{"alternate spelling", media, strings.Replace(valid, "image_type", "Image_Type", 1), 400},
		{"array", media, "[" + valid + "]", 400},
		{"trailing input", media, valid + "{}", 400},
		{"missing registry", media, source("app:tag"), 400},
		{"port without tag", media, source("registry.example.com:5000/team/app"), 400},
		{"digest", media, source(image + "@" + fakeImageDigest), 400},
		{"nydus source", media, source(image + "_nydus_v3"), 400},
		{"destination overflow", media, source(image + strings.Repeat("a", 120)), 400},
		{"registry disallowed", media, source("other.example.com/team/app:v1"), 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", "/v2/conversions", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.contentType)
			c := echo.New().NewContext(req, httptest.NewRecorder())
			result, err := server.parseConversion(c)
			if tc.status == 200 {
				if result != image || err != nil {
					t.Fatalf("source %q, err=%v", result, err)
				}
				return
			}
			var input *submitInputError
			if result != "" || !errors.As(err, &input) || input.status != tc.status {
				t.Fatalf("source %q, err=%v, want HTTP %d", result, err, tc.status)
			}
		})
	}
}

func TestConversionDockerfilePreservesRegistry(t *testing.T) {
	for _, image := range []string{"docker.io/localhost/app:v1", "docker.io/example.org/app:v1", "docker.io/library/alpine:latest"} {
		t.Run(image, func(t *testing.T) {
			dir := t.TempDir()
			base, err := writeConversionDockerfile(dir, image, fakeImageDigest)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(filepath.Join(dir, "Dockerfile"))
			if err != nil {
				t.Fatal(err)
			}
			line, _, _ := strings.Cut(string(raw), "\n")
			ref, err := reference.ParseNormalizedNamed(strings.TrimPrefix(line, "FROM "))
			if err != nil || ref.String() != image+"@"+fakeImageDigest || line != "FROM "+base {
				t.Fatalf("pinned reference changed: %q, parsed %v, err %v", line, ref, err)
			}
		})
	}
}

func TestConversionRegistryAndPinnedDockerfile(t *testing.T) {
	const config = `{"config":{}}`
	manifest := conversionTestManifest(config)
	reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method %s", r.Method)
		}
		switch r.URL.Path {
		case "/v2/team/app/manifests/v1":
			w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
			w.Header().Set("Docker-Content-Digest", digest.FromString(manifest).String())
			io.WriteString(w, manifest)
		case "/v2/team/app/blobs/" + digest.FromString(config).String():
			io.WriteString(w, config)
		case "/v2/team/app/manifests/v1_nydus_v3":
			w.WriteHeader(404)
			io.WriteString(w, conversionUnknownManifest)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer reg.Close()
	host := strings.TrimPrefix(reg.URL, "http://")
	checker := newTestRegistryImageChecker(host, time.Second, t.TempDir())
	image := host + "/team/app:v1"
	d, err := checker.conversionSource(t.Context(), image)
	if err != nil || d != digest.FromString(manifest).String() {
		t.Fatalf("source %q, err=%v", d, err)
	}
	dir := t.TempDir()
	base, err := writeConversionDockerfile(dir, image, d)
	if err != nil || base != image+"@"+d {
		t.Fatalf("base %q, err=%v", base, err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "Dockerfile"))
	if err != nil || string(raw) != "FROM "+base+"\nLABEL io.akernel.nydus.source-digest="+d+"\n" {
		t.Fatalf("Dockerfile %q: %v", raw, err)
	}
	if _, err := writeConversionDockerfile(dir, image, "invalid"); err == nil {
		t.Fatal("invalid digest accepted")
	}
	delete(checker.hostRules, host)
	if _, err = checker.conversionSource(t.Context(), image); err == nil {
		t.Fatal("executor ignored removed registry permission")
	}
}

func TestConversionRegistryGuards(t *testing.T) {
	const config = `{"config":{}}`
	manifest := conversionTestManifest(config)
	onbuild := `{"config":{"OnBuild":["RUN false"]}}`
	bootstrap := strings.Replace(manifest, `"layers":[]`, `"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar","annotations":{"containerd.io/snapshot/nydus-bootstrap":"true"}}]`, 1)
	for _, tc := range []struct {
		name, source, blob, headerDigest string
	}{
		{"onbuild", conversionTestManifest(onbuild), onbuild, ""},
		{"nydus", bootstrap, config, ""},
		{"config mismatch", manifest, `{"config":{ }}`, ""},
		{"digest mismatch", manifest, config, fakeImageDigest},
		{"index", `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[]}`, config, ""},
		{"null config", conversionTestManifest("null"), "null", ""},
		{"artifact", strings.Replace(manifest, "{", `{"artifactType":"custom",`, 1), config, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/manifests/v1"):
					w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
					w.Header().Set("Docker-Content-Digest", tc.headerDigest)
					io.WriteString(w, tc.source)
				case strings.Contains(r.URL.Path, "/blobs/"):
					io.WriteString(w, tc.blob)
				default:
					t.Errorf("unexpected lookup %q", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer reg.Close()
			host := strings.TrimPrefix(reg.URL, "http://")
			checker := newTestRegistryImageChecker(host, time.Second, t.TempDir())
			if d, err := checker.conversionSource(t.Context(), host+"/team/app:v1"); err == nil || d != "" {
				t.Fatalf("unexpected result %q, err=%v", d, err)
			}
		})
	}
}

func TestConversionDestinationGuard(t *testing.T) {
	const config = `{"config":{}}`
	manifest := conversionTestManifest(config)
	for _, tc := range []struct {
		name            string
		code            int
		dest            string
		exists, wantErr bool
	}{
		{"published", 200, manifest, true, false},
		{"published index", 200, fmt.Sprintf(`{"schemaVersion":2,"mediaType":%q,"manifests":[{"mediaType":%q,"digest":%q,"size":%d}]}`, ocispec.MediaTypeImageIndex, ocispec.MediaTypeImageManifest, digest.FromString(manifest), len(manifest)), true, false},
		{"empty response", 200, "", false, true},
		{"invalid HTML", 200, "<html>access denied</html>", false, true},
		{"error response", 200, conversionUnknownManifest, false, true},
		{"invalid schema", 200, `{"schemaVersion":1,"manifests":[]}`, false, true},
		{"invalid index", 200, `{"schemaVersion":2,"manifests":[{}]}`, false, true},
		{"missing config", 200, `{"schemaVersion":2,"layers":[]}`, false, true},
		{"oversize metadata", 200, manifest + strings.Repeat(" ", conversionMetadataLimit+1-len(manifest)), false, true},
		{"not published", 404, conversionUnknownManifest, false, false},
		{"unknown with details", 404, `{"errors":[{"message":"missing","code":"MANIFEST_UNKNOWN","detail":{"Tag":"v1"}}]}`, false, false},
		{"duplicate code", 404, `{"errors":[{"code":"DENIED","code":"MANIFEST_UNKNOWN"}]}`, false, true},
		{"duplicate errors", 404, `{"errors":[],"errors":[{"code":"MANIFEST_UNKNOWN"}]}`, false, true},
		{"ambiguous 404", 404, "not found", false, true},
		{"mixed error", 404, `{"errors":[{"code":"MANIFEST_UNKNOWN"},{"code":"DENIED"}]}`, false, true},
		{"unauthorized", 401, conversionUnknownManifest, false, true},
		{"forbidden", 403, conversionUnknownManifest, false, true},
		{"redirect", 307, conversionUnknownManifest, false, true},
		{"unavailable", 503, conversionUnknownManifest, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/manifests/v1"):
					w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
					io.WriteString(w, manifest)
				case strings.Contains(r.URL.Path, "/blobs/"):
					io.WriteString(w, config)
				case strings.HasSuffix(r.URL.Path, "/manifests/v1_nydus_v3"):
					w.WriteHeader(tc.code)
					io.WriteString(w, tc.dest)
				default:
					t.Errorf("unexpected lookup %q", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer reg.Close()
			host := strings.TrimPrefix(reg.URL, "http://")
			checker := newTestRegistryImageChecker(host, time.Second, t.TempDir())
			image := host + "/team/app:v1"
			exists, err := checker.conversionDestinationExists(t.Context(), ensureNydusV3Suffix(image))
			if exists != tc.exists || (err != nil) != tc.wantErr {
				t.Fatalf("exists %t, err=%v", exists, err)
			}
			source, err := checker.conversionSource(t.Context(), image)
			if (source != "") != (!tc.exists && !tc.wantErr) || (err != nil) != tc.wantErr {
				t.Fatalf("source %q, err=%v", source, err)
			}
		})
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
			io.WriteString(w, conversionUnknownManifest)
		default:
			w.Header().Set("Content-Type", ocispec.MediaTypeImageManifest)
			io.WriteString(w, conversionTestManifest(config))
		}
	}))
	defer reg.Close()
	host := strings.TrimPrefix(reg.URL, "http://")
	checker := newTestRegistryImageChecker(host, 2*time.Second, t.TempDir())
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
	// Wildcards admitted for unauthenticated HEAD requests cannot authorize
	// downloading a source config. The exact host must be present.
	checker.hostRules[host]["*"] = struct{}{}
	check(false, 0)
	checker.hostRules[host][u.Host] = struct{}{}
	check(true, 1)
	location.Store(storage.URL + "/again?sig=private")
	check(false, 2)
	location.Store("http://" + u.Host + "/data?sig=private")
	check(false, 2)
}

func TestConversionRegistryBearerHostPolicy(t *testing.T) {
	var tokenHits atomic.Int32
	const user = "fixture"
	const secret = "fixture-only" // pragma: allowlist secret
	tokens := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tokenHits.Add(1)
		// ACR can reject OAuth POST, followed by a Basic-authenticated GET.
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		u, p, ok := r.BasicAuth()
		if !ok || u != user || p != secret {
			t.Error("missing Docker credentials")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		io.WriteString(w, `{"token":"test-access"}`)
	}))
	defer tokens.Close()
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-access" {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="test",scope="repository:team/app:pull"`, tokens.URL))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, conversionUnknownManifest)
	}))
	defer registry.Close()
	host := strings.TrimPrefix(registry.URL, "http://")
	checker := newTestRegistryImageChecker(host, time.Second, t.TempDir())
	config := fmt.Sprintf(`{"auths":{%q:{"auth":%q}}}`, host, base64.StdEncoding.EncodeToString([]byte(user+":"+secret)))
	if err := os.WriteFile(filepath.Join(checker.configDir, "config.json"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	checker.transport = tokens.Client().Transport
	checker.hostRules[host]["*"] = struct{}{}
	target := host + "/team/app:v1_nydus_v3"
	if _, err := checker.conversionDestinationExists(t.Context(), target); err == nil || tokenHits.Load() != 0 {
		t.Fatal("wildcard admitted cross-host authentication")
	}
	checker.hostRules[host][strings.TrimPrefix(tokens.URL, "https://")] = struct{}{}
	if exists, err := checker.conversionDestinationExists(t.Context(), target); err != nil || exists || tokenHits.Load() != 2 {
		t.Fatalf("trusted token endpoint, exists=%t err=%v hits=%d", exists, err, tokenHits.Load())
	}
	delete(checker.hostRules[host], host)
	if checker.allowsConversion(host) {
		t.Fatal("wildcard admitted a registry GET")
	}
}
