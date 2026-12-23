package main

import (
	"context"
	"io"

	"buildctl-batch/internal/durable"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	docker "github.com/containerd/containerd/v2/core/remotes/docker"
	errdefs "github.com/containerd/errdefs"
	"github.com/opencontainers/go-digest"
	spec "github.com/opencontainers/image-spec/specs-go"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
)

// A signed blob redirect can omit Docker-Content-Digest. Verify length and check the digest
// when present.
func TestRegistryBlobFollowsSingleSignedRedirect(t *testing.T) {
	blob := []byte("redirected-blob")
	desc := v1.Descriptor{MediaType: v1.MediaTypeImageLayer, Digest: digest.FromBytes(blob), Size: int64(len(blob))}
	auth := docker.NewDockerAuthorizer()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, tc := range []struct {
		name      string
		length    string
		digestHdr string
		location  func(target string) string
		wantErr   string
	}{
		{"signed target without digest header", strconv.FormatInt(desc.Size, 10), "", nil, ""},
		{"size mismatch on target", "12", "", nil, "size mismatch"},
		{"wrong digest header on target", strconv.FormatInt(desc.Size, 10), digest.FromString("other").String(), nil, "reports digest"},
		{"scheme downgrade refused", strconv.FormatInt(desc.Size, 10), "", func(string) string { return "https://oss.example.test/signed" }, "refusing redirect"},
		{"redirect without location", strconv.FormatInt(desc.Size, 10), "", func(string) string { return "" }, "status 307"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodHead {
					t.Errorf("signed target got %s", r.Method)
				}
				if r.Header.Get("Authorization") != "" {
					t.Errorf("signed target must not carry credentials")
				}
				w.Header().Set("Content-Length", tc.length)
				if tc.digestHdr != "" {
					w.Header().Set("Docker-Content-Digest", tc.digestHdr)
				}
			}))
			defer target.Close()
			loc := target.URL + "/signed/blob"
			if tc.location != nil {
				loc = tc.location(target.URL)
			}
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if loc != "" {
					w.Header().Set("Location", loc)
				}
				w.WriteHeader(http.StatusTemporaryRedirect)
			}))
			defer origin.Close()
			host := strings.TrimPrefix(origin.URL, "http://")
			u := "http://" + host + "/v2/pilot/img/blobs/" + desc.Digest.String()
			err := checkRegistryBlob(t.Context(), client, auth, u, desc)
			if tc.wantErr == "" && err != nil {
				t.Fatalf("signed redirect must verify: %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("err=%v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestOversizedPrivateManifestIsNotAnAbsentAttempt(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
		w.Header().Set("Docker-Content-Digest", digest.FromString("existing").String())
		w.Header().Set("Content-Length", "8388608")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	checker := newTestRegistryImageChecker(host, time.Second, t.TempDir())
	if _, err := checker.checkManifestTag(t.Context(), host+"/pilot/img:attempt"); err == nil || errors.Is(err, errdefs.ErrNotFound) {
		t.Fatalf("expected inconclusive tag lookup, got %v", err)
	}
}

type recoveredOutputStore struct {
	*attemptTestStore
	output durable.Publication
}

func (s *recoveredOutputStore) SealOutput(_ context.Context, _ *durable.ExecutionLease, p durable.Publication) error {
	s.output = p
	return nil
}

func TestStageManifestVerifiesDependenciesAndFormat(t *testing.T) {
	for _, tc := range []struct {
		name, format           string
		boot, missing, success bool
	}{
		{"dockerhub", "oci", false, false, true}, {"oci", "oci", false, false, true}, {"nydus", "nydus", true, false, true}, {"no bootstrap", "nydus", false, false, false}, {"missing config", "nydus", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blob := []byte("fixture")
			layer := v1.Descriptor{MediaType: v1.MediaTypeImageLayerGzip, Digest: digest.FromBytes(blob), Size: int64(len(blob))}
			if tc.boot {
				layer.Annotations = map[string]string{"containerd.io/snapshot/nydus-bootstrap": "true"}
			}
			config := v1.Descriptor{MediaType: v1.MediaTypeImageConfig, Digest: digest.FromString("{}"), Size: 2}
			raw, err := json.Marshal(v1.Manifest{Versioned: spec.Versioned{SchemaVersion: 2}, MediaType: v1.MediaTypeImageManifest, Config: config, Layers: []v1.Descriptor{layer}})
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "/blobs/") {
					if r.Method != http.MethodHead {
						t.Error("unexpected full blob transfer")
						http.Error(w, "method", 405)
						return
					}
					d := layer
					if strings.HasSuffix(r.URL.Path, config.Digest.String()) {
						d = config
						if tc.missing {
							http.NotFound(w, r)
							return
						}
					}
					w.Header().Set("Content-Length", strconv.FormatInt(d.Size, 10))
					w.Header().Set("Docker-Content-Digest", d.Digest.String())
					return
				}
				w.Header().Set("Docker-Content-Digest", digest.FromBytes(raw).String())
				w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
				w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
				if r.Method == http.MethodGet {
					_, _ = w.Write(raw)
				}
			}))
			defer srv.Close()
			host := strings.TrimPrefix(srv.URL, "http://")
			checker := newTestRegistryImageChecker(host, time.Second, t.TempDir())
			if tc.name == "dockerhub" {
				localHost := host
				host = "docker.io"
				checker.hostRules = parseRegistryHostRules("docker.io=registry-1.docker.io")
				checker.transport = publicationTransport(func(req *http.Request) (*http.Response, error) {
					if req.URL.Host != "registry-1.docker.io" {
						return nil, fmt.Errorf("unexpected host %s", req.URL.Host)
					}
					local := req.Clone(req.Context())
					local.URL.Host = localHost
					local.URL.Scheme = "http"
					return http.DefaultTransport.RoundTrip(local)
				})
			}
			_, err = checker.inspectImage(context.Background(), host+"/pilot/img:one", tc.format, nil)
			if (err == nil) != tc.success {
				t.Fatalf("unexpected validation result: %v", err)
			}

			t.Run("owner received export error", func(t *testing.T) {
				x, lease, base, runner := newAttemptFixture(t)
				store := &recoveredOutputStore{attemptTestStore: base}
				x.store, x.publication = store, checker
				x.cfg.Executor.repository, x.cfg.Executor.tagPrefix = host+"/pilot/img", "out-"
				lease.Build.Image = x.cfg.Executor.repository + ":out-image"
				lease.Build.ImageType, lease.Build.Push = tc.format, true
				runner.err = &workerExportFailure{io.ErrUnexpectedEOF, durable.ExportFailed}
				logs := x.logs.start(x.files, lease)
				defer logs.close()
				result := x.runStages(t.Context(), lease, logs, func() {})
				if result.publish != tc.success || (result.err == nil) != tc.success {
					t.Fatal("adoption disagrees with manifest verification", result)
				}
				if tc.success && (store.output.Digest != digest.FromBytes(raw).String() || store.output.Source == store.output.Target) {
					t.Fatal("expected verified private attempt", store.output)
				}
				if !tc.success && store.output.Digest != "" {
					t.Fatal("invalid artifact was checkpointed", store.output)
				}
			})
		})
	}
}

func TestStageValidationSharesRegistryToken(t *testing.T) {
	blob := []byte("{}")
	desc := v1.Descriptor{MediaType: v1.MediaTypeImageConfig, Digest: digest.FromBytes(blob), Size: int64(len(blob))}
	manifest, err := json.Marshal(v1.Manifest{Versioned: spec.Versioned{SchemaVersion: 2}, MediaType: v1.MediaTypeImageManifest, Config: desc})
	if err != nil {
		t.Fatal(err)
	}
	var tokenRequests, blobChecks atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			tokenRequests.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"token":"inspection-token"}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer inspection-token" {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="http://%s/token",service="test",scope="repository:pilot/img:pull"`, r.Host))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if strings.Contains(r.URL.Path, "/blobs/") {
			if r.Method != http.MethodHead || !strings.HasSuffix(r.URL.Path, desc.Digest.String()) {
				t.Errorf("unexpected blob check %s %s", r.Method, r.URL.Path)
			}
			blobChecks.Add(1)
			w.Header().Set("Content-Length", strconv.FormatInt(desc.Size, 10))
			w.Header().Set("Docker-Content-Digest", desc.Digest.String())
			return
		}
		w.Header().Set("Docker-Content-Digest", digest.FromBytes(manifest).String())
		w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
		w.Header().Set("Content-Length", strconv.Itoa(len(manifest)))
		if r.Method == http.MethodGet {
			_, _ = w.Write(manifest)
		}
	}))
	defer registry.Close()
	host := strings.TrimPrefix(registry.URL, "http://")
	checker := newTestRegistryImageChecker(host, time.Second, t.TempDir())
	if _, err := checker.inspectImage(t.Context(), host+"/pilot/img:built", "oci", nil); err != nil {
		t.Fatal(err)
	}
	if tokenRequests.Load() != 1 || blobChecks.Load() != 1 {
		t.Fatalf("token transactions=%d, verified blobs=%d; want one of each", tokenRequests.Load(), blobChecks.Load())
	}
}

// A signed storage endpoint still needs an explicit host rule.
func TestRegistryBlobFollowsRedirectToWhitelistedOSSHost(t *testing.T) {
	blob := []byte("oss-redirected-blob")
	desc := v1.Descriptor{MediaType: v1.MediaTypeImageLayer, Digest: digest.FromBytes(blob), Size: int64(len(blob))}
	auth := docker.NewDockerAuthorizer()
	ossHost := "bucket.storage-west.example.org"
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.FormatInt(desc.Size, 10))
	}))
	defer target.Close()
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://"+ossHost+"/signed/blob")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer origin.Close()
	turl, err := url.Parse(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	ourl, err := url.Parse(origin.URL)
	if err != nil {
		t.Fatal(err)
	}
	originHost := strings.TrimPrefix(origin.URL, "https://")
	base := &hostMapTransport{hosts: map[string]string{ossHost: turl.Host, originHost: ourl.Host}, base: origin.Client().Transport}
	newClient := func(rules map[string]struct{}) *http.Client {
		return &http.Client{
			Transport:     &registryCheckTransport{base: base, allowedHosts: rules, registryHost: originHost},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	u := "https://" + originHost + "/v2/pilot/img/blobs/" + desc.Digest.String()
	allowed := newClient(map[string]struct{}{originHost: {}, "*.storage-*.example.org": {}})
	if err := checkRegistryBlob(t.Context(), allowed, auth, u, desc); err != nil {
		t.Fatalf("whitelisted OSS redirect must verify: %v", err)
	}
	refused := newClient(map[string]struct{}{originHost: {}})
	if err := checkRegistryBlob(t.Context(), refused, auth, u, desc); err == nil || !strings.Contains(err.Error(), "untrusted host") {
		t.Fatalf("missing OSS whitelist err=%v", err)
	}
}

func TestDockerHubAttemptTag404(t *testing.T) {
	c := newTestRegistryImageChecker("docker.io", time.Second, t.TempDir())
	c.hostRules = parseRegistryHostRules("docker.io=registry-1.docker.io")
	c.transport = publicationTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "registry-1.docker.io" || r.URL.Path != "/v2/test/image/manifests/attempt" {
			t.Errorf("unexpected probe %s", r.URL)
		}
		return &http.Response{StatusCode: 404, Status: "404 Not Found", Header: make(http.Header), Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
	})
	if _, err := c.checkManifestTag(t.Context(), "docker.io/test/image:attempt"); !errors.Is(err, errdefs.ErrNotFound) {
		t.Fatal(err)
	}
}
