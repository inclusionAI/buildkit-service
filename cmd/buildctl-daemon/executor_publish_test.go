package main

import (
	"buildctl-batch/internal/durable"
	"buildctl-batch/internal/livelimits"
	"context"
	"errors"
	"fmt"
	digest "github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPrivateAttemptAndExclusiveTarget(t *testing.T) {
	const repo = "registry.example.test/pilot/app"
	const prefix = "trial-"
	one, final, err := publicationRefs(repo+":trial-one", "durable-first-1-oci", repo, prefix)
	two, _, other := publicationRefs(repo+":trial-one", "durable-first-2-oci", repo, prefix)
	if err != nil || other != nil || one == two || one == final || final != repo+":trial-one" {
		t.Fatal(one, two, final, err, other)
	}
	for _, target := range []string{repo + ":latest", repo + ":durable-first-1-oci", repo + "-other:trial-one", "docker.io/library/demo:trial-one"} {
		if _, _, err := publicationRefs(target, "durable-first-1-oci", repo, prefix); err == nil {
			t.Errorf("accepted out-of-scope target %s", target)
		}
	}
}

type directPublicationTestStore struct {
	executorStore
	pending      []durable.Publication
	retryAllowed bool
}

func (s *directPublicationTestStore) PublicationForExecution(_ context.Context, l *durable.ExecutionLease) (durable.Publication, error) {
	if len(s.pending) == 0 || s.pending[0].ID != l.Build.ID {
		return durable.Publication{}, durable.ErrNoExecution
	}
	return s.pending[0], nil
}
func (s *directPublicationTestStore) AdvancePublication(_ context.Context, p durable.Publication, verified bool) (bool, error) {
	if len(s.pending) == 0 || p != s.pending[0] {
		return false, nil
	}
	if verified {
		s.pending = s.pending[1:]
		return true, nil
	}
	if p.Phase == "sending" && s.retryAllowed {
		s.retryAllowed = false
		return true, nil
	}
	if p.Phase != "selected" {
		return false, nil
	}
	s.pending[0].Phase = "sending"
	return true, nil
}

func TestDirectExecutorPublishesBothAndRecoversUnconfirmedWrite(t *testing.T) {
	const manifest = `{"schemaVersion":2}`
	hash := digest.FromString(manifest).String()
	for _, fault := range []string{"healthy", "redirect307", "redirect308", "write_missing", "receipt_lost", "source_unavailable", "target_preflight"} {
		t.Run(fault, func(t *testing.T) {
			var mu sync.Mutex
			var puts []string
			var heads int
			headDown := fault == "target_preflight"
			sourceDown := fault == "source_unavailable"
			available := map[string]bool{"durable-oci": true, "durable-nydus": true, hash: true}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if r.URL.Path == "/v2/" {
					w.WriteHeader(http.StatusOK)
					return
				}
				tag := path.Base(r.URL.Path)
				switch r.Method {
				case http.MethodPut:
					data, err := io.ReadAll(io.LimitReader(r.Body, 1024))
					if err != nil || string(data) != manifest {
						t.Errorf("invalid manifest %q %v", data, err)
					}
					puts = append(puts, tag)
					if strings.HasPrefix(fault, "redirect") && len(puts) == 1 {
						w.Header().Set("Location", "/unexpected-replay")
						if fault == "redirect307" {
							w.WriteHeader(307)
						} else {
							w.WriteHeader(308)
						}
						return
					}
					// Simulate an armed write whose delivery cannot be confirmed.
					if fault != "write_missing" || len(puts) > 1 {
						available[tag] = true
					}
					if fault == "receipt_lost" && len(puts) == 1 {
						// The registry stores the manifest, but the sender loses its receipt.
						conn, _, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						_ = conn.Close()
						return
					}
					w.Header().Set("Docker-Content-Digest", hash)
					w.WriteHeader(http.StatusCreated)
				default:
					if headDown && tag == "out-oci" && r.Method == http.MethodHead {
						heads++
						if heads >= 2 {
							w.WriteHeader(http.StatusServiceUnavailable)
							return
						}
					}
					if (fault == "source_unavailable" || fault == "target_preflight") && tag == "out-oci" && !available[tag] {
						w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
						w.Header().Set("Docker-Content-Digest", digest.FromString("previous").String())
						w.Header().Set("Content-Length", "8")
						return
					}
					if sourceDown && (tag == "durable-oci" || tag == hash) {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					if !available[tag] {
						http.NotFound(w, r)
						return
					}
					w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
					w.Header().Set("Docker-Content-Digest", hash)
					w.Header().Set("Content-Length", fmt.Sprint(len(manifest)))
					if r.Method == http.MethodGet {
						_, _ = io.WriteString(w, manifest)
					}
				}
			}))
			defer srv.Close()
			host := strings.TrimPrefix(srv.URL, "http://")
			repo := host + "/test/image"
			store := &directPublicationTestStore{}
			for _, stage := range []string{"oci", "nydus"} {
				store.pending = append(store.pending, durable.Publication{ID: "build", Stage: stage, Phase: "selected", Digest: hash, Source: repo + ":durable-" + stage, Target: repo + ":out-" + stage})
			}
			x := &buildExecutor{cfg: config{Executor: executorConfig{repository: "first.example/test/image," + repo, tagPrefix: "out-"}}, store: store, publication: newTestRegistryImageChecker(host, time.Second, t.TempDir()), publicationSlots: livelimits.New(1)}
			l := &durable.ExecutionLease{Build: &durable.BuildRecord{ID: "build", ImageType: imageTypeBoth}}
			err := x.publishExecution(t.Context(), l)
			if fault == "source_unavailable" || fault == "target_preflight" {
				if err == nil || len(puts) != 0 || store.pending[0].Phase != "selected" {
					t.Fatalf("source error armed write: err=%v puts=%v state=%v", err, puts, store.pending)
				}
				mu.Lock()
				sourceDown = false
				headDown = false
				mu.Unlock()
				if err := x.publishExecution(t.Context(), l); err != nil {
					t.Fatal(err)
				}
			} else if fault != "healthy" {
				if err == nil || len(store.pending) != 2 || store.pending[0].Phase != "sending" {
					t.Fatal("expected an unconfirmed write", err, store.pending)
				}
				// A missing tag must wait for the database cooldown. A matching tag can finish immediately.
				if err := x.publishExecution(t.Context(), l); err != nil {
					t.Fatal(err)
				}
				if fault == "write_missing" || strings.HasPrefix(fault, "redirect") {
					if len(store.pending) != 2 {
						t.Fatal("resend before grant", store.pending)
					}
					store.retryAllowed = true
					if err := x.publishExecution(t.Context(), l); err != nil {
						t.Fatal(err)
					}
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if len(store.pending) != 0 {
				t.Fatal(store.pending)
			}
			mu.Lock()
			want := []string{"out-oci", "out-nydus"}
			if fault == "write_missing" || strings.HasPrefix(fault, "redirect") {
				want = []string{"out-oci", "out-oci", "out-nydus"}
			}
			if !slices.Equal(want, puts) {
				t.Errorf("wanted PUTs %v, got %v", want, puts)
			}
			mu.Unlock()
			x.publicationSlots.Try()
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := x.publishExecution(ctx, l); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

func TestPublicationTargetsFollowSubmittedRepository(t *testing.T) {
	const repos = "one.example/team/image,two.example/team/image"
	for _, repo := range []string{"one.example/team/image", "two.example/team/image"} {
		src, dst, err := publicationRefs(repo+":trial-one", "durable-attempt", repos, "trial-")
		if err != nil || src != repo+":durable-attempt" || dst != repo+":trial-one" {
			t.Fatalf("%s: %s %s %v", repo, src, dst, err)
		}
	}
	if _, _, err := publicationRefs("three.example/team/image:trial-one", "durable-attempt", repos, "trial-"); err == nil {
		t.Fatal("unlisted repository accepted")
	}
}

func TestPublicationAnyRepository(t *testing.T) {
	for _, tc := range []struct {
		image string
		ok    bool
	}{
		{"registry.example/other/project:release", true},
		{"registry.example/other/project:durable-attempt", false},
	} {
		_, _, err := publicationRefs(tc.image, "durable-attempt", "*", "")
		if (err == nil) != tc.ok {
			t.Errorf("target %s: %v", tc.image, err)
		}
	}
}

type conversionPublicationStore struct {
	directPublicationTestStore
	arms, skips int
	denial      durable.BuildFailureInfo
}

func (s *conversionPublicationStore) RejectReferrer(ctx context.Context, p durable.Publication, detail string, info durable.BuildFailureInfo) error {
	s.denial = info
	s.pending = nil
	return nil
}

func (s *conversionPublicationStore) AdvancePublication(ctx context.Context, p durable.Publication, verified bool) (bool, error) {
	if !verified {
		if p.Phase == "selected" && len(s.pending) > 0 {
			s.pending[0].Referrer = p.Referrer
		}
		s.arms++
	}
	return s.directPublicationTestStore.AdvancePublication(ctx, p, verified)
}

func (s *conversionPublicationStore) SkipConversionPublication(_ context.Context, p durable.Publication) (bool, error) {
	s.skips++
	if p.Phase == "sending" && p.Referrer != "" {
		s.pending = nil
		return true, nil
	}
	return p.Phase == "selected", nil
}

// Both the initial lookup and the containerd pusher's later HEAD can observe a
// conflicting tag. Neither observation may be overridden by a stale 404.
func TestConversionPublicationChecksBeforePUT(t *testing.T) {
	for _, tc := range []struct {
		name        string
		heads, gets []string
		sending     bool
		puts, skips int
		done        bool
	}{
		{name: "initial HEAD conflicts with GET", heads: []string{"other", "missing"}, gets: []string{"missing"}},
		{name: "tag appeared at pusher HEAD", heads: []string{"missing", "other"}, gets: []string{"missing"}},
		{name: "retry sees new owner", heads: []string{"missing", "other"}, gets: []string{"missing"}, sending: true},
		{name: "tag appeared before PUT", heads: []string{"missing"}, gets: []string{"missing", "other"}},
		{name: "last GET ambiguous", heads: []string{"missing"}, gets: []string{"missing", "ambiguous"}},
		{name: "existing tag", heads: []string{"other"}, gets: []string{"other"}, skips: 1, done: true},
		{name: "previous PUT may be outstanding", heads: []string{"other"}, gets: []string{"other"}, sending: true},
		{name: "matching receipt", heads: []string{"same"}, gets: []string{"same"}, done: true},
		{name: "matching at pusher HEAD", heads: []string{"missing", "same"}, gets: []string{"missing", "same"}, done: true},
		{name: "new tag", heads: []string{"missing"}, gets: []string{"missing"}, puts: 1, done: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const target = "app_nydus_v3"
			manifest := conversionTestManifest("{}")
			want := digest.FromString(manifest).String()
			var mu sync.Mutex
			puts := 0
			next := func(sequence *[]string) string {
				v := (*sequence)[0]
				if len(*sequence) > 1 {
					*sequence = (*sequence)[1:]
				}
				return v
			}
			reg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if r.URL.Path == "/v2/" {
					w.WriteHeader(http.StatusOK)
					return
				}
				data := manifest
				if path.Base(r.URL.Path) == target {
					if r.Method == http.MethodPut {
						puts++
						if r.Header.Get("If-None-Match") != "*" {
							t.Error("conversion PUT missing If-None-Match")
						}
						w.Header().Set("Docker-Content-Digest", want)
						w.WriteHeader(http.StatusCreated)
						return
					}
					if puts == 0 {
						var state string
						if r.Method == http.MethodHead {
							state = next(&tc.heads)
						} else {
							state = next(&tc.gets)
						}
						switch state {
						case "other":
							data = conversionTestManifest("{ }")
						case "ambiguous", "missing":
							w.WriteHeader(http.StatusNotFound)
							if state == "missing" {
								io.WriteString(w, conversionUnknownManifest)
							}
							return
						}
					}
				}
				w.Header().Set("Content-Type", v1.MediaTypeImageManifest)
				w.Header().Set("Docker-Content-Digest", digest.FromString(data).String())
				w.Header().Set("Content-Length", fmt.Sprint(len(data)))
				if r.Method == http.MethodGet {
					io.WriteString(w, data)
				}
			}))
			defer reg.Close()
			host := strings.TrimPrefix(reg.URL, "http://")
			repo := host + "/team/app"
			p := durable.Publication{ID: "build", Conversion: true, Stage: "nydus", Phase: "selected", Source: repo + ":durable-nydus", Target: repo + ":" + target, Digest: want}
			if tc.sending {
				p.Phase = "sending"
			}
			store := &conversionPublicationStore{}
			store.pending = []durable.Publication{p}
			store.retryAllowed = tc.sending
			x := buildExecutor{cfg: config{Executor: executorConfig{repository: repo}}, store: store, publication: newTestRegistryImageChecker(host, time.Second, t.TempDir())}
			ok, err := x.publishOutput(t.Context(), p)
			mu.Lock()
			defer mu.Unlock()
			if puts != tc.puts || store.arms != tc.puts || store.skips != tc.skips || ok != tc.done || (ok && err != nil) {
				t.Fatalf("PUTs=%d authorizations=%d skips=%d verified=%t err=%v", puts, store.arms, store.skips, ok, err)
			}
		})
	}
}
