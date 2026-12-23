package main

import (
	"buildctl-batch/internal/durable"
	"buildctl-batch/internal/livelimits"
	"context"
	"errors"
	"fmt"
	"github.com/opencontainers/go-digest"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type reuseFixture struct {
	*directCheckpointStore
	d        string
	scenario string
	reused   bool
}

func (s *reuseFixture) JoinDirect(_ context.Context, l *durable.ExecutionLease, key string) (durable.DirectReceipt, error) {
	if s.scenario == "db-error" {
		return durable.DirectReceipt{}, errors.New("unavailable")
	}
	return durable.DirectReceipt{ID: "leader", Key: key, Generation: 1, Digest: s.d}, nil
}
func (s *reuseFixture) RecordDirect(context.Context, durable.DirectReceipt, string) error { return nil }
func (s *reuseFixture) DirectStatus(context.Context, durable.DirectReceipt) (string, error) {
	return "", errors.New("leader lost")
}
func (s *reuseFixture) FinishDirectReuse(context.Context, *durable.ExecutionLease, durable.DirectReceipt) (bool, error) {
	if s.scenario == "stale" {
		return false, nil
	}
	s.reused = true
	return true, nil
}
func TestDirectReuseRegistry(t *testing.T) {
	for _, scenario := range []string{"ok", "missing", "missing-blob", "deleted-during-check", "changed", "stale", "db-error", "lost", "no-cache", "busy", "deadline", "invalid"} {
		t.Run(scenario, func(t *testing.T) {
			raw := []byte(fmt.Sprintf(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"%s","size":2},"layers":[]}`, digest.FromString("{}")))
			var visited atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				blob := strings.Contains(r.URL.Path, "/blobs/")
				if blob {
					visited.Store(true)
				}
				if scenario == "deleted-during-check" && !blob && visited.Load() {
					http.NotFound(w, r)
					return
				}
				if scenario == "missing" || blob && scenario == "missing-blob" {
					http.NotFound(w, r)
					return
				}
				body := raw
				if blob {
					body = []byte("{}")
				}
				w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
				w.Header().Set("Docker-Content-Digest", digest.FromBytes(body).String())
				w.Header().Set("Content-Length", fmt.Sprint(len(body)))
				if r.Method == http.MethodGet {
					_, _ = w.Write(body)
				}
			}))
			defer srv.Close()
			x, l, base, runner := directFixture(t)
			host := strings.TrimPrefix(srv.URL, "http://")
			x.publication = newTestRegistryImageChecker(host, time.Second, t.TempDir())
			x.cfg.Executor.repository = host + "/pilot"
			l.Build.Image = x.cfg.Executor.repository + ":test"
			s := &reuseFixture{directCheckpointStore: base, d: digest.FromBytes(raw).String(), scenario: scenario}
			x.store = s
			x.followers = livelimits.New(followerLimit(2, 2))
			if scenario != "no-cache" {
				l.Build.Options = []byte("{}")
			}
			if scenario != "deadline" {
				l.Build.DeadlineAt = time.Now().Add(time.Hour)
			}
			switch scenario {
			case "lost":
				s.d = ""
			case "busy":
				x.followers.Try()
			case "changed":
				s.d = digest.FromString("old").String()
			case "invalid":
				s.d = "garbage"
			}
			if err := x.execute(t.Context(), l, func() {}); err != nil {
				t.Fatal(err)
			}
			if scenario == "ok" {
				if !s.reused || len(runner.snapshot()) != 0 {
					t.Fatal("did not reuse verified image")
				}
			} else if s.reused || len(runner.snapshot()) != 1 || base.outcome != durable.ExecutionSucceeded {
				t.Fatal("no independent fallback", s.reused, base.outcome)
			}
		})
	}
}
func TestDirectReuseIdentity(t *testing.T) {
	_, l, _, _ := directFixture(t)
	b := *l.Build
	original := directKey(&b, b.Image)
	if original == "" {
		t.Fatal("no key")
	}
	for _, change := range []func(*durable.BuildRecord){
		func(c *durable.BuildRecord) { c.SHA256 = strings.Repeat("a", 64) },
		func(c *durable.BuildRecord) { c.EntryScope = "other" },
		func(c *durable.BuildRecord) { c.ImageType = "nydus" },
		func(c *durable.BuildRecord) { c.Options = []byte(`{"target":"different"}`) },
		func(c *durable.BuildRecord) { c.RoutedTarget = "other.test/a:t" },
	} {
		c := b
		change(&c)
		if directKey(&c, c.Image) == original {
			t.Fatal("collision", c)
		}
	}
}

func TestFollowerLimit(t *testing.T) {
	for _, tc := range [][3]int{{1, 1, 1}, {2, 2, 1}, {4, 4, 1}, {8, 8, 1}, {32, 16, 2}, {24, 64, 3}} {
		if n := followerLimit(tc[0], tc[1]); n != tc[2] {
			t.Fatalf("limits %v: got %d", tc, n)
		}
	}
}
