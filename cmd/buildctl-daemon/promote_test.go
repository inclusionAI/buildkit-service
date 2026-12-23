package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestPromotionRequiresOptInAndMatchingDigest(t *testing.T) {
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Errorf("digest conflict must finish before %s", r.Method)
		}
		w.Header().Set("Docker-Content-Digest", "sha256:"+strings.Repeat("a", 64))
		w.Header().Set("Content-Length", "16")
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
	}))
	defer registry.Close()
	host := strings.TrimPrefix(registry.URL, "http://")
	api := newTestServer(t, "fixture", &fakeRunner{})
	api.images = newTestRegistryImageChecker(host, time.Second, t.TempDir())
	route := "/v1/images/promote?" + url.Values{"target": {host + "/test/demo:result"}, "attempt": {"bkpair-" + strings.Repeat("1", 32) + "-0"}, "digest": {"sha256:" + strings.Repeat("b", 64)}}.Encode()
	for _, tc := range []struct {
		enabled, auth bool
		status        int
	}{{false, true, 404}, {true, false, 401}, {true, true, 409}} {
		api.cfg.EnablePromotion = tc.enabled
		req := httptest.NewRequest(http.MethodPost, route, nil)
		if tc.auth {
			req.Header.Set("Authorization", "Bearer fixture")
		}
		rec := httptest.NewRecorder()
		api.routes().ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Fatalf("enabled=%v authenticated=%v status=%d expected=%d", tc.enabled, tc.auth, rec.Code, tc.status)
		}
	}
}
