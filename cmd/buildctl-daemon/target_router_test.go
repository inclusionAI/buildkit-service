package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

var rfcRegistryPool = []string{
	"registry-1.example.com/mirror",
	"registry-2.example.com/mirror",
	"registry-3.example.com/mirror",
	"registry-4.example.com/mirror",
	"registry-5.example.com/mirror",
}

func TestACRTargetRouterMatchesRFCVector(t *testing.T) {
	router := mustRouter(t, rfcRegistryPool)
	digest := strings.Repeat("0123456789abcdef", 4)
	got, err := router.Route("legacy.example.com/mirror/demo:example_0123456789ab", digest)
	if err != nil {
		t.Fatal(err)
	}
	want := rfcRegistryPool[0] + "/demo:example_0123456789ab"
	if got != want {
		t.Fatalf("RFC route mismatch: got %q, want %q", got, want)
	}
}

func TestACRTargetRouterIsOrderIndependent(t *testing.T) {
	reversed := append([]string(nil), rfcRegistryPool...)
	for left, right := 0, len(reversed)-1; left < right; left, right = left+1, right-1 {
		reversed[left], reversed[right] = reversed[right], reversed[left]
	}
	first := mustRoute(t, mustRouter(t, rfcRegistryPool), strings.Repeat("a", 64))
	second := mustRoute(t, mustRouter(t, reversed), strings.Repeat("a", 64))
	if first != second {
		t.Fatalf("registry order changed route: %q != %q", first, second)
	}
}

func TestACRTargetRouterDistribution(t *testing.T) {
	router := mustRouter(t, rfcRegistryPool)
	counts := make(map[string]int)
	const samples = 5000
	for i := 0; i < samples; i++ {
		routed := mustRoute(t, router, fmt.Sprintf("%064x", i))
		for _, registry := range rfcRegistryPool {
			if strings.HasPrefix(routed, registry+"/") {
				counts[registry]++
				break
			}
		}
	}
	want := samples / len(rfcRegistryPool)
	for _, registry := range rfcRegistryPool {
		if count := counts[registry]; count < want*85/100 || count > want*115/100 {
			t.Fatalf("unexpected HRW distribution for %s: got %d, want near %d", registry, count, want)
		}
	}
}

func TestACRTargetRouterAddingRegistryMovesOnlyToNewTarget(t *testing.T) {
	oldRouter := mustRouter(t, rfcRegistryPool[:4])
	newRouter := mustRouter(t, rfcRegistryPool)
	const samples = 5000
	moved := 0
	for i := 0; i < samples; i++ {
		digest := fmt.Sprintf("%064x", i)
		oldRoute := mustRoute(t, oldRouter, digest)
		newRoute := mustRoute(t, newRouter, digest)
		if oldRoute == newRoute {
			continue
		}
		moved++
		if !strings.HasPrefix(newRoute, rfcRegistryPool[4]+"/") {
			t.Fatalf("context %s moved between existing registries: %q -> %q", digest, oldRoute, newRoute)
		}
	}
	if fraction := float64(moved) / samples; fraction >= 0.25 {
		t.Fatalf("adding one registry moved %.2f%% of contexts, want <25%%", fraction*100)
	}
}

func TestACRTargetRouterNormalizesPrefixAndPreservesRepository(t *testing.T) {
	router := mustRouter(t, []string{" acr-a.example.com/mirror/ ", "acr-b.example.com/mirror"})
	routed := mustRouteImage(t, router, "source.example.com/team/image:v1", strings.Repeat("b", 64))
	if !strings.Contains(routed, "/mirror/team/image:v1") {
		t.Fatalf("routed target did not apply prefix and preserve repository/tag: %q", routed)
	}
	alreadyPrefixed := mustRouteImage(t, router, "source.example.com/mirror/demo:v1", strings.Repeat("b", 64))
	if strings.Contains(alreadyPrefixed, "/mirror/mirror/") {
		t.Fatalf("routed target duplicated prefix: %q", alreadyPrefixed)
	}
}

func TestParseACRRoutingTargetsValidatesPool(t *testing.T) {
	cases := []string{
		`[]`,
		`["acr-a.example.com/mirror"]`,
		`["acr-a.example.com/mirror","acr-a.example.com/mirror/"]`,
		`["acr-a.example.com/mirror",""]`,
		`["https://acr-a.example.com/mirror","acr-b.example.com/mirror"]`,
		`["not-a-registry/mirror","acr-b.example.com/mirror"]`,
	}
	for _, raw := range cases {
		if _, err := parseACRRoutingTargets(raw); err == nil {
			t.Fatalf("expected invalid target list %s to fail", raw)
		}
	}

	tooMany := make([]string, maxACRRoutingTargets+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("acr-%d.example.com/mirror", i)
	}
	raw, err := json.Marshal(tooMany)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parseACRRoutingTargets(string(raw)); err == nil {
		t.Fatal("expected a pool larger than 32 to fail")
	}
}

func TestACRTargetRouterRejectsInvalidContextDigest(t *testing.T) {
	router := mustRouter(t, rfcRegistryPool)
	for _, digest := range []string{"short", strings.Repeat("z", 64)} {
		if _, err := router.Route("source.example.com/mirror/demo:v1", digest); err == nil {
			t.Fatalf("expected digest %q to fail", digest)
		}
	}
}

func mustRouter(t *testing.T, prefixes []string) *acrTargetRouter {
	t.Helper()
	raw, err := json.Marshal(prefixes)
	if err != nil {
		t.Fatal(err)
	}
	router, err := parseACRRoutingTargets(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	return router
}

func mustRoute(t *testing.T, router *acrTargetRouter, digest string) string {
	t.Helper()
	return mustRouteImage(t, router, "source.example.com/mirror/demo:test", digest)
}

func mustRouteImage(t *testing.T, router *acrTargetRouter, image, digest string) string {
	t.Helper()
	routed, err := router.Route(image, digest)
	if err != nil {
		t.Fatal(err)
	}
	return routed
}
