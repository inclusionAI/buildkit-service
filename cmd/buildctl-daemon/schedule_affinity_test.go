package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAutomaticScheduleKeyUsesFROMForProduction(t *testing.T) {
	dockerfile := writeAffinityDockerfile(t, `
FROM large.example.com/team/base:stable
RUN echo hello
`)

	first, firstPolicy := automaticScheduleKey(scheduleByBaseImage, "source:first", dockerfile, nil)
	second, secondPolicy := automaticScheduleKey(scheduleByBaseImage, "source:second", dockerfile, nil)
	if firstPolicy != "from_affinity" || secondPolicy != "from_affinity" {
		t.Fatalf("expected FROM affinity, got %q and %q", firstPolicy, secondPolicy)
	}
	if first != second || !strings.HasPrefix(first, "from:") {
		t.Fatalf("same FROM did not produce one affinity key: %q vs %q", first, second)
	}
}

func TestAutomaticScheduleKeyNormalizesEquivalentFROMReferences(t *testing.T) {
	firstDockerfile := writeAffinityDockerfile(t, "FROM alpine\n")
	secondDockerfile := writeAffinityDockerfile(t, "FROM docker.io/library/alpine:latest\n")

	first, firstPolicy := automaticScheduleKey(scheduleByBaseImage, "source:first", firstDockerfile, nil)
	second, secondPolicy := automaticScheduleKey(scheduleByBaseImage, "source:second", secondDockerfile, nil)
	if firstPolicy != "from_affinity" || secondPolicy != "from_affinity" {
		t.Fatalf("expected FROM affinity, got %q and %q", firstPolicy, secondPolicy)
	}
	if first != second {
		t.Fatalf("equivalent FROM references produced different keys: %q vs %q", first, second)
	}
}

func TestAutomaticScheduleKeyChangesWhenFROMBuildArgChanges(t *testing.T) {
	dockerfile := writeAffinityDockerfile(t, `
ARG TAG=stable
FROM large.example.com/team/base:${TAG}
`)

	first, firstPolicy := automaticScheduleKey(scheduleByBaseImage, "source:first", dockerfile, map[string]string{"TAG": "one"})
	second, secondPolicy := automaticScheduleKey(scheduleByBaseImage, "source:second", dockerfile, map[string]string{"TAG": "two"})
	if firstPolicy != "from_affinity" || secondPolicy != "from_affinity" {
		t.Fatalf("expected FROM affinity, got %q and %q", firstPolicy, secondPolicy)
	}
	if first == second {
		t.Fatalf("different resolved FROM references produced the same key %q", first)
	}
}

func TestAutomaticScheduleKeyKeepsNormalBucketingForSharedBase(t *testing.T) {
	const sharedProductionBaseImage = "registry.example.com/team/base:stable"
	t.Setenv("BUILDCTL_DAEMON_SHARED_BASE_IMAGE", sharedProductionBaseImage)
	for _, base := range []string{
		sharedProductionBaseImage,
		sharedProductionBaseImage + "@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	} {
		dockerfile := writeAffinityDockerfile(t, "FROM "+base+"\n")
		contextKey := "source:context"

		key, policy := automaticScheduleKey(scheduleByBaseImage, contextKey, dockerfile, nil)
		if key != contextKey || policy != "context_shared_base" {
			t.Fatalf("shared base %q did not keep context scheduling: key=%q policy=%q", base, key, policy)
		}
	}
}

func TestAutomaticScheduleKeyDoesNotMatchDifferentSharedBaseTag(t *testing.T) {
	t.Setenv("BUILDCTL_DAEMON_SHARED_BASE_IMAGE", "registry.example.com/team/base:stable")
	dockerfile := writeAffinityDockerfile(t, "FROM registry.example.com/team/base:different\n")

	key, policy := automaticScheduleKey(scheduleByBaseImage, "source:context", dockerfile, nil)
	if policy != "from_affinity" || !strings.HasPrefix(key, "from:") {
		t.Fatalf("different shared base tag should use FROM affinity: key=%q policy=%q", key, policy)
	}
}

func TestAutomaticScheduleKeyLeavesOtherModesUnchanged(t *testing.T) {
	dockerfile := writeAffinityDockerfile(t, "FROM large.example.com/team/base:stable\n")
	contextKey := "source:context"

	key, policy := automaticScheduleKey("context", contextKey, dockerfile, nil)
	if key != contextKey || policy != "context" {
		t.Fatalf("non-production mode changed scheduling: key=%q policy=%q", key, policy)
	}
}

func TestExternalDockerfileBaseImagesResolvesArgsAndStages(t *testing.T) {
	dockerfile := writeAffinityDockerfile(t, `
ARG BASE=large.example.com/team/base
ARG TAG=default
FROM ${BASE}:${TAG} AS builder
RUN echo build
FROM builder AS packaged
FROM alpine:3.20
`)

	bases, err := externalDockerfileBaseImages(dockerfile, map[string]string{"TAG": "override"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"docker.io/library/alpine:3.20",
		"large.example.com/team/base:override",
	}
	if strings.Join(bases, "\n") != strings.Join(want, "\n") {
		t.Fatalf("unexpected external bases: got %#v, want %#v", bases, want)
	}
}

func TestAutomaticScheduleKeyFallsBackWhenFROMIsUnresolved(t *testing.T) {
	dockerfile := writeAffinityDockerfile(t, "ARG BASE\nFROM ${BASE}\n")
	contextKey := "source:context"

	key, policy := automaticScheduleKey(scheduleByBaseImage, contextKey, dockerfile, nil)
	if key != contextKey || policy != "context_fallback" {
		t.Fatalf("unresolved FROM did not fall back: key=%q policy=%q", key, policy)
	}
}

func TestProductionFROMAffinityDoesNotChangeACRRoutingDigest(t *testing.T) {
	gate := make(chan struct{})
	server := newTestServer(t, "", &fakeRunner{block: gate})
	modes, err := parseBuildModes(`{
		"default_mode":{"concurrency":1,"routingEnabled":false},
		"custom":{"schedulingPolicy":"base_image","concurrency":1,"routingEnabled":true}
	}`, defaultBuildMode, 0)
	if err != nil {
		t.Fatal(err)
	}
	router, err := parseACRRoutingTargets(`["acr-a.example.com","acr-b.example.com"]`)
	if err != nil {
		t.Fatal(err)
	}
	server.modes = modes
	server.router = router

	body, contentType := multipartZipRequest(t, map[string]string{
		"image":      "logical.example.com/team/image:tag",
		"image_type": "oci",
		"mode":       "custom",
	}, map[string]string{
		"Dockerfile": "FROM large.example.com/team/base:stable\n",
		"app.txt":    "iteration one\n",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/builds", body)
	req.Header.Set("Content-Type", contentType)
	rec := httptest.NewRecorder()
	server.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}

	var created buildTaskView
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	task, ok := server.store.get(created.ID)
	if !ok {
		t.Fatalf("created task %s is missing", created.ID)
	}
	contextKey, err := sourceContextContentHash(task.contextDir)
	if err != nil {
		t.Fatal(err)
	}
	contextDigest := strings.TrimPrefix(contextKey, "source:")
	if task.schedulePolicy != "from_affinity" || task.scheduleKey == contextKey {
		t.Fatalf("production task did not use FROM affinity: policy=%q key=%q", task.schedulePolicy, task.scheduleKey)
	}
	if task.routingDigest != contextDigest {
		t.Fatalf("ACR routing digest changed with worker affinity: got %q, want %q", task.routingDigest, contextDigest)
	}
	wantTarget, err := router.Route(task.Image, contextDigest)
	if err != nil {
		t.Fatal(err)
	}
	if task.RoutedTarget != wantTarget {
		t.Fatalf("unexpected routed target: got %q, want %q", task.RoutedTarget, wantTarget)
	}
	close(gate)
	waitForTaskStatus(t, server, created.ID, buildStatusSucceeded)
}

func writeAffinityDockerfile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "Dockerfile")
	if err := os.WriteFile(path, []byte(strings.TrimSpace(content)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestShortScheduleKeyTruncatesFROMAffinityHash(t *testing.T) {
	key := "from:0123456789abcdef"
	if got, want := shortScheduleKey(key), "from:0123456789ab"; got != want {
		t.Fatalf("shortScheduleKey(%q) = %q, want %q", key, got, want)
	}
}
