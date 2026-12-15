package builddaemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	"github.com/distribution/reference"
	"github.com/labstack/echo/v4"
	dockerspec "github.com/moby/docker-image-spec/specs-go/v1"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"go.opentelemetry.io/otel/trace"
)

func (s *buildServer) handleCreateConversion(c echo.Context) error {
	req := c.Request()
	if mt, _, _ := mime.ParseMediaType(req.Header.Get("Content-Type")); mt != "application/json" {
		return c.JSON(http.StatusUnsupportedMediaType, map[string]string{"error": "expected application/json"})
	}
	var input struct {
		Image     string `json:"image"`
		ImageType string `json:"image_type"`
	}
	limit := int64(4096)
	if s.cfg.MaxRequestBytes > 0 {
		limit = min(limit, s.cfg.MaxRequestBytes)
	}
	controller := http.NewResponseController(c.Response().Writer)
	if controller.SetReadDeadline(time.Now().Add(10*time.Second)) == nil {
		defer controller.SetReadDeadline(time.Time{})
	}
	dec := json.NewDecoder(http.MaxBytesReader(c.Response().Writer, req.Body, limit))
	dec.DisallowUnknownFields()
	err := dec.Decode(&input)
	if err == nil {
		err = dec.Decode(&struct{}{})
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return c.JSON(http.StatusRequestEntityTooLarge, map[string]string{"error": "conversion request too large"})
	}
	if err != io.EOF || input.ImageType != imageTypeNydus {
		return c.JSON(http.StatusBadRequest, map[string]string{"error": "expected image and image_type=nydus"})
	}
	image, registry, err := normalizeRegistryImageReference(input.Image)
	if err != nil || strings.LastIndex(input.Image, ":") <= strings.LastIndex(input.Image, "/") || hasNydusV3Suffix(image) {
		return c.JSON(http.StatusBadRequest, map[string]string{"error": "expected a fully qualified OCI image with an explicit tag"})
	}
	if _, err := reference.ParseNamed(ensureNydusV3Suffix(image)); err != nil {
		return c.JSON(http.StatusBadRequest, map[string]string{"error": "invalid Nydus destination tag"})
	}
	if s.images == nil || !s.images.allowed(registry) {
		return c.JSON(http.StatusForbidden, map[string]string{"error": "registry not allowed"})
	}
	return s.admitBuild(c, image)
}

// Use the configured default queue, but never route conversions to another registry.
func (s *buildServer) submitConversion(c echo.Context, image string) error {
	mode, cfg, err := s.modes.resolve("")
	if err != nil || cfg.RoutingEnabled {
		return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": "conversions require an unrouted default mode"})
	}
	id, err := newTaskID()
	if err != nil {
		return err
	}
	dir := filepath.Join(s.cfg.WorkDir, id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	parent := trace.ContextWithSpan(context.Background(), trace.SpanFromContext(c.Request().Context()))
	ctx, cancel := context.WithTimeout(parent, 30*time.Minute)
	task := &buildTask{
		ID: id, Image: image, ImageType: imageTypeNydus, Mode: mode,
		RoutedTarget: image, WorkDir: dir, scheduleKey: "conversion:" + image,
		conversion: true, ctx: ctx, cancel: cancel, done: make(chan struct{}),
	}
	if err := s.enqueueBuild(task); err != nil {
		return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	}
	snapshot, _ := s.store.get(id)
	return c.JSON(http.StatusAccepted, viewTask(snapshot))
}

func (s *buildServer) prepareConversion(task *buildTask) (string, error) {
	source, err := s.images.conversionSource(task.ctx, task.Image)
	if err != nil || source == "" {
		return "", err
	}
	dir, _, err := writeNydusContext(task.WorkDir, task.Image, source, true)
	return dir, err
}

// An empty digest means the sibling already exists at the time of the check.
func (r *registryImageChecker) conversionSource(ctx context.Context, image string) (string, error) {
	if r.slots != nil {
		select {
		case r.slots <- struct{}{}:
			defer func() { <-r.slots }()
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	registry, rest, _ := strings.Cut(image, "/")
	repo, tag, _ := strings.Cut(rest, ":")
	opts, err := r.resolverOptions(registry)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, opts.Client.Timeout)
	defer cancel()
	host, err := docker.DefaultHost(registry)
	if err != nil {
		return "", err
	}
	scheme := "https"
	if opts.PlainHTTP {
		scheme = "http"
	}
	client := conversionRegistry{
		base: scheme + "://" + host + "/v2/" + repo + "/", client: opts.Client,
		auth: docker.NewDockerAuthorizer(docker.WithAuthClient(opts.Client), docker.WithAuthCreds(opts.Credentials)),
	}
	ctx = docker.ContextWithAppendPullRepositoryScope(ctx, repo)
	body, err := client.get(ctx, "manifests/"+tag)
	if err != nil {
		return "", fmt.Errorf("read source manifest: %w", err)
	}
	var m ocispec.Manifest
	if json.Unmarshal(body, &m) != nil || m.SchemaVersion != 2 || (m.MediaType != "" && !images.IsManifestType(m.MediaType)) ||
		m.ArtifactType != "" || m.Subject != nil || !images.IsConfigType(m.Config.MediaType) || m.Config.Digest.Validate() != nil {
		return "", errors.New("conversion requires a single OCI or Docker image manifest")
	}
	for _, layer := range m.Layers {
		if _, bootstrap := layer.Annotations["containerd.io/snapshot/nydus-bootstrap"]; bootstrap || !images.IsLayerType(layer.MediaType) {
			return "", errors.New("cannot convert Nydus or unsupported layers")
		}
	}
	config, err := client.get(ctx, "blobs/"+m.Config.Digest.String())
	if err != nil {
		return "", fmt.Errorf("read source config: %w", err)
	}
	var cfg dockerspec.DockerOCIImage
	if digest.FromBytes(config) != m.Config.Digest || int64(len(config)) != m.Config.Size || json.Unmarshal(config, &cfg) != nil {
		return "", errors.New("invalid source image config")
	}
	if len(cfg.Config.OnBuild) != 0 {
		return "", errors.New("cannot convert images with ONBUILD instructions")
	}
	_, err = client.get(ctx, "manifests/"+ensureNydusV3Suffix(tag))
	if errors.Is(err, errManifestUnknown) {
		return digest.FromBytes(body).String(), nil
	}
	if err != nil {
		return "", fmt.Errorf("check Nydus destination: %w", err)
	}
	return "", nil
}

type conversionRegistry struct {
	base   string
	client *http.Client
	auth   docker.Authorizer
}

var errManifestUnknown = errors.New("manifest unknown")

// Resolve uses HEAD and loses the registry error code. Only a confirmed
// MANIFEST_UNKNOWN on the exact sibling GET permits a new publication.
func (r conversionRegistry) get(ctx context.Context, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.base+path, nil)
	if err != nil {
		return nil, err
	}
	if strings.HasPrefix(path, "manifests/") {
		req.Header.Set("Accept", strings.Join([]string{ocispec.MediaTypeImageManifest, images.MediaTypeDockerSchema2Manifest, ocispec.MediaTypeImageIndex, images.MediaTypeDockerSchema2ManifestList}, ", "))
	}
	for attempt := 0; ; attempt++ {
		if err := r.auth.Authorize(ctx, req); err != nil {
			return nil, errors.New("registry authorization failed")
		}
		resp, err := r.client.Do(req)
		if err != nil {
			return nil, errors.New("registry metadata request failed")
		}
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			resp.Body.Close()
			if r.auth.AddResponses(ctx, []*http.Response{resp}) != nil {
				return nil, errors.New("registry authorization failed")
			}
			continue
		}
		// ACR serves configs via signed OSS URLs. Follow only one blob redirect
		// through the same host filter, without registry credentials or Referer.
		if resp.StatusCode == http.StatusTemporaryRedirect && strings.HasPrefix(path, "blobs/") {
			resp.Body.Close()
			location, err := resp.Location()
			if err != nil || location.Scheme != "https" || location.User != nil {
				return nil, errors.New("invalid registry blob redirect")
			}
			next, err := http.NewRequestWithContext(ctx, http.MethodGet, location.String(), nil)
			if err != nil {
				return nil, errors.New("invalid registry blob URL")
			}
			resp, err = r.client.Do(next)
			if err != nil {
				// Transport errors may contain the signed query string.
				return nil, errors.New("registry blob redirect failed, check registry host rules and connectivity")
			}
		}
		defer resp.Body.Close()
		const limit = 4 << 20
		body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		if err != nil || len(body) > limit {
			return nil, errors.New("unreadable or oversized registry metadata")
		}
		switch resp.StatusCode {
		case http.StatusOK:
			if strings.HasPrefix(path, "manifests/") && !hasNydusV3Suffix(path) {
				if mt, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type")); !images.IsManifestType(mt) {
					return nil, errors.New("expected a single image manifest")
				}
			}
			if d := resp.Header.Get("Docker-Content-Digest"); d != "" && d != digest.FromBytes(body).String() {
				return nil, errors.New("registry digest mismatch")
			}
			return body, nil
		case http.StatusNotFound:
			var result struct{ Errors []struct{ Code string } }
			if json.Unmarshal(body, &result) == nil && len(result.Errors) > 0 {
				for _, e := range result.Errors {
					if e.Code != "MANIFEST_UNKNOWN" {
						return nil, fmt.Errorf("unexpected registry error (HTTP 404)")
					}
				}
				return nil, errManifestUnknown
			}
		}
		return nil, fmt.Errorf("registry returned HTTP %d", resp.StatusCode)
	}
}
