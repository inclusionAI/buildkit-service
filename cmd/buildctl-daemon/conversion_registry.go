package main

import (
	"bytes"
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
)

func (s *buildServer) parseConversion(c echo.Context) (string, error) {
	req := c.Request()
	if mt, _, _ := mime.ParseMediaType(req.Header.Get("Content-Type")); mt != "application/json" {
		return "", &submitInputError{http.StatusUnsupportedMediaType, "expected application/json"}
	}
	controller := http.NewResponseController(c.Response().Writer)
	if controller.SetReadDeadline(time.Now().Add(10*time.Second)) == nil {
		defer controller.SetReadDeadline(time.Time{})
	}
	raw, err := io.ReadAll(http.MaxBytesReader(c.Response().Writer, req.Body, 4096))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return "", &submitInputError{http.StatusRequestEntityTooLarge, "conversion request too large"}
	case errors.Is(err, os.ErrDeadlineExceeded):
		return "", &submitInputError{http.StatusRequestTimeout, "conversion request timed out"}
	case err != nil || !json.Valid(raw):
		return "", badInput("invalid conversion request")
	}

	// A source is also the in-flight deduplication key. Do not accept aliases,
	// duplicate keys, a separate destination or additional build options.
	dec := json.NewDecoder(bytes.NewReader(raw))
	if first, _ := dec.Token(); first != json.Delim('{') {
		return "", badInput("expected a conversion object")
	}
	fields := make(map[string]string, 2)
	for dec.More() {
		key, _ := dec.Token()
		name, _ := key.(string)
		value, _ := dec.Token()
		text, ok := value.(string)
		if _, seen := fields[name]; seen || !ok || name != "image" && name != "image_type" {
			return "", badInput("expected only image and image_type")
		}
		fields[name] = text
	}
	if fields["image_type"] != imageTypeNydus {
		return "", badInput("expected image_type=nydus")
	}
	// Registry hostnames are case-insensitive, but the tag is not. Normalize
	// the host before Docker Hub alias resolution, policy checks and dedup.
	host, rest, qualified := strings.Cut(fields["image"], "/")
	if !qualified || !strings.Contains(rest, ":") || strings.IndexFunc(host, func(r rune) bool { return r > 127 }) >= 0 {
		return "", badInput("expected a fully qualified OCI image with a tag or SHA-256 digest")
	}
	image, registry, err := normalizeConversionReference(strings.ToLower(host) + "/" + rest)
	if err != nil || hasNydusV3Suffix(image) {
		return "", badInput("expected a fully qualified OCI image with a tag or SHA-256 digest")
	}
	if _, err := reference.ParseNamed(conversionTarget(image)); err != nil {
		return "", badInput("invalid Nydus destination tag")
	}
	checker, ok := s.images.(*registryImageChecker)
	if !ok || !checker.allowsConversion(registry) {
		return "", &submitInputError{http.StatusForbidden, "registry not allowed"}
	}
	return image, nil
}

func writeConversionDockerfile(dir, image, digestValue string) (string, error) {
	d, err := digest.Parse(digestValue)
	if err != nil {
		return "", fmt.Errorf("parse conversion digest: %w", err)
	}
	named, err := reference.ParseNamed(image)
	if err != nil {
		return "", fmt.Errorf("parse conversion source: %w", err)
	}
	if src, ok := named.(reference.Digested); ok && src.Digest() != d {
		return "", errors.New("conversion source does not match pinned digest")
	}
	canonical, err := reference.WithDigest(named, d)
	if err != nil {
		return "", fmt.Errorf("pin conversion source: %w", err)
	}
	// A shortened Docker Hub path can be parsed as a different registry.
	base := canonical.String()
	data := "FROM " + base + "\nLABEL io.akernel.nydus.source-digest=" + d.String() + "\n"
	if err := os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte(data), 0o644); err != nil {
		return "", fmt.Errorf("write conversion Dockerfile: %w", err)
	}
	return base, nil
}

type conversionRegistry struct {
	base, repo, identifier string
	subject                digest.Digest
	// A conversionRegistry is scoped to one operation on one source.
	source   ocispec.Descriptor
	platform ocispec.Platform
	client   *http.Client
	auth     docker.Authorizer
}

// A wildcard used for credential-free HEAD requests is insufficient for
// manifest GETs. Docker Hub's API endpoint differs from the image hostname.
func (r *registryImageChecker) allowsConversion(registry string) bool {
	if r == nil {
		return false
	}
	host, err := docker.DefaultHost(registry)
	_, exact := r.hostRules[normalizeRegistryHost(registry)][normalizeRegistryHost(host)]
	return err == nil && exact
}

// Recheck the execution role's own registry policy before accessing any
// metadata. Its credentials and permitted hosts can differ from the entry's.
func (r *registryImageChecker) conversionRegistry(image string) (*conversionRegistry, error) {
	normalized, registry, err := normalizeConversionReference(image)
	if err != nil || normalized != image {
		return nil, errors.New("invalid conversion image")
	}
	if !r.allowsConversion(registry) {
		return nil, &registryNotAllowedError{host: registry}
	}
	client, auth, err := r.registryClient(registry)
	if err != nil {
		return nil, err
	}
	host, err := docker.DefaultHost(registry)
	if err != nil {
		return nil, err
	}
	scheme := "https"
	if registryUsesPlainHTTP(registry) {
		scheme = "http"
	}
	_, rest, _ := strings.Cut(image, "/")
	repo, identifier, pinned := strings.Cut(rest, "@")
	var subject digest.Digest
	if !pinned {
		repo, identifier, _ = strings.Cut(rest, ":")
	} else {
		subject = digest.Digest(identifier)
	}
	return &conversionRegistry{base: scheme + "://" + host + "/v2/" + repo + "/", repo: repo, identifier: identifier, subject: subject, client: client, auth: auth}, nil
}

// A successful empty digest means the conversion destination already exists.
func (r *registryImageChecker) conversionSource(ctx context.Context, image string) (string, error) {
	if hasNydusV3Suffix(image) {
		return "", errors.New("expected an OCI conversion source")
	}
	reg, err := r.conversionRegistry(image)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, reg.client.Timeout)
	defer cancel()
	ctx = docker.ContextWithAppendPullRepositoryScope(ctx, reg.repo)
	if err := reg.loadSource(ctx); err != nil {
		return "", err
	}
	exists, err := reg.destinationExists(ctx)
	if err != nil || exists {
		return "", err
	}
	return reg.source.Digest.String(), nil
}

func (reg *conversionRegistry) loadSource(ctx context.Context) error {
	if reg.source.Digest != "" {
		return nil
	}
	var mt string
	body, err := reg.request(ctx, "manifests/"+reg.identifier, nil, &mt)
	if err != nil {
		return fmt.Errorf("resolve source metadata: read source manifest: %w", err)
	}
	if reg.subject != "" && digest.FromBytes(body) != reg.subject {
		return errors.New("conversion source digest mismatch")
	}
	var m ocispec.Manifest
	if json.Unmarshal(body, &m) != nil || m.SchemaVersion != 2 || (m.MediaType != "" && m.MediaType != mt) ||
		m.ArtifactType != "" || m.Subject != nil || m.Layers == nil || !images.IsConfigType(m.Config.MediaType) ||
		m.Config.Digest.Validate() != nil || m.Config.Size <= 0 || m.Config.Size > conversionMetadataLimit {
		return errors.New("conversion requires a single OCI or Docker image manifest")
	}
	for _, layer := range m.Layers {
		if _, bootstrap := layer.Annotations["containerd.io/snapshot/nydus-bootstrap"]; bootstrap || !images.IsLayerType(layer.MediaType) || layer.Digest.Validate() != nil || layer.Size < 0 {
			return errors.New("cannot convert Nydus or unsupported layers")
		}
	}
	config, err := reg.get(ctx, "blobs/"+m.Config.Digest.String())
	if err != nil {
		return fmt.Errorf("resolve source metadata: read source config: %w", err)
	}
	var cfg *dockerspec.DockerOCIImage
	if digest.FromBytes(config) != m.Config.Digest || int64(len(config)) != m.Config.Size || json.Unmarshal(config, &cfg) != nil || cfg == nil {
		return errors.New("invalid source image config")
	}
	if len(cfg.Config.OnBuild) != 0 {
		return errors.New("cannot convert images with ONBUILD instructions")
	}
	if reg.subject != "" && (cfg.OS == "" || cfg.Architecture == "") {
		return errors.New("missing conversion source platform")
	}
	reg.source = ocispec.Descriptor{MediaType: mt, Digest: digest.FromBytes(body), Size: int64(len(body))}
	reg.platform = cfg.Platform
	return nil
}

func (r *registryImageChecker) conversionDestinationExists(ctx context.Context, image string) (bool, error) {
	if !hasNydusV3Suffix(image) && !strings.Contains(image, "@") {
		return false, errors.New("expected a Nydus tag or an OCI digest")
	}
	reg, err := r.conversionRegistry(image)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, reg.client.Timeout)
	defer cancel()
	return reg.destinationExists(docker.ContextWithAppendPullRepositoryScope(ctx, reg.repo))
}

func (r *conversionRegistry) destinationExists(ctx context.Context) (bool, error) {
	if r.subject != "" {
		d, err := r.findReferrer(ctx)
		return d != "", err
	}
	body, err := r.get(ctx, "manifests/"+ensureNydusV3Suffix(r.identifier))
	if errors.Is(err, errManifestUnknown) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check Nydus destination: %w", err)
	}
	// Never report a successful skip for an ingress error page or an
	// unrelated JSON object returned with HTTP 200. Existing OCI and Docker
	// manifests or indexes need not themselves be Nydus to block publication.
	var doc struct {
		ocispec.Manifest
		Manifests []ocispec.Descriptor `json:"manifests"`
	}
	if json.Unmarshal(body, &doc) != nil || doc.SchemaVersion != 2 {
		return false, errors.New("invalid destination manifest or index")
	}
	refs := doc.Manifests
	if doc.Manifests != nil {
		if doc.Layers != nil || doc.Config.Digest != "" || (doc.MediaType != "" && !images.IsIndexType(doc.MediaType)) {
			return false, errors.New("invalid destination image index")
		}
	} else {
		if doc.Layers == nil || (doc.MediaType != "" && !images.IsManifestType(doc.MediaType)) {
			return false, errors.New("invalid destination image manifest")
		}
		refs = append(doc.Layers, doc.Config)
	}
	for _, ref := range refs {
		if ref.MediaType == "" || ref.Digest.Validate() != nil || ref.Size < 0 {
			return false, errors.New("invalid destination descriptor")
		}
	}
	return true, nil
}

const conversionMetadataLimit = 4 << 20

type referrerDenied int

func (status referrerDenied) Error() string {
	return fmt.Sprintf("failed to push Nydus manifest: registry returned HTTP %d", int(status))
}

var errManifestUnknown = errors.New("manifest unknown")

// A malformed or ambiguous 404 must not grant permission to publish. The
// standard JSON decoder otherwise merges repeated keys and accepts case aliases.
func confirmedManifestUnknown(raw []byte) bool {
	if !json.Valid(raw) {
		return false
	}
	uniqueField := func(object []byte, key string) json.RawMessage {
		d := json.NewDecoder(bytes.NewReader(object))
		if first, _ := d.Token(); first != json.Delim('{') {
			return nil
		}
		var found json.RawMessage
		for d.More() {
			token, _ := d.Token()
			name, _ := token.(string)
			var value json.RawMessage
			if d.Decode(&value) != nil {
				return nil
			}
			if strings.EqualFold(name, key) {
				if name != key || found != nil {
					return nil
				}
				found = value
			}
		}
		return found
	}
	var entries []json.RawMessage
	if json.Unmarshal(uniqueField(raw, "errors"), &entries) != nil || len(entries) == 0 {
		return false
	}
	for _, entry := range entries {
		if string(uniqueField(entry, "code")) != `"MANIFEST_UNKNOWN"` {
			return false
		}
	}
	return true
}

// Only an explicit MANIFEST_UNKNOWN on the sibling GET permits a tag PUT.
func (r *conversionRegistry) get(ctx context.Context, path string) ([]byte, error) {
	return r.request(ctx, path, nil, nil)
}

// Replay a registry challenge with a fresh body. Never follow a PUT redirect.
func (r *conversionRegistry) request(ctx context.Context, path string, manifest []byte, responseType *string) ([]byte, error) {
	method := http.MethodGet
	if manifest != nil {
		method = http.MethodPut
	}
	for attempt := 0; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, r.base+path, bytes.NewReader(manifest))
		if err != nil {
			return nil, err
		}
		if manifest != nil {
			req.Header.Set("Content-Type", ocispec.MediaTypeImageManifest)
		} else if strings.HasPrefix(path, "referrers/") {
			req.Header.Set("Accept", ocispec.MediaTypeImageIndex)
		} else if strings.HasPrefix(path, "manifests/") {
			req.Header.Set("Accept", strings.Join([]string{ocispec.MediaTypeImageManifest, images.MediaTypeDockerSchema2Manifest, ocispec.MediaTypeImageIndex, images.MediaTypeDockerSchema2ManifestList}, ", "))
		}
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
				if manifest != nil {
					return nil, referrerDenied(resp.StatusCode)
				}
				return nil, errors.New("registry authorization failed")
			}
			continue
		}
		if manifest != nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnauthorized {
				return nil, referrerDenied(resp.StatusCode)
			}
			if resp.StatusCode != http.StatusCreated || resp.Header.Get("Docker-Content-Digest") != digest.FromBytes(manifest).String() {
				return nil, fmt.Errorf("unconfirmed Nydus manifest PUT (HTTP %d)", resp.StatusCode)
			}
			return nil, nil
		}
		if strings.HasPrefix(path, "referrers/") {
			mt, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
			if resp.StatusCode != http.StatusOK || mt != ocispec.MediaTypeImageIndex || len(resp.Header.Values("Link")) != 0 || strings.TrimSpace(strings.Join(resp.Header.Values("OCI-Filters-Applied"), "")) != "" {
				resp.Body.Close()
				return nil, fmt.Errorf("failed to fetch registry referrers index (HTTP %d)", resp.StatusCode)
			}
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
		limit := int64(conversionMetadataLimit)
		if resp.StatusCode != http.StatusOK {
			limit = 64 << 10
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		if err != nil || int64(len(body)) > limit {
			return nil, errors.New("unreadable or oversized registry metadata")
		}
		switch resp.StatusCode {
		case http.StatusOK:
			if strings.HasPrefix(path, "manifests/") && !hasNydusV3Suffix(path) {
				mt, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
				if responseType != nil {
					*responseType = mt
				}
				if !images.IsManifestType(mt) {
					return nil, errors.New("expected a single image manifest")
				}
			}
			if d := resp.Header.Get("Docker-Content-Digest"); d != "" && d != digest.FromBytes(body).String() {
				return nil, errors.New("registry digest mismatch")
			}
			return body, nil
		case http.StatusNotFound:
			if confirmedManifestUnknown(body) {
				return nil, errManifestUnknown
			}
		}
		return nil, fmt.Errorf("registry returned HTTP %d", resp.StatusCode)
	}
}
