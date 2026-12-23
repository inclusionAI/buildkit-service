package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"io"
	"net/http"
	"regexp"
	"sync"
	"sync/atomic"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/remotes"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	errdefs "github.com/containerd/errdefs"
	"github.com/distribution/reference"
	"github.com/labstack/echo/v4"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

var attemptTag = regexp.MustCompile(`^bkpair-[0-9a-f]{32}-[01](_nydus_v3)?$`)
var errPublicationConflict = errors.New("manifest digest differs")

// Both references are constructed in the same repository. The caller cannot
// redirect a fetch to a different registry or supply arbitrary manifest bytes.
func (s *buildServer) handlePromoteImage(c echo.Context) error {
	target := c.QueryParam("target")
	normalized, _, err := normalizeRegistryImageReference(target)
	if err != nil {
		return c.NoContent(http.StatusBadRequest)
	}
	dst, err := reference.ParseNormalizedNamed(normalized)
	srcTag := c.QueryParam("attempt")
	if err != nil || !attemptTag.MatchString(srcTag) {
		return c.NoContent(http.StatusBadRequest)
	}
	tag, ok := dst.(reference.Tagged)
	if !ok || tag.Tag() == srcTag {
		return c.NoContent(http.StatusBadRequest)
	}
	src, err := reference.WithTag(reference.TrimNamed(dst), srcTag)
	expected, parseErr := digest.Parse(c.QueryParam("digest"))
	if err != nil || parseErr != nil || expected.Algorithm() != digest.SHA256 {
		return c.NoContent(http.StatusBadRequest)
	}
	r, ok := s.images.(*registryImageChecker)
	if !ok {
		return c.NoContent(http.StatusServiceUnavailable)
	}
	err = r.promoteManifest(c.Request().Context(), src, dst, expected, nil, nil)
	var denied *registryNotAllowedError
	switch {
	case errors.Is(err, errPublicationConflict):
		return c.NoContent(http.StatusConflict)
	case errors.As(err, &denied):
		return c.NoContent(http.StatusForbidden)
	case errors.Is(err, errRegistryCheckBusy):
		return c.NoContent(http.StatusTooManyRequests)
	case errors.Is(err, errdefs.ErrNotFound):
		return c.NoContent(http.StatusNotFound)
	case err != nil:
		return c.NoContent(http.StatusBadGateway)
	}
	c.Response().Header().Set("Docker-Content-Digest", expected.String())
	return c.NoContent(http.StatusNoContent)
}

type publicationTransport func(*http.Request) (*http.Response, error)

func (send publicationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return send(req)
}

var errPublicationNotOwned = errors.New("publication lease not granted")

// A conversion may only create its destination. A digest source also
// needs a final manifest carrying the original OCI subject.
type conversionPromotion struct {
	image    string
	referrer []byte
}

func (r *registryImageChecker) promoteManifest(ctx context.Context, src, dst reference.Named, expected digest.Digest, conversion *conversionPromotion, authorize func(context.Context) (bool, error)) error {
	createOnly := conversion != nil
	checker := *r
	if createOnly && authorize == nil {
		return errPublicationNotOwned
	}
	if authorize != nil {
		base := checker.transport
		if base == nil {
			base = http.DefaultTransport
		}
		host, err := docker.DefaultHost(reference.Domain(dst))
		if err != nil {
			return err
		}
		tag, ok := dst.(reference.Tagged)
		if !ok {
			return errors.New("publication requires a target tag")
		}
		path := "/v2/" + reference.Path(dst) + "/manifests/" + tag.Tag()
		var once sync.Once
		var targetMissing atomic.Bool
		var armErr error
		arm := func(ctx context.Context) error {
			// The containerd pusher permits overwriting a different digest.
			// For conversions require its own HEAD to have seen a missing tag,
			// then confirm MANIFEST_UNKNOWN before arming or retrying a PUT.
			if createOnly {
				if !targetMissing.Load() {
					return errPublicationConflict
				}
				exists, err := r.conversionDestinationExists(ctx, conversion.image)
				if err != nil {
					return err
				}
				if exists {
					return errPublicationConflict
				}
			}
			once.Do(func() {
				granted, err := authorize(ctx)
				if err == nil && !granted {
					err = errPublicationNotOwned
				}
				armErr = err
			})
			return armErr
		}
		checker.transport = publicationTransport(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodPut {
				if req.URL.Host != host || req.URL.Path != path {
					if req.Body != nil {
						_ = req.Body.Close()
					}
					return nil, errors.New("unexpected manifest PUT destination")
				}
				if err := arm(req.Context()); err != nil {
					if req.Body != nil {
						_ = req.Body.Close()
					}
					return nil, err
				}
				if createOnly {
					// Also request atomic creation where the registry supports it.
					req = req.Clone(req.Context())
					req.Header.Set("If-None-Match", "*")
				}
			}
			resp, err := base.RoundTrip(req)
			if createOnly && req.Method == http.MethodHead && req.URL.Host == host && req.URL.Path == path {
				targetMissing.Store(err == nil && resp.StatusCode == http.StatusNotFound)
			}
			if err == nil && req.Method == http.MethodPut && (resp.StatusCode == 307 || resp.StatusCode == 308) {
				resp.Body.Close()
				return nil, fmt.Errorf("registry redirected manifest PUT: %s", resp.Status)
			}
			return resp, err
		})
	}
	_, err := checker.resolveImage(ctx, src.String(), func(ctx context.Context, resolver remotes.Resolver, desc ocispec.Descriptor) error {
		const maxManifest = 4 << 20
		if desc.Digest != expected || desc.Size <= 0 || desc.Size > maxManifest || !(images.IsManifestType(desc.MediaType) || images.IsIndexType(desc.MediaType)) {
			return errPublicationConflict
		}
		fetcher, err := resolver.Fetcher(ctx, src.String())
		if err != nil {
			return err
		}
		body, err := fetcher.Fetch(ctx, desc)
		if err != nil {
			return err
		}
		defer body.Close()
		raw, err := io.ReadAll(io.LimitReader(body, desc.Size+1))
		if err != nil {
			return err
		}
		if int64(len(raw)) != desc.Size || digest.FromBytes(raw) != expected {
			return errPublicationConflict
		}
		if conversion != nil && conversion.referrer != nil {
			raw = conversion.referrer
			expected = digest.FromBytes(raw)
			desc = ocispec.Descriptor{MediaType: ocispec.MediaTypeImageManifest, Digest: expected, Size: int64(len(raw))}
		}
		pusher, err := resolver.Pusher(ctx, dst.String())
		if err != nil {
			return err
		}
		writer, err := pusher.Push(ctx, desc)
		if err == nil {
			defer writer.Close()
			err = content.Copy(ctx, writer, bytes.NewReader(raw), desc.Size, expected)
		}
		if err != nil && !errors.Is(err, errdefs.ErrAlreadyExists) {
			return err
		}
		_, current, err := resolver.Resolve(ctx, dst.String())
		if err != nil {
			return err
		}
		if current.Digest != expected {
			return errPublicationConflict
		}
		return nil
	})
	return err
}
