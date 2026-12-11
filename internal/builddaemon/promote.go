package builddaemon

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/remotes"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	errdefs "github.com/containerd/errdefs"
	"github.com/distribution/reference"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

var errPublicationConflict = errors.New("manifest digest differs")

type publicationTransport func(*http.Request) (*http.Response, error)

func (send publicationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return send(req)
}

var errPublicationNotOwned = errors.New("publication lease not granted")

func (r *registryImageChecker) promoteManifest(ctx context.Context, src, dst reference.Named, expected digest.Digest, authorize func() (bool, error)) error {
	checker := *r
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
		arm := sync.OnceValue(func() error {
			granted, err := authorize()
			if err == nil && !granted {
				return errPublicationNotOwned
			}
			return err
		})
		checker.transport = publicationTransport(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodPut {
				if req.URL.Host != host || req.URL.Path != path {
					if req.Body != nil {
						_ = req.Body.Close()
					}
					return nil, errors.New("unexpected manifest PUT destination")
				}
				if err := arm(); err != nil {
					if req.Body != nil {
						_ = req.Body.Close()
					}
					return nil, err
				}
			}
			return base.RoundTrip(req)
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
