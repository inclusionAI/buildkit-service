package builddaemon

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/remotes"
	errdefs "github.com/containerd/errdefs"
	"github.com/distribution/reference"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

var errPublicationConflict = errors.New("manifest digest differs")

func (r *registryImageChecker) promoteManifest(ctx context.Context, src, dst reference.Named, expected digest.Digest, authorize func() (bool, error)) error {
	_, err := r.resolveImage(ctx, src.String(), func(ctx context.Context, resolver remotes.Resolver, desc ocispec.Descriptor) error {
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
		if authorize != nil {
			granted, err := authorize()
			if err != nil || !granted {
				return err
			}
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
