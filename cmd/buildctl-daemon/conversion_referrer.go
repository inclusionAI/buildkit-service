package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const nydusReferrerType = "application/vnd.akernel.nydus.v1"

// Only the conversion endpoint may accept an immutable input. Keep the
// generic registry checks and all publication destinations tag-only.
func normalizeConversionReference(image string) (string, string, error) {
	named, err := parseQualifiedRegistryImage(image)
	if err != nil {
		return "", "", err
	}
	d, pinned := named.(reference.Digested)
	_, tagged := named.(reference.Tagged)
	if tagged == pinned || (pinned && d.Digest().Algorithm() != digest.SHA256) {
		return "", "", errors.New("expected exactly one tag or SHA-256 digest")
	}
	return named.String(), reference.Domain(named), nil
}

// Admission validates the reference first. The output tag is deterministic
// across retries and must pass the ordinary repository and tag-prefix policy.
func conversionTarget(image string) string {
	if repo, raw, pinned := strings.Cut(image, "@"); pinned {
		return repo + ":" + conversionTag(raw)
	}
	return image
}

func conversionTag(identifier string) string {
	// An explicit tag cannot contain a colon.
	return strings.Replace(identifier, ":", "-", 1)
}

// Reconstruct the same referrer after takeover from two immutable manifests.
// Neither the private attempt nor the source tag is ever rewritten.
func (r *registryImageChecker) referrerManifest(ctx context.Context, image string, attempt digest.Digest) ([]byte, error) {
	reg, err := r.conversionRegistry(image)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, reg.client.Timeout)
	defer cancel()
	ctx = docker.ContextWithAppendPullRepositoryScope(ctx, reg.repo)
	source, err := reg.get(ctx, "manifests/"+reg.identifier)
	if err != nil {
		return nil, err
	}
	if digest.FromBytes(source).String() != reg.identifier {
		return nil, errors.New("conversion subject digest mismatch")
	}
	output, err := reg.get(ctx, "manifests/"+attempt.String())
	if err != nil {
		return nil, err
	}
	if digest.FromBytes(output) != attempt {
		return nil, errPublicationConflict
	}
	return attachConversionSubject(source, output)
}

func attachConversionSubject(source, output []byte) ([]byte, error) {
	var original, m ocispec.Manifest
	if json.Unmarshal(source, &original) != nil || original.SchemaVersion != 2 || !images.IsManifestType(original.MediaType) {
		return nil, errors.New("invalid conversion subject")
	}
	if json.Unmarshal(output, &m) != nil || m.Subject != nil || m.ArtifactType != "" || !isNydusV5(m) {
		return nil, errors.New("expected a RAFS v5 attempt manifest")
	}
	m.Subject = &ocispec.Descriptor{MediaType: original.MediaType, Digest: digest.FromBytes(source), Size: int64(len(source))}
	m.ArtifactType = nydusReferrerType
	return json.Marshal(m)
}

func isNydusV5(m ocispec.Manifest) bool {
	if m.SchemaVersion != 2 || m.MediaType != ocispec.MediaTypeImageManifest ||
		len(m.Layers) == 0 || m.Config.MediaType != ocispec.MediaTypeImageConfig {
		return false
	}
	bootstrap := m.Layers[len(m.Layers)-1].Annotations
	return bootstrap["containerd.io/snapshot/nydus-bootstrap"] == "true" &&
		bootstrap["containerd.io/snapshot/nydus-fs-version"] == "5"
}
