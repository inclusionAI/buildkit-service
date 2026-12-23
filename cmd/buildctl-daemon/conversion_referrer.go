package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"buildctl-batch/internal/durable"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const nydusReferrerType = "application/vnd.akernel.nydus.v1"

// Only the conversion endpoint may accept an immutable input. Keep the
// generic registry checks and tag publisher restricted to tagged images.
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

// The database reserves the normalized subject, not an output tag. Different
// scopes publishing the same platform digest contend on one publication target.
func conversionTarget(image string) string {
	if strings.Contains(image, "@") {
		return image
	}
	return ensureNydusV3Suffix(image)
}

func (e executorConfig) conversionRefs(image, attempt string) (string, string, error) {
	repo, id, pinned := strings.Cut(image, "@")
	if !pinned {
		return publicationRefs(conversionTarget(image), attempt, e.repository, e.tagPrefix)
	}
	// Keep the existing digest prefix policy without creating a public tag.
	normalized, _, err := normalizeConversionReference(image)
	if err != nil || normalized != image || !allowsRepository(e.repository, repo) ||
		!strings.HasPrefix(strings.Replace(id, ":", "-", 1), e.tagPrefix) {
		return "", "", errors.New("conversion subject violates publication policy")
	}
	return repo + ":" + attempt, image, nil
}

// Only a complete native index can establish a miss. ACR also lists unrelated
// artifacts and may encode an empty descriptor array as null.
func (r *conversionRegistry) findReferrer(ctx context.Context) (digest.Digest, error) {
	raw, err := r.get(ctx, "referrers/"+r.identifier)
	if err != nil {
		return "", err
	}
	var index struct {
		SchemaVersion int
		MediaType     string
		Manifests     json.RawMessage
	}
	var refs []ocispec.Descriptor
	if json.Unmarshal(raw, &index) != nil || index.SchemaVersion != 2 || index.MediaType != ocispec.MediaTypeImageIndex ||
		json.Unmarshal(index.Manifests, &refs) != nil {
		return "", errors.New("invalid referrers index")
	}
	var match *ocispec.Descriptor
	for i := range refs {
		d := &refs[i]
		if d.MediaType == "" || d.Digest.Validate() != nil || d.Size <= 0 {
			return "", errors.New("invalid referrer descriptor")
		}
		if d.ArtifactType != nydusReferrerType {
			continue
		}
		if d.MediaType != ocispec.MediaTypeImageManifest || d.Digest.Algorithm() != digest.SHA256 || d.Size > conversionMetadataLimit ||
			(match != nil && match.Digest != d.Digest) {
			return "", errors.New("invalid or ambiguous Nydus referrers")
		}
		match = d
	}
	if match == nil {
		return "", nil
	}
	raw, err = r.get(ctx, "manifests/"+match.Digest.String())
	if err != nil {
		return "", err
	}
	var m ocispec.Manifest
	if int64(len(raw)) != match.Size || digest.FromBytes(raw) != match.Digest || json.Unmarshal(raw, &m) != nil ||
		m.ArtifactType != nydusReferrerType || !isNydusV5(m) || m.Subject == nil || m.Subject.Digest != r.subject ||
		!images.IsManifestType(m.Subject.MediaType) || m.Subject.Size <= 0 || m.Config.Digest.Validate() != nil ||
		m.Config.Digest.Algorithm() != digest.SHA256 || m.Config.Size <= 0 || m.Config.Size > conversionMetadataLimit {
		return "", errors.New("invalid Nydus referrer for conversion subject")
	}
	raw, err = r.get(ctx, "blobs/"+m.Config.Digest.String())
	if err != nil {
		return "", err
	}
	var cfg ocispec.Image
	if digest.FromBytes(raw) != m.Config.Digest || int64(len(raw)) != m.Config.Size || json.Unmarshal(raw, &cfg) != nil ||
		cfg.Config.Labels["io.akernel.nydus.source-digest"] != r.identifier {
		return "", errors.New("invalid Nydus source label")
	}
	return match.Digest, nil
}

// An execution can outlive its original entry. Reconstruct the exact same
// content from the pinned source and attempt on every takeover.
func (x *buildExecutor) publishReferrer(ctx context.Context, p durable.Publication) (bool, error) {
	if _, _, err := x.cfg.Executor.conversionRefs(p.Target, "durable-check"); err != nil || p.Stage != imageTypeNydus {
		return false, errors.New("invalid referrer publication")
	}
	attempt, err := digest.Parse(p.Digest)
	if err != nil {
		return false, err
	}
	reg, err := x.publication.conversionRegistry(p.Target)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ctx = docker.WithScope(ctx, "repository:"+reg.repo+":pull,push")
	body, err := reg.referrerManifest(ctx, attempt)
	if err != nil {
		return false, err
	}
	expected := digest.FromBytes(body)
	// The shared publication_targets reservation is already held. Recheck
	// after taking it, since another scope may have won during the solve.
	found, err := reg.findReferrer(ctx)
	if err != nil {
		return false, err
	}
	if found != "" {
		if found == expected {
			return x.store.AdvancePublication(ctx, p, true)
		}
		if p.Phase == "selected" {
			return x.store.SkipConversionPublication(ctx, p)
		}
		return false, errPublicationConflict
	}
	if p.ReconcileOnly {
		return false, nil
	}
	armed, err := x.store.AdvancePublication(ctx, p, false)
	if !armed || err != nil {
		return false, err
	}
	if _, err = reg.request(ctx, "manifests/"+expected.String(), body); err != nil {
		return false, err
	}
	// Keep the reservation until readers can actually discover this result.
	// A delayed index or lost PUT receipt is retried by the sending phase.
	found, err = reg.findReferrer(ctx)
	if err != nil || found != expected {
		return false, err
	}
	p.Phase = "sending"
	return x.store.AdvancePublication(ctx, p, true)
}

func (reg *conversionRegistry) referrerManifest(ctx context.Context, attempt digest.Digest) ([]byte, error) {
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
