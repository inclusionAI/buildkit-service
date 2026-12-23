package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"buildctl-batch/internal/durable"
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

// A pinned source is the subject of an untagged artifact.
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
	if json.Unmarshal(raw, &index) != nil || index.SchemaVersion != 2 || (index.MediaType != "" && index.MediaType != ocispec.MediaTypeImageIndex) ||
		json.Unmarshal(index.Manifests, &refs) != nil {
		return "", errors.New("invalid referrers index")
	}
	// Different conversions of the same source may have different digests.
	// A failed candidate is not a miss that can authorize another PUT.
	var candidateErr error
	for i := range refs {
		d := &refs[i]
		if d.MediaType == "" || d.Digest.Validate() != nil || d.Size <= 0 {
			candidateErr = errors.New("invalid referrer descriptor")
			continue
		}
		if d.ArtifactType != nydusReferrerType {
			continue
		}
		candidateErr = r.verifyReferrer(ctx, d)
		if candidateErr == nil {
			return d.Digest, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
	}
	return "", candidateErr
}

func (r *conversionRegistry) verifyReferrer(ctx context.Context, d *ocispec.Descriptor) error {
	if d.MediaType != ocispec.MediaTypeImageManifest || d.Digest.Algorithm() != digest.SHA256 || d.Size > conversionMetadataLimit {
		return errors.New("invalid Nydus descriptor")
	}
	m, size, err := r.nydusManifest(ctx, d.Digest)
	if err != nil {
		return err
	}
	if size != d.Size || m.ArtifactType != nydusReferrerType || m.Subject == nil ||
		m.Subject.Digest != r.source.Digest || m.Subject.MediaType != r.source.MediaType || m.Subject.Size != r.source.Size {
		return errors.New("invalid Nydus referrer for conversion subject")
	}
	return nil
}

// Apply identical content, source and platform checks before publishing
// a private attempt and when accepting an existing referrer.
func (r *conversionRegistry) nydusManifest(ctx context.Context, id digest.Digest) (*ocispec.Manifest, int64, error) {
	if err := r.loadSource(ctx); err != nil {
		return nil, 0, err
	}
	var mt string
	raw, err := r.request(ctx, "manifests/"+id.String(), nil, &mt)
	if err != nil {
		return nil, 0, err
	}
	var m ocispec.Manifest
	if digest.FromBytes(raw) != id || json.Unmarshal(raw, &m) != nil || mt != ocispec.MediaTypeImageManifest ||
		(m.MediaType != "" && m.MediaType != mt) || !isNydusV5(m) || m.Config.Digest.Validate() != nil ||
		m.Config.Digest.Algorithm() != digest.SHA256 || m.Config.Size <= 0 || m.Config.Size > conversionMetadataLimit {
		return nil, 0, errors.New("invalid RAFS v5 manifest")
	}
	m.MediaType = mt
	config, err := r.get(ctx, "blobs/"+m.Config.Digest.String())
	if err != nil {
		return nil, 0, err
	}
	var cfg ocispec.Image
	if digest.FromBytes(config) != m.Config.Digest || int64(len(config)) != m.Config.Size || json.Unmarshal(config, &cfg) != nil ||
		cfg.Config.Labels["io.akernel.nydus.source-digest"] != r.identifier ||
		cfg.OS != r.platform.OS || cfg.Architecture != r.platform.Architecture {
		return nil, 0, errors.New("invalid Nydus config, source label or platform")
	}
	for _, layer := range m.Layers {
		if layer.MediaType == "" || layer.Size <= 0 || layer.Digest.Validate() != nil || layer.Digest.Algorithm() != digest.SHA256 {
			return nil, 0, errors.New("invalid Nydus layer descriptor")
		}
	}
	bootstrap := m.Layers[len(m.Layers)-1]
	if err := checkRegistryBlob(ctx, r.client, r.auth, r.base+"blobs/"+bootstrap.Digest.String(), bootstrap); err != nil {
		return nil, 0, errors.New("registry could not verify Nydus bootstrap")
	}
	return &m, int64(len(raw)), nil
}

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
	// Reconcile the durable selection before touching the private attempt.
	// Recovery still works after the registry collects that attempt.
	found, err := reg.findReferrer(ctx)
	if err != nil {
		return false, err
	}
	if found != "" {
		return x.completeReferrer(ctx, p, found)
	}
	if p.ReconcileOnly {
		return false, nil
	}
	m, _, err := reg.nydusManifest(ctx, attempt)
	if err != nil {
		return false, err
	}
	if m.Subject != nil || m.ArtifactType != "" {
		return false, errors.New("expected a private Nydus attempt")
	}
	m.Subject = &reg.source
	m.ArtifactType = nydusReferrerType
	body, err := json.Marshal(m)
	if err != nil {
		return false, err
	}
	if len(body) > conversionMetadataLimit {
		return false, errors.New("oversized Nydus referrer manifest")
	}
	expected := digest.FromBytes(body)
	if p.Referrer != "" && p.Referrer != expected.String() {
		return false, errPublicationConflict
	}
	p.Referrer = expected.String()
	armed, err := x.store.AdvancePublication(ctx, p, false)
	if !armed || err != nil {
		return false, err
	}
	if _, err = reg.request(ctx, "manifests/"+expected.String(), body, nil); err != nil {
		var denied referrerDenied
		if errors.As(err, &denied) && p.Phase == "selected" {
			detail := denied.Error()
			if releaseErr := x.store.RejectReferrer(ctx, p, detail, classifyBuildFailure(detail)); releaseErr != nil {
				return false, releaseErr
			}
		}
		return false, err
	}
	// Complete the job only when readers can discover this result.
	// A delayed index or lost PUT receipt is retried by the sending phase.
	found, err = reg.findReferrer(ctx)
	if err != nil || found == "" {
		return false, err
	}
	p.Phase = "sending"
	return x.completeReferrer(ctx, p, found)
}

// Another conversion can satisfy the request before or after our PUT.
// Only mark our own output verified if we actually observed its digest.
func (x *buildExecutor) completeReferrer(ctx context.Context, p durable.Publication, found digest.Digest) (bool, error) {
	if p.Phase == "sending" && found.String() == p.Referrer {
		return x.store.AdvancePublication(ctx, p, true)
	}
	return x.store.SkipConversionPublication(ctx, p)
}

func isNydusV5(m ocispec.Manifest) bool {
	if m.SchemaVersion != 2 ||
		len(m.Layers) == 0 || m.Config.MediaType != ocispec.MediaTypeImageConfig {
		return false
	}
	bootstrap := m.Layers[len(m.Layers)-1].Annotations
	return bootstrap["containerd.io/snapshot/nydus-bootstrap"] == "true" &&
		bootstrap["containerd.io/snapshot/nydus-fs-version"] == "5"
}
