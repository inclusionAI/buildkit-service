package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/containerd/containerd/v2/core/images"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"buildctl-batch/internal/durable"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	errdefs "github.com/containerd/errdefs"
	"github.com/distribution/reference"
	digest "github.com/opencontainers/go-digest"
)

func newExecutorPublisher(cfg config) (*registryImageChecker, error) {
	if strings.HasPrefix(cfg.Executor.tagPrefix, "durable-") || cfg.Executor.publisherConfig == "" {
		return nil, errors.New("publication requires a non-reserved tag prefix and publisher Docker config directory")
	}
	info, err := os.Stat(cfg.Executor.publisherConfig)
	if err != nil || !info.IsDir() {
		return nil, errors.New("invalid publisher Docker config directory")
	}
	rules := parseRegistryHostRules(cfg.RegistryRules)
	if cfg.Executor.repository == "*" && len(rules) == 0 {
		return nil, errors.New("publication requires registry host rules")
	}
	for _, repo := range strings.Split(cfg.Executor.repository, ",") {
		if repo == "*" && cfg.Executor.repository == "*" {
			break
		}
		n, err := reference.ParseNormalizedNamed(repo)
		if err != nil || reference.TrimNamed(n).String() != repo {
			return nil, fmt.Errorf("invalid publication repository %q", repo)
		}
		if _, ok := rules[normalizeRegistryHost(reference.Domain(n))]; !ok {
			return nil, fmt.Errorf("publication registry %s missing from registry-check-host-rules", reference.Domain(n))
		}
	}
	return &registryImageChecker{hostRules: rules, configDir: cfg.Executor.publisherConfig, timeout: cfg.RegistryTimeout}, nil
}
func allowsRepository(policy, repo string) bool {
	return policy == "*" || slices.Contains(strings.Split(policy, ","), repo)
}

func publicationRefs(raw, attempt, repo, prefix string) (string, string, error) {
	target, _, err := normalizeRegistryImageReference(raw)
	if err != nil {
		return "", "", err
	}
	n, err := reference.ParseNormalizedNamed(target)
	if err != nil {
		return "", "", err
	}
	if !allowsRepository(repo, reference.TrimNamed(n).String()) || !strings.HasPrefix(n.(reference.Tagged).Tag(), prefix) || strings.HasPrefix(n.(reference.Tagged).Tag(), "durable-") {
		return "", "", errors.New("publication destination violates repository or tag policy")
	}
	src, err := reference.WithTag(reference.TrimNamed(n), attempt)
	if err != nil {
		return "", "", err
	}
	return src.String(), target, nil
}

// The final checkpoint frees the worker and its spool before any registry wait.
// Keep both formats of a healthy build on this executor while capacity is available.
func (x *buildExecutor) publishExecution(ctx context.Context, l *durable.ExecutionLease) error {
	if err := x.acquirePublicationSlot(ctx); err != nil {
		return err
	}
	defer func() { x.publicationSlots.Release() }()
	for {
		p, err := x.store.PublicationForExecution(ctx, l)
		if errors.Is(err, durable.ErrNoExecution) {
			return nil // Finished, fenced, or a competing build holds the tag set.
		}
		if err != nil {
			return err
		}
		verified, err := x.publishOutput(ctx, p)
		if err != nil || !verified {
			return err // An unconfirmed write is handed to durable reconciliation.
		}
		if p.Stage != imageTypeOCI || l.Build.ImageType != imageTypeBoth {
			return nil
		}
	}
}

func (x *buildExecutor) acquirePublicationSlot(ctx context.Context) error {
	return x.publicationSlots.Acquire(ctx)
}

func (x *buildExecutor) publishLoop(ctx context.Context, s *durable.Store) {
	for ctx.Err() == nil {
		p, err := s.NextPublication(ctx, x.cfg.DurableScope)
		var verified bool
		if err == nil {
			until := p.Deadline
			if p.ReconcileOnly {
				until = time.Now().Add(x.cfg.RegistryTimeout)
			}
			op, cancel := context.WithDeadline(ctx, until)
			if err = x.acquirePublicationSlot(op); err == nil {
				verified, err = x.publishOutput(op, p)
				x.publicationSlots.Release()
			}
			cancel()
		}
		if verified && err == nil {
			continue
		}
		if err != nil && !errors.Is(err, durable.ErrNoExecution) && ctx.Err() == nil {
			durableDiagnosticf("publication build=%s stage=%s: %v\n", p.ID, p.Stage, err)
		}
		if !waitRetryInterval(ctx, x.cfg.Executor.poll) {
			return
		}
	}
}

func (x *buildExecutor) publishOutput(ctx context.Context, p durable.Publication) (bool, error) {
	src, err := reference.ParseNormalizedNamed(p.Source)
	if err != nil {
		return false, err
	}
	dst, err := reference.ParseNormalizedNamed(p.Target)
	if err != nil {
		return false, err
	}
	repo := reference.TrimNamed(dst).String()
	if reference.TrimNamed(src).String() != repo || !allowsRepository(x.cfg.Executor.repository, repo) {
		return false, errors.New("publication repository mismatch")
	}
	tag, ok := dst.(reference.Tagged)
	if !ok || strings.HasPrefix(tag.Tag(), "durable-") || !strings.HasPrefix(tag.Tag(), x.cfg.Executor.tagPrefix) {
		return false, errors.New("publication target prefix mismatch")
	}
	expected, err := digest.Parse(p.Digest)
	if err != nil {
		return false, err
	}
	// Keep the original attempt digest as the database fence. The bytes
	// actually sent and reconciled include the source descriptor.
	var conversion *conversionPromotion
	published := expected
	if p.Conversion {
		if p.Stage != imageTypeNydus || p.Target != ensureNydusV3Suffix(conversionTarget(p.Image)) {
			return false, errors.New("invalid conversion subject or target")
		}
		conversion = &conversionPromotion{image: p.Image}
		if strings.Contains(p.Image, "@") {
			conversion.referrer, err = x.publication.referrerManifest(ctx, p.Image, expected)
			if err != nil {
				return false, err
			}
			published = digest.FromBytes(conversion.referrer)
		}
	}
	current, err := x.publication.checkManifestTag(ctx, p.Target)
	if err != nil && !errors.Is(err, errdefs.ErrNotFound) {
		return false, err
	}
	if err == nil && current.Digest == published.String() {
		return x.store.AdvancePublication(ctx, p, true)
	}
	if p.Phase == "sending" && (p.ReconcileOnly || !errors.Is(err, errdefs.ErrNotFound)) {
		return false, nil
	}
	if p.Conversion {
		// A registry HEAD 404 alone cannot authorize a conversion PUT.
		// Recheck after the attempt, including when recovering a publisher.
		exists, checkErr := x.publication.conversionDestinationExists(ctx, p.Image)
		if checkErr != nil {
			return false, checkErr
		}
		if exists {
			if p.Phase != "selected" {
				return false, nil
			}
			return x.store.SkipConversionPublication(ctx, p)
		}
		if err == nil {
			// HEAD saw a different manifest. A contradictory GET must not
			// authorize replacing it. Leave the publication for reconciliation.
			return false, errPublicationConflict
		}
	}
	writeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var armed bool
	err = x.publication.promoteManifest(writeCtx, src, dst, expected, conversion, func(requestCtx context.Context) (bool, error) {
		var armErr error
		armed, armErr = x.store.AdvancePublication(requestCtx, p, false)
		return armed, armErr
	})
	if errors.Is(err, errPublicationNotOwned) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if armed {
		p.Phase = "sending"
	}
	return x.store.AdvancePublication(ctx, p, true)
}

// The containerd resolver also returns ErrNotFound for an oversized existing
// manifest. Only an actual tag 404 may authorize a new Solve or a repeated publication.
type attemptTagTransport struct {
	http.RoundTripper
	host, path string
	status     atomic.Int32
}

func (t *attemptTagTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(req)
	if err == nil && req.URL.Host == t.host && req.URL.Path == t.path && (req.Method == http.MethodHead || req.Method == http.MethodGet) {
		t.status.Store(int32(resp.StatusCode))
	}
	return resp, err
}

func (r *registryImageChecker) checkManifestTag(ctx context.Context, image string) (imageCheckResult, error) {
	n, err := reference.ParseNormalizedNamed(image)
	if err != nil {
		return imageCheckResult{}, err
	}
	tag, ok := n.(reference.Tagged)
	if !ok {
		return imageCheckResult{}, errors.New("manifest reference requires a tag")
	}
	host, err := docker.DefaultHost(reference.Domain(n))
	if err != nil {
		return imageCheckResult{}, err
	}
	probe := &attemptTagTransport{RoundTripper: r.transport, host: host, path: "/v2/" + reference.Path(n) + "/manifests/" + tag.Tag()}
	if probe.RoundTripper == nil {
		probe.RoundTripper = http.DefaultTransport
	}
	checker := *r
	checker.transport = probe
	result, err := checker.Check(ctx, image)
	if errors.Is(err, errdefs.ErrNotFound) && probe.status.Load() != http.StatusNotFound {
		return imageCheckResult{}, fmt.Errorf("tag lookup inconclusive (HTTP %d): %v", probe.status.Load(), err)
	}
	return result, err
}

func (x *buildExecutor) recoverAttempts(ctx context.Context, store *durable.Store, runner *realBuildRunner) {
	for ctx.Err() == nil {
		err := x.recoverAttempt(ctx, store, runner)
		if err != nil && !errors.Is(err, durable.ErrNoExecution) && !errors.Is(err, durable.ErrLeaseLost) && ctx.Err() == nil {
			durableDiagnosticf("recover attempt: %v\n", err)
		}
		// ExpiredPush reserves each selected row until its next probe time.
		// Drain other eligible rows immediately and back off on empty or failed lookups.
		if err != nil && !waitRetryInterval(ctx, x.cfg.Executor.poll) {
			return
		}
	}
}

func (x *buildExecutor) recoverAttempt(ctx context.Context, s *durable.Store, runner *realBuildRunner) error {
	p, err := s.ExpiredPush(ctx, x.cfg.DurableScope)
	if err != nil {
		return err
	}
	step := buildStepsForImageType(p.Image, p.Stage, true)[0]
	src, dst, err := publicationRefs(step.Image, p.Ref, x.cfg.Executor.repository, x.cfg.Executor.tagPrefix)
	if err != nil {
		return err
	}
	result, err := x.publication.inspectImage(ctx, src, p.Stage, nil)
	if errors.Is(err, errdefs.ErrNotFound) {
		// A missing child blob is not a missing tag. Resolve the top-level
		// descriptor independently before recording a negative observation.
		ended := p.CheckWorker && p.RetiredWorker
		if p.CheckWorker && !ended {
			probe, cancel := context.WithTimeout(ctx, 12*time.Second)
			ended, err = runner.completedSolve(probe, durable.SuspectSolve{Addr: p.Addr, Ref: p.Ref, ObservedWorker: p.ObservedWorker})
			cancel()
			if err != nil || !ended {
				return err
			}
		}
		_, headErr := x.publication.checkManifestTag(ctx, src)
		if !errors.Is(headErr, errdefs.ErrNotFound) {
			return headErr
		}
		return s.RecoverMissingPush(ctx, p, ended)
	}
	if err != nil {
		return err
	}
	if !(images.IsManifestType(result.MediaType) || images.IsIndexType(result.MediaType)) {
		return errors.New("attempt tag is not an image manifest")
	}
	return s.RecoverPush(ctx, p, &durable.Publication{Stage: p.Stage, Source: src, Target: dst, Digest: result.Digest})
}
