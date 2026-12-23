package main

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"buildctl-batch/internal/durable"
)

type directCheckpointStore struct {
	*attemptTestStore
	checkpoint durable.Publication
}

func (s *directCheckpointStore) SealOutput(_ context.Context, _ *durable.ExecutionLease, p durable.Publication) error {
	if s.checkpoint.Stage != "" || p.Stage != "oci" || p.Source != p.Target {
		return errors.New("unexpected second publication")
	}
	s.checkpoint = p
	return nil
}

func directFixture(t *testing.T) (*buildExecutor, *durable.ExecutionLease, *directCheckpointStore, *fakeRunner) {
	x, l, base, r := newAttemptFixture(t)
	s := &directCheckpointStore{attemptTestStore: base}
	x.store = s
	x.cfg.Executor.directPush = true
	x.cfg.Executor.repository = "reg.test/a"
	x.cfg.Executor.tagPrefix = "t"
	x.publication = &registryImageChecker{}
	l.Build.Push = true
	return x, l, s, r
}

func TestDirectPushFormats(t *testing.T) {
	for _, format := range []string{"oci", "nydus", "both", "resume"} {
		t.Run(format, func(t *testing.T) {
			x, l, s, r := directFixture(t)
			l.Build.ImageType = format
			if format == "resume" {
				l.Build.ImageType = "both"
				l.CompletedOCI = true
				l.OCISource, l.OCITarget = l.Build.Image, l.Build.Image
				l.OCIDigest = fakeImageDigest
			}
			if err := x.execute(t.Context(), l, func() {}); err != nil || s.outcome != durable.ExecutionSucceeded {
				t.Fatal(err, s.outcome)
			}
			got := r.snapshot()
			if len(got) != 1 && format != "both" || format == "both" && len(got) != 2 {
				t.Fatalf("solves: %d", len(got))
			}
			for i, q := range got {
				want := "reg.test/a:t"
				if q.Format == "nydus" {
					want += "_nydus_v3"
				}
				if !q.Push || q.Image != want || q.SolveRef != l.SolveRef(q.Format) {
					t.Fatal(q.Image, q.SolveRef)
				}
				if q.Format == "nydus" && l.Build.ImageType == "both" && !strings.Contains(r.dockerfiles[i], "reg.test/a:t@"+fakeImageDigest) {
					t.Fatal(r.dockerfiles[i])
				}
			}
			if (format == "both") != (s.checkpoint.Digest == fakeImageDigest) {
				t.Fatal(s.checkpoint)
			}
		})
	}
}

func TestDirectPushNoFalseSuccess(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want durable.ExecutionOutcome
	}{
		{"no receipt", nil, durable.ExecutionRetry},
		{"lost response", io.ErrUnexpectedEOF, durable.ExecutionUncertain},
		{"upload 500", &workerExportFailure{io.ErrClosedPipe, durable.ExportRegistryInternal}, durable.ExecutionRegistryWait},
		{"bad gateway", &workerExportFailure{io.ErrUnexpectedEOF, durable.ExportRegistryGateway}, durable.ExecutionRegistryWait},
		{"export failed", &workerExportFailure{io.ErrClosedPipe, durable.ExportFailed}, durable.ExecutionRetry},
		{"pull quota", errors.New("failed to fetch /v2/library/base/blobs/x: 429 Too Many Requests"), durable.ExecutionFailed},
		{"dockerfile", errors.New("dockerfile parse error"), durable.ExecutionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x, l, s, r := directFixture(t)
			r.err = tc.err
			r.omitDigest = tc.err == nil
			if err := x.execute(t.Context(), l, func() {}); err != nil || s.outcome != tc.want {
				t.Fatal(err, s.outcome)
			}
		})
	}
}

func TestDirectPushPolicy(t *testing.T) {
	for _, img := range []string{"reg.test/other:t", "reg.test/a:wrong", "reg.test/a:durable-reserved"} {
		x, l, s, r := directFixture(t)
		l.Build.Image = img
		if err := x.execute(t.Context(), l, func() {}); err != nil || s.outcome != durable.ExecutionFailed || len(r.snapshot()) != 0 {
			t.Fatal(img, err, s.outcome)
		}
	}
}
