package builddaemon

import (
	"context"
	"errors"
	buildkit "github.com/moby/buildkit/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"io"
	"testing"

	control "github.com/moby/buildkit/api/services/control"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestSolveHistoryRequiresPositiveEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, ref       string
		kind            control.BuildHistoryEventType
		timestamp, want bool
		finalErr        error
	}{
		{"known completion", "wanted", control.BuildHistoryEventType_COMPLETE, true, true, io.EOF},
		{"different ref", "other", control.BuildHistoryEventType_COMPLETE, true, false, io.EOF},
		{"active", "wanted", control.BuildHistoryEventType_STARTED, false, false, io.EOF},
		{"incomplete record", "wanted", control.BuildHistoryEventType_COMPLETE, false, false, io.EOF},
		{"transport failed", "other", control.BuildHistoryEventType_STARTED, false, false, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &control.BuildHistoryRecord{Ref: tc.ref}
			if tc.timestamp {
				rec.CompletedAt = timestamppb.Now()
			}
			sent := false
			ended, err := solveHasEnded("wanted", func() (*control.BuildHistoryEvent, error) {
				if sent {
					return nil, tc.finalErr
				}
				sent = true
				return &control.BuildHistoryEvent{Type: tc.kind, Record: rec}, nil
			})
			if ended != tc.want || ((tc.finalErr == io.EOF && err != nil) || (tc.finalErr != io.EOF && !errors.Is(err, tc.finalErr))) {
				t.Fatalf("ended=%v err=%v", ended, err)
			}
		})
	}
}

func TestLegacySolveRequiresSameWorkerAndObservedRef(t *testing.T) {
	ref := "durable-build-1-oci"
	gone := status.Error(codes.Unknown, "no such job "+ref)
	active := &control.StatusResponse{Vertexes: []*control.Vertex{{Name: "RUN"}}}
	for _, tc := range []struct {
		name, observed, current string
		final                   error
		event                   *control.StatusResponse
		want                    bool
	}{
		{"expired ref", "original", "original", gone, nil, true},
		{"natural completion", "original", "original", io.EOF, active, true},
		{"empty stream", "original", "original", io.EOF, nil, false},
		{"no prior observation", "", "original", gone, nil, false},
		{"endpoint identity changed", "original", "new", gone, nil, false},
		{"wrong ref", "original", "original", status.Error(codes.Unknown, "no such job other"), nil, false},
		{"inaccessible", "original", "original", status.Error(codes.Unavailable, "no such job "+ref), nil, false},
		{"probe timed out", "original", "original", context.DeadlineExceeded, active, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := tc.event
			got, _ := legacySolveEnded(ref, tc.observed, tc.current, func() (*control.StatusResponse, error) {
				if event != nil {
					e := event
					event = nil
					return e, nil
				}
				return nil, tc.final
			})
			if got != tc.want {
				t.Fatalf("ended=%v", got)
			}
		})
	}
	calls := 0
	if got, _ := legacySolveEnded(ref, "original", "original", func() (*control.StatusResponse, error) { calls++; return active, nil }); got || calls != 32 {
		t.Fatal("active stream was not bounded")
	}
	a, err := executorWorkerFingerprint([]*buildkit.WorkerInfo{{ID: "z"}, {ID: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := executorWorkerFingerprint([]*buildkit.WorkerInfo{{ID: "x"}, {ID: "z"}})
	if a != b || err != nil {
		t.Fatalf("unstable worker fingerprint")
	}
	if _, err = executorWorkerFingerprint([]*buildkit.WorkerInfo{{ID: ""}}); err == nil {
		t.Fatal("empty identity accepted")
	}
}
