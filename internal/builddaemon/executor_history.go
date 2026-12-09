package builddaemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/inclusionAI/buildkit-service/internal/durable"
	control "github.com/moby/buildkit/api/services/control"
	buildkit "github.com/moby/buildkit/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Never infer remote completion from elapsed time, an absent ref, a transport
// error, or a response from another build. This also works after owner SIGKILL.
func solveHasEnded(ref string, recv func() (*control.BuildHistoryEvent, error)) (bool, error) {
	for {
		event, err := recv()
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if event.GetType() == control.BuildHistoryEventType_COMPLETE && event.GetRecord().GetRef() == ref && event.GetRecord().GetCompletedAt() != nil {
			return true, nil
		}
	}
}

// Fingerprint actual worker identities from ListWorkers; a recycled address is
// insufficient evidence that a request is reaching the original BuildKit.
func executorWorkerFingerprint(workers []*buildkit.WorkerInfo) (string, error) {
	if len(workers) == 0 {
		return "", errors.New("no BuildKit worker identities")
	}
	ids := make([]string, 0, len(workers))
	for _, w := range workers {
		if w == nil || w.ID == "" || strings.IndexByte(w.ID, 0) >= 0 {
			return "", errors.New("invalid BuildKit worker identity")
		}
		ids = append(ids, w.ID)
	}
	sort.Strings(ids)
	h := sha256.Sum256([]byte(strings.Join(ids, "\x00")))
	return hex.EncodeToString(h[:]), nil
}

// The legacy solver discards the registered job after Solve exits. A Status
// stream can finish normally or report the exact ref absent after its lookup
// window. Neither observation is sufficient before worker progress for that
// unique ref has been recorded on the very same worker.
func legacySolveEnded(ref, observed, current string, recv func() (*control.StatusResponse, error)) (bool, error) {
	if observed == "" || current != observed || ref == "" {
		return false, nil
	}
	seen := false
	for range 32 {
		event, err := recv()
		if errors.Is(err, io.EOF) {
			return seen, nil
		}
		if err != nil {
			s := status.Convert(err)
			if s.Code() == codes.Unknown && s.Message() == "no such job "+ref {
				return true, nil
			}
			return false, err
		}
		if event != nil && (len(event.Vertexes) > 0 || len(event.Statuses) > 0 || len(event.Logs) > 0) {
			seen = true
		}
	}
	// Bound work per probe when an active or retained job has a large backlog.
	return false, nil
}

func (r *realBuildRunner) completedSolve(ctx context.Context, suspect durable.SuspectSolve) (bool, error) {
	c, err := r.clientForAddr(ctx, suspect.Addr)
	if err != nil {
		return false, err
	}
	var fingerprint string
	if suspect.ObservedWorker != "" {
		workers, err := c.ListWorkers(ctx)
		if err != nil {
			return false, err
		}
		fingerprint, err = executorWorkerFingerprint(workers)
		if err != nil || fingerprint != suspect.ObservedWorker {
			return false, err
		}
	}
	hctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	history, err := c.ControlClient().ListenBuildHistory(hctx, &control.BuildHistoryRequest{Ref: suspect.Ref, EarlyExit: true})
	if err == nil {
		var done bool
		done, err = solveHasEnded(suspect.Ref, history.Recv)
		cancel()
		if err == nil {
			return done, nil
		}
	} else {
		cancel()
	}
	if status.Code(err) != codes.Unimplemented || suspect.ObservedWorker == "" {
		return false, err
	}
	stream, err := c.ControlClient().Status(ctx, &control.StatusRequest{Ref: suspect.Ref})
	if err != nil {
		return false, err
	}
	return legacySolveEnded(suspect.Ref, suspect.ObservedWorker, fingerprint, stream.Recv)
}

func reconcileExecutorSolves(ctx context.Context, store *durable.Store, pool string, runner *realBuildRunner, period time.Duration) {
	tick := time.NewTicker(max(period, 2*time.Second))
	defer tick.Stop()
	var lastWarning time.Time
	warn := func(format string, args ...any) {
		if ctx.Err() == nil && time.Since(lastWarning) >= time.Minute {
			durableDiagnosticf(format+"\n", args...)
			lastWarning = time.Now()
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		probe, cancel := context.WithTimeout(ctx, 3*time.Second)
		suspects, err := store.SuspectSolves(probe, pool, 8)
		cancel()
		if err != nil {
			warn("query unconfirmed BuildKit sessions: %v", err)
			continue
		}
		for _, s := range suspects {
			if ctx.Err() != nil {
				return
			}
			// The legacy worker waits six seconds before reporting an unknown job.
			probe, cancel = context.WithTimeout(ctx, 12*time.Second)
			ended, err := runner.completedSolve(probe, s)
			cancel()
			if !ended {
				if err != nil || time.Since(s.SuspectSince) > time.Minute {
					warn("holding worker quota until Solve completion is confirmed: worker=%s build=%s ref=%s history_error=%v", s.WorkerUID, s.BuildID, s.Ref, err)
				}
				continue
			}
			probe, cancel = context.WithTimeout(ctx, 3*time.Second)
			err = store.ReleaseSuspectSolve(probe, s)
			cancel()
			if err != nil {
				warn("release confirmed BuildKit session: %v", err)
			}
		}
	}
}
