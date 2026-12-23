package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"buildctl-batch/internal/durable"
	"github.com/opencontainers/go-digest"
)

type directFlights interface {
	JoinDirect(context.Context, *durable.ExecutionLease, string) (durable.DirectReceipt, error)
	DirectStatus(context.Context, durable.DirectReceipt) (string, error)
	RecordDirect(context.Context, durable.DirectReceipt, string) error
	FinishDirectReuse(context.Context, *durable.ExecutionLease, durable.DirectReceipt) (bool, error)
}

func directKey(b *durable.BuildRecord, target string) string {
	raw, err := hex.DecodeString(b.SHA256)
	if err != nil || len(raw) != sha256.Size || target == "" {
		return ""
	}
	data, err := json.Marshal([]any{"direct-v1", b.EntryScope, b.Mode, b.Image, b.RoutedTarget, target, b.ImageType, b.SHA256, b.FileBytes, b.Options})
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Never make a successful Solve depend on storing the optional receipt.
func (x *buildExecutor) rememberDirect(ctx context.Context, r durable.DirectReceipt, d string) {
	if r.ID == "" {
		return
	}
	op, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	_ = x.store.(directFlights).RecordDirect(op, r, d)
}

// Only a small fraction of existing reservations can wait. No extra worker,
// connection, or global lock is held across a poll. Always leave time to Solve.
func (x *buildExecutor) tryDirect(ctx context.Context, l *durable.ExecutionLease, target string) (durable.DirectReceipt, bool) {
	var none durable.DirectReceipt
	b := l.Build
	store, ok := x.store.(directFlights)
	if !ok || x.followers == nil || x.followers.Full() || time.Until(b.DeadlineAt) < time.Minute {
		return none, false
	}
	key := directKey(b, target)
	if key == "" {
		return none, false
	}
	op, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	r, err := store.JoinDirect(op, l, key)
	cancel()
	if err != nil || r.ID == "" {
		return none, false
	}
	if r.ID == b.ID {
		return r, false
	}
	if !x.followers.Try() {
		return none, false
	}
	defer x.followers.Release()
	wait, stop := context.WithTimeout(ctx, min(30*time.Second, time.Until(b.DeadlineAt)/10))
	defer stop()
	for delay := 250 * time.Millisecond; r.Digest == ""; delay = min(2*time.Second, delay*2) {
		if !waitRetryInterval(wait, delay) {
			return none, false
		}
		r.Digest, err = store.DirectStatus(wait, r)
		if err != nil {
			return none, false
		}
	}
	if _, err = digest.Parse(r.Digest); err != nil {
		return none, false
	}
	check, end := context.WithTimeout(wait, 4*time.Second)
	defer end()
	got, err := x.publication.inspectImage(check, target, b.ImageType, nil)
	if err != nil || got.Digest != r.Digest {
		return none, false
	}
	// Dependencies resolve by digest. Check for a moved or deleted tag again.
	current, err := x.publication.Check(check, target)
	if err != nil || current.Digest != r.Digest {
		return none, false
	}
	// Even on an ambiguous commit, StartSolve rechecks ownership before any RPC.
	done, err := store.FinishDirectReuse(wait, l, r)
	return none, err == nil && done
}
