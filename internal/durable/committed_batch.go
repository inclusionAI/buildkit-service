package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
)

// This path is outside objectPrefix: old shards answer 404 without acting
// on any key. Only immutable objects with a known owner use this protocol.
const committedBatchPath = "/v1/objects:delete-committed"

func (f *RemoteFleet) deleteCommittedBatch(ctx context.Context, refs []FileRef) ([]bool, error) {
	f = f.Snapshot()
	id := refs[0].StoreID
	for _, ref := range refs {
		if ref.StoreID != id || !validRemoteRef(ref) {
			// Isolate an invalid local receipt without poisoning other deletions.
			return deleteIndividually(ctx, f, refs)
		}
	}
	body, err := json.Marshal(refs)
	if err != nil {
		return nil, err
	}
	req, err := f.request(ctx, http.MethodPost, id, committedBatchPath, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.send(req, http.StatusOK)
	if errors.Is(err, ErrNotFound) {
		return deleteIndividually(ctx, f, refs)
	}
	if err != nil {
		return nil, err
	}
	var done []bool
	if err := shardJSON(resp, &done); err != nil {
		return nil, err
	}
	if len(done) != len(refs) {
		return nil, errors.New("invalid committed deletion receipt count")
	}
	return done, nil
}

func (s *Shard) serveCommittedBatch(w http.ResponseWriter, r *http.Request) {
	// 128 receipts with bounded keys, owner IDs, digests and lengths fit in 64 KiB.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		shardError(w, err)
		return
	}
	var refs []FileRef
	if json.Unmarshal(body, &refs) != nil || len(refs) == 0 || len(refs) > gcBatchSize {
		http.Error(w, "invalid committed deletion batch", http.StatusBadRequest)
		return
	}
	// Validate the entire request before the first unlink.
	for _, ref := range refs {
		if ref.StoreID != s.ID() || !validRemoteRef(ref) {
			http.Error(w, "invalid committed object reference", http.StatusBadRequest)
			return
		}
	}
	done, err := s.unlinkCommitted(r.Context(), refs)
	if err != nil {
		shardError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(done)
}

// Keep the directory barrier even on ENOENT: an earlier deletion may have
// lost its reply before the directory update reached stable storage.
func (s *Shard) unlinkCommitted(ctx context.Context, refs []FileRef) ([]bool, error) {
	done := make([]bool, len(refs))
	for i, ref := range refs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		err := os.Remove(s.objectPath(ref.Key))
		done[i] = err == nil || errors.Is(err, os.ErrNotExist)
	}
	if err := syncDir(filepath.Join(s.dir, "objects")); err != nil {
		return nil, err
	}
	return done, nil
}

func (f *Fleet) deleteCommittedBatch(ctx context.Context, refs []FileRef) ([]bool, error) {
	for _, s := range f.shards {
		if s.ID() != refs[0].StoreID {
			continue
		}
		for _, ref := range refs {
			if ref.StoreID != s.ID() || !validKey(ref.Key) {
				return deleteIndividually(ctx, f, refs)
			}
		}
		return s.unlinkCommitted(ctx, refs)
	}
	return nil, ErrNotFound
}
