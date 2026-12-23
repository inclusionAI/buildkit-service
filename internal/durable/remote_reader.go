package durable

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// OpenReaderAt reads only the requested byte ranges, including a ZIP's central directory.
func (f *RemoteFleet) OpenReaderAt(ctx context.Context, ref FileRef) (io.ReaderAt, error) {
	if !validRemoteRef(ref) {
		return nil, errors.New("invalid object reference")
	}
	f = f.Snapshot()
	if _, ok := f.endpoints[ref.StoreID]; !ok {
		return nil, ErrNotFound
	}
	return &shardReaderAt{f, ctx, ref}, nil
}

type shardReaderAt struct {
	fleet *RemoteFleet
	ctx   context.Context
	ref   FileRef
}

func (r *shardReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative read offset")
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.ref.Bytes {
		return 0, io.EOF
	}
	count := int64(len(p))
	if remaining := r.ref.Bytes - off; count > remaining {
		count = remaining
	}
	end := off + count - 1
	req, err := r.fleet.request(r.ctx, http.MethodGet, r.ref.StoreID, objectPrefix+r.ref.Key, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, end))
	resp, err := r.fleet.send(req, http.StatusPartialContent)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.ContentLength != count || resp.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", off, end, r.ref.Bytes) {
		return 0, errors.New("invalid byte range returned by shard")
	}
	n, err := io.ReadFull(resp.Body, p[:count])
	if err == nil && n < len(p) {
		err = io.EOF
	}
	return n, err
}
