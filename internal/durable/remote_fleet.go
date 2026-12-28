package durable

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ErrObjectTooLarge is returned when a shard's single-object limit is exceeded.
var ErrObjectTooLarge = errors.New("object exceeds shard limit")

// ErrFileLength marks a persisted reference inconsistent with its storage object.
var ErrFileLength = errors.New("unexpected object length")

// RemoteFleet maps stable shard IDs to individual processes, each with its own volume.
type RemoteFleet struct {
	current   atomic.Pointer[RemoteFleet]
	routeMu   sync.Mutex     // serializes snapshot acquisition with directory swaps
	writers   sync.WaitGroup // used only on immutable snapshots
	endpoints map[string]string
	ids       []string
	reapIDs   []string // possible owners of an abandoned upload, including read-only shards
	writeIDs  []string
	token     string
	client    *http.Client
}

// NewRemoteFleet registers all read and cleanup owners. Optional write IDs restrict new uploads and intake probes.
func NewRemoteFleet(endpoints map[string]string, token string, writeIDs ...string) (*RemoteFleet, error) {
	if len(endpoints) == 0 || !validShardToken(token) {
		return nil, errors.New("shards and internal credential required")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	transport.ExpectContinueTimeout = 5 * time.Second
	transport.DisableCompression = true
	transport.MaxResponseHeaderBytes = 16 << 10
	f := &RemoteFleet{endpoints: make(map[string]string, len(endpoints)), token: token,
		client: &http.Client{Transport: transport, Timeout: 30 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	for id, endpoint := range endpoints {
		u, err := url.Parse(endpoint)
		if !validKey(id) || err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
			u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
			return nil, errors.New("invalid shard ID or base URL")
		}
		f.endpoints[id] = u.Scheme + "://" + u.Host
		f.ids = append(f.ids, id)
	}
	sort.Strings(f.ids)
	f.reapIDs = f.ids
	if len(writeIDs) == 0 {
		f.writeIDs = f.ids
	} else {
		seen := make(map[string]bool, len(writeIDs))
		for _, entry := range writeIDs {
			id := strings.TrimSpace(entry)
			if _, ok := f.endpoints[id]; !ok || seen[id] {
				return nil, errors.New("write shard IDs must be distinct registered members")
			}
			seen[id] = true
			f.writeIDs = append(f.writeIDs, id)
		}
		sort.Strings(f.writeIDs)
	}
	return f, nil
}

// NewLiveFleet must receive a valid initial directory before serving.
func NewLiveFleet(token string) *RemoteFleet { return &RemoteFleet{token: token} }

// Snapshot returns a read view. Writers that retain a view must use PinWriter.
// Old snapshots share the transport; no lock is held over network I/O.
func (f *RemoteFleet) Snapshot() *RemoteFleet {
	if cur := f.current.Load(); cur != nil {
		return cur
	}
	return f
}

// PinWriter holds a routing generation across the entire logical write,
// including retries after an ambiguous response. Never hold routeMu over I/O.
func (f *RemoteFleet) PinWriter() (*RemoteFleet, func()) {
	if f.current.Load() == nil { // static fleet or already pinned
		return f, func() {}
	}
	f.routeMu.Lock()
	cur := f.current.Load()
	cur.writers.Add(1)
	f.routeMu.Unlock()
	return cur, cur.writers.Done
}

// Only add readers or change write eligibility. Never accept URLs from the
// hot configuration, or allow a refresh to orphan an existing reader.
func (f *RemoteFleet) UpdateDirectory(prefix string, shards map[string]bool, retired ...string) error {
	endpoints := make(map[string]string, len(shards))
	var writes []string
	for id, writable := range shards {
		name := prefix + id
		if len(name) > 63 || !validKey(id) || strings.ContainsAny(id, "./:@") {
			return errors.New("invalid shard service")
		}
		endpoints[id] = "http://" + name + ":9011"
		if writable {
			writes = append(writes, id)
		}
	}
	if len(writes) == 0 {
		return errors.New("empty writer set")
	}
	for id, addr := range f.Snapshot().endpoints {
		if endpoints[id] != addr {
			return fmt.Errorf("cannot remove or remap shard %s", id)
		}
	}
	next, err := NewRemoteFleet(endpoints, f.token, writes...)
	if err != nil {
		return err
	}
	// Retirement is stronger than closing a write gate. Keep all addresses for
	// explicit owner operations, but no longer probe a decommissioned volume.
	if len(retired) > 0 {
		retiredIDs := make(map[string]bool, len(retired))
		for _, id := range retired {
			if writable, ok := shards[id]; !ok || writable || retiredIDs[id] {
				return fmt.Errorf("retired shard %q must be a distinct read-only member", id)
			}
			retiredIDs[id] = true
		}
		next.reapIDs = slices.DeleteFunc(slices.Clone(next.ids), func(id string) bool { return retiredIDs[id] })
	}
	if old := f.Snapshot(); old.client != nil {
		next.client = old.client
	}
	// The directory watcher runs serially. Switch new requests immediately,
	// but do not acknowledge this revision until no old writer can retry.
	f.routeMu.Lock()
	previous := f.current.Swap(next)
	f.routeMu.Unlock()
	if previous != nil {
		previous.writers.Wait()
	}
	return nil
}

func (f *RemoteFleet) request(ctx context.Context, method, id, path string, body io.Reader) (*http.Request, error) {
	f = f.Snapshot()
	base, ok := f.endpoints[id]
	if !ok {
		return nil, ErrNotFound
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+f.token)
	req.Header.Set(shardHeader, id)
	return req, nil
}

func (f *RemoteFleet) send(req *http.Request, expected int) (*http.Response, error) {
	resp, err := f.Snapshot().client.Do(req)
	if err != nil {
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		return nil, fmt.Errorf("%w: %w", ErrNoShard, err)
	}
	if resp.StatusCode != expected {
		resp.Body.Close()
		var cause error
		switch resp.StatusCode {
		case http.StatusServiceUnavailable, http.StatusTooManyRequests:
			cause = ErrNoShard
		case http.StatusInsufficientStorage:
			cause = ErrBudgetExhausted
		case http.StatusRequestEntityTooLarge:
			cause = ErrObjectTooLarge
		case http.StatusConflict:
			cause = ErrKeyConflict
		case http.StatusLocked:
			cause = ErrUploadActive
		case http.StatusGone:
			cause = ErrUploadGone
		case http.StatusNotFound:
			cause = ErrNotFound
		default:
			cause = errors.New("unexpected shard response")
		}
		return nil, fmt.Errorf("shard %s HTTP %d: %w", req.Header.Get(shardHeader), resp.StatusCode, cause)
	}
	if resp.Header.Get(shardHeader) != req.Header.Get(shardHeader) {
		resp.Body.Close()
		return nil, errors.New("unexpected shard identity")
	}
	return resp, nil
}

func shardJSON(resp *http.Response, dst any) error {
	defer resp.Body.Close()
	const limit = 2048
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return err
	}
	if len(data) > limit {
		return errors.New("oversized shard reply")
	}
	return json.Unmarshal(data, dst)
}

// oneShotBody closes the race with a transport that is still scheduling its
// writer when an early error arrives. A new attempt is safe only if the old
// attempt can never start (or have started) reading the caller's stream.
type oneShotBody struct {
	reader   io.Reader
	mu       sync.Mutex
	started  bool
	disabled bool
	digest   hash.Hash
	bytes    int64
	readErr  error
}

func (b *oneShotBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	if b.disabled {
		b.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	b.started = true
	b.mu.Unlock()
	n, err := b.reader.Read(p)
	b.mu.Lock()
	if n > 0 {
		_, _ = b.digest.Write(p[:n])
		b.bytes += int64(n)
	}
	if err != nil && err != io.EOF {
		b.readErr = err
	}
	b.mu.Unlock()
	return n, err
}

func (b *oneShotBody) stop() (started bool, size int64, digest string, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.disabled = true
	return b.started, b.bytes, hex.EncodeToString(b.digest.Sum(nil)), b.readErr
}

func (f *RemoteFleet) Put(ctx context.Context, key string, r io.Reader, expected int64) (FileRef, error) {
	f, release := f.PinWriter()
	defer release()
	return f.put(ctx, key, r, expected, len(f.writeIDs))
}

// PutLogChunk pins a replayable log write to one shard. If the response is lost,
// replaying the same key cannot leave an unindexed copy on another shard.
func (f *RemoteFleet) PutLogChunk(ctx context.Context, key string, r io.Reader, expected int64) (FileRef, error) {
	f, release := f.PinWriter()
	defer release()
	return f.put(ctx, key, r, expected, 1)
}

func (f *RemoteFleet) put(ctx context.Context, key string, r io.Reader, expected int64, candidates int) (FileRef, error) {
	if !validKey(key) || r == nil || expected < -1 {
		return FileRef{}, errors.New("invalid upload arguments")
	}
	// Random build keys spread concurrent uploads; the same key starts on the same owner.
	h := fnv.New32a()
	_, _ = io.WriteString(h, key)
	start := int(uint64(h.Sum32()) % uint64(len(f.writeIDs)))
	var lastErr error
	for i := range candidates {
		id := f.writeIDs[(start+i)%len(f.writeIDs)]
		body := &oneShotBody{reader: r, digest: sha256.New()}
		req, err := f.request(ctx, http.MethodPut, id, objectPrefix+key, body)
		if err != nil {
			return FileRef{}, err
		}
		req.Header.Set("Expect", "100-continue")
		req.Header.Set(lengthHeader, strconv.FormatInt(expected, 10))
		resp, err := f.send(req, http.StatusOK)
		started, size, digest, readErr := body.stop()
		if readErr != nil {
			if resp != nil {
				resp.Body.Close()
			}
			return FileRef{}, readErr
		}
		if err != nil {
			if started || !errors.Is(err, ErrNoShard) {
				return FileRef{}, err
			}
			lastErr = err
			continue
		}
		var ref FileRef
		if err := shardJSON(resp, &ref); err != nil {
			return FileRef{}, err
		}
		if !validRemoteRef(ref) || ref.Key != key || ref.StoreID != id || ref.Bytes != size || ref.SHA256 != digest || (expected >= 0 && size != expected) {
			return FileRef{}, errors.New("uploaded bytes do not match shard reference")
		}
		return ref, nil
	}
	return FileRef{}, lastErr
}

func (f *RemoteFleet) Verify(ref FileRef) error { return f.VerifyContext(context.Background(), ref) }

func (f *RemoteFleet) VerifyContext(ctx context.Context, ref FileRef) error {
	if !validRemoteRef(ref) {
		return errors.New("invalid object reference")
	}
	path := objectPrefix + ref.Key + "?bytes=" + strconv.FormatInt(ref.Bytes, 10) + "&sha256=" + ref.SHA256
	req, err := f.request(ctx, http.MethodPost, ref.StoreID, path, nil)
	if err != nil {
		return err
	}
	resp, err := f.send(req, http.StatusNoContent)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func (f *RemoteFleet) OpenStream(ref FileRef) (io.ReadCloser, error) {
	return f.OpenStreamContext(context.Background(), ref)
}

func (f *RemoteFleet) OpenStreamContext(ctx context.Context, ref FileRef) (io.ReadCloser, error) {
	if !validRemoteRef(ref) {
		return nil, errors.New("invalid object reference")
	}
	req, err := f.request(ctx, http.MethodGet, ref.StoreID, objectPrefix+ref.Key, nil)
	if err != nil {
		return nil, err
	}
	resp, err := f.send(req, http.StatusOK)
	if err != nil {
		return nil, err
	}
	if resp.ContentLength != ref.Bytes {
		resp.Body.Close()
		return nil, ErrFileLength
	}
	return resp.Body, nil
}

// DeleteCommitted targets the persisted owner and does not seal an immutable terminal key.
func (f *RemoteFleet) DeleteCommitted(ctx context.Context, ref FileRef) error {
	if !validRemoteRef(ref) {
		return errors.New("invalid object reference")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	path := objectPrefix + ref.Key + "?committed=1&bytes=" + strconv.FormatInt(ref.Bytes, 10) + "&sha256=" + ref.SHA256
	req, err := f.request(ctx, http.MethodDelete, ref.StoreID, path, nil)
	if err != nil {
		return err
	}
	resp, err := f.send(req, http.StatusNoContent)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func (f *RemoteFleet) DeleteKey(key string) (bool, error) {
	return f.DeleteKeyContext(context.Background(), key)
}

func (f *RemoteFleet) deleteFromShard(ctx context.Context, id, key string) (bool, error) {
	req, err := f.request(ctx, http.MethodDelete, id, objectPrefix+key, nil)
	if err != nil {
		return false, err
	}
	resp, err := f.send(req, http.StatusOK)
	if err != nil {
		return false, err
	}
	var removed bool
	err = shardJSON(resp, &removed)
	return removed, err
}

func (f *RemoteFleet) DeleteAbandoned(ctx context.Context, item ReapedUpload) error {
	f = f.Snapshot()
	// Never discard a reservation naming an owner outside the cleanup set.
	if item.FileStoreID != "" && !slices.Contains(f.reapIDs, item.FileStoreID) {
		return fmt.Errorf("%w: unresolved upload owner %q", ErrNoShard, item.FileStoreID)
	}
	_, err := f.deleteAcross(ctx, item.ObjectKey, f.reapIDs)
	return err
}

func (f *RemoteFleet) DeleteKeyContext(ctx context.Context, key string) (bool, error) {
	f = f.Snapshot()
	return f.deleteAcross(ctx, key, f.ids)
}

func (f *RemoteFleet) deleteAcross(ctx context.Context, key string, ids []string) (bool, error) {
	if len(ids) == 0 {
		return false, ErrNoShard
	}
	if !validKey(key) {
		return false, errors.New("invalid object key")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	type result struct {
		removed bool
		err     error
	}
	results := make(chan result, len(ids))
	for _, id := range ids {
		go func() {
			removed, err := f.deleteFromShard(ctx, id, key)
			results <- result{removed, err}
		}()
	}
	var removed, active bool
	var failure error
	for range ids {
		result := <-results
		removed = removed || result.removed
		if errors.Is(result.err, ErrUploadActive) {
			active = true
		} else if result.err != nil {
			failure = errors.Join(failure, result.err)
		}
	}
	if failure == nil && active {
		failure = ErrUploadActive
	}
	return removed, failure
}

// Ready checks only the shards selected for new uploads.
func (f *RemoteFleet) Ready(ctx context.Context) error {
	f = f.Snapshot()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	results := make(chan error, len(f.writeIDs))
	for _, id := range f.writeIDs {
		go func() {
			req, err := f.request(ctx, http.MethodHead, id, "/readyz", nil)
			if err == nil {
				var resp *http.Response
				resp, err = f.send(req, http.StatusOK)
				if err == nil {
					err = resp.Body.Close()
				}
			}
			results <- err
		}()
	}
	for range f.writeIDs {
		if err := <-results; err == nil {
			return nil
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrNoShard
}
