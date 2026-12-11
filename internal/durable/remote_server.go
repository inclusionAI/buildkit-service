package durable

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	shardHeader  = "X-Buildkit-Shard"
	lengthHeader = "X-Buildkit-Expected-Bytes"
	objectPrefix = "/v1/objects/"
)

func validRemoteRef(ref FileRef) bool {
	if len(ref.SHA256) != 2*sha256.Size {
		return false
	}
	digest, err := hex.DecodeString(ref.SHA256)
	return validKey(ref.Key) && validKey(ref.StoreID) &&
		ref.Bytes >= 0 && err == nil && len(digest) == sha256.Size
}

// NewShardHandler serves one private volume. Every object operation is authenticated
// and targets a named shard, so an accidentally misrouted request cannot publish a bad reference.
func NewShardHandler(shard *Shard, token string, maxBytes int64, concurrency int) (http.Handler, error) {
	if shard == nil || !validKey(shard.ID()) || !validShardToken(token) || maxBytes < 1 || concurrency < 1 {
		return nil, errors.New("invalid shard identity, credential or limits")
	}
	fleet, err := NewFleet(shard)
	if err != nil {
		return nil, err
	}
	credential := sha256.Sum256([]byte("Bearer " + token))
	slots := make(chan struct{}, concurrency)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// An early 4xx/503 must leave a one-shot PUT body available for another shard.
		// Go's HTTP/1 transport may otherwise send it after the final response.
		if r.Method == http.MethodPut {
			w.Header().Set("Connection", "close")
		}
		auth := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(auth[:], credential[:]) != 1 {
			http.Error(w, "invalid shard credential", http.StatusUnauthorized)
			return
		}
		if r.Header.Get(shardHeader) != shard.ID() {
			http.Error(w, "shard identity mismatch", http.StatusMisdirectedRequest)
			return
		}
		if r.URL.Path == "/readyz" && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
			w.Header().Set(shardHeader, shard.ID())
			if len(slots) >= cap(slots) || !shard.canStartUpload() {
				http.Error(w, "shard busy", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		key, found := strings.CutPrefix(r.URL.Path, objectPrefix)
		if !found || !validKey(key) {
			http.NotFound(w, r)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "shard busy", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set(shardHeader, shard.ID())
		switch r.Method {
		case http.MethodPut:
			expected, err := strconv.ParseInt(r.Header.Get(lengthHeader), 10, 64)
			if err != nil || expected < -1 {
				http.Error(w, "invalid expected bytes", http.StatusBadRequest)
				return
			}
			if expected > maxBytes || r.ContentLength > maxBytes {
				http.Error(w, "object exceeds limit", http.StatusRequestEntityTooLarge)
				return
			}
			body := http.MaxBytesReader(w, r.Body, maxBytes)
			ref, err := fleet.Put(r.Context(), key, body, expected)
			if err != nil {
				shardError(w, err)
				return
			}
			w.Header().Del("Connection")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(ref)
		case http.MethodPost:
			// Hash the persisted bytes on their owner, avoiding a second network transfer.
			size, err := strconv.ParseInt(r.URL.Query().Get("bytes"), 10, 64)
			ref := FileRef{StoreID: shard.ID(), Key: key, Bytes: size, SHA256: r.URL.Query().Get("sha256")}
			if err != nil || !validRemoteRef(ref) {
				http.Error(w, "invalid object reference", http.StatusBadRequest)
				return
			}
			err = fleet.VerifyContext(r.Context(), ref)
			if err != nil {
				shardError(w, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case http.MethodGet, http.MethodHead:
			if strings.Contains(r.Header.Get("Range"), ",") {
				http.Error(w, "only one byte range is supported", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			file, err := os.Open(shard.objectPath(key))
			if err != nil {
				shardError(w, err)
				return
			}
			defer file.Close()
			info, err := file.Stat()
			if err != nil {
				shardError(w, err)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			http.ServeContent(w, r, "", info.ModTime(), file)
		case http.MethodDelete:
			if r.URL.Query().Has("committed") {
				size, err := strconv.ParseInt(r.URL.Query().Get("bytes"), 10, 64)
				ref := FileRef{StoreID: shard.ID(), Key: key, Bytes: size, SHA256: r.URL.Query().Get("sha256")}
				if err != nil || !validRemoteRef(ref) {
					http.Error(w, "invalid object reference", http.StatusBadRequest)
					return
				}
				if err := fleet.DeleteCommitted(r.Context(), ref); err != nil {
					shardError(w, err)
					return
				}
				w.WriteHeader(http.StatusNoContent)
				return
			}
			removed, err := fleet.DeleteKey(key)
			if err != nil {
				shardError(w, err)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(removed)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}), nil
}

func validShardToken(token string) bool {
	if token == "" {
		return false
	}
	for _, ch := range token {
		if ch < 33 || ch > 126 {
			return false
		}
	}
	return true
}

func shardError(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	var tooLarge *http.MaxBytesError
	switch {
	case errors.Is(err, ErrNoShard):
		code = http.StatusServiceUnavailable
	case errors.Is(err, ErrBudgetExhausted), errors.Is(err, unix.ENOSPC), errors.Is(err, unix.EDQUOT):
		code = http.StatusInsufficientStorage
	case errors.Is(err, ErrKeyConflict):
		code = http.StatusConflict
	case errors.Is(err, ErrUploadActive):
		code = http.StatusLocked
	case errors.Is(err, ErrUploadGone):
		code = http.StatusGone
	case errors.As(err, &tooLarge):
		code = http.StatusRequestEntityTooLarge
	case errors.Is(err, os.ErrNotExist), errors.Is(err, ErrNotFound):
		code = http.StatusNotFound
	}
	http.Error(w, http.StatusText(code), code)
}
