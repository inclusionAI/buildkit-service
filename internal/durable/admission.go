package durable

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"time"
)

const admissionDBTimeout = 30 * time.Second

// DefaultBuildMode is used when neither the request nor the deployment selects a mode.
const DefaultBuildMode = "default_mode"

var ErrBuildDeadlineTooLong = errors.New("timeout_seconds exceeds the configured build limit")

// SubmitRequest combines the input stream and the options fixed at admission.
type SubmitRequest struct {
	ConversionKey string // Registry API host and source reference, independent of entry scope.
	SyncWaitToken string
	SyncWaitTTL   time.Duration
	Image         string
	RoutedTarget  string
	Target        string
	Mode          string
	ImageType     string
	Push          bool
	TimeoutSec    int
	// A negative ZipBytes reserves capacity incrementally as the stream arrives.
	Zip          io.Reader
	ZipBytes     int64
	ReserveBytes int64
	Options      json.RawMessage
	// Finalize consumes trailing multipart fields before the task transaction.
	Finalize func(context.Context, FileRef, *SubmitRequest) error
}

// ObjectStore.Put returns a durable receipt with the length and SHA-256 of the stored stream.
type ObjectStore interface {
	Put(context.Context, string, io.Reader, int64) (FileRef, error)
	DeleteKeyContext(context.Context, string) (bool, error)
	DeleteCommitted(context.Context, FileRef) error
}

// Admission commits a task after its durable upload receipt and request have been validated.
type Admission struct {
	MaxQueuedBuilds int64
	MaxQueuedBytes  int64
	MaxUploadBytes  int64
	KeepTTL         time.Duration
	Store           *Store
	Fleet           ObjectStore
	EntryScope      string
	UploadTTL       time.Duration
	MaxDeadline     time.Duration
}

// Submit reserves an ID, verifies the uploaded bytes, then commits the frozen request.
func (a *Admission) Submit(ctx context.Context, req SubmitRequest) (*BuildRecord, FileRef, error) {
	if a.UploadTTL <= 0 {
		return nil, FileRef{}, errors.New("admission requires UploadTTL")
	}
	idBytes := make([]byte, 16)
	if _, err := rand.Read(idBytes); err != nil {
		return nil, FileRef{}, fmt.Errorf("generate build id: %w", err)
	}
	buildID := hex.EncodeToString(idBytes)

	// The upload deadline travels with the object key. Once expired, even a
	// delayed write request arriving at a restarted shard cannot publish it.
	key := uploadObjectKey(buildID, time.Now().Add(a.UploadTTL))
	charge := req.ZipBytes
	if charge < 0 {
		charge = req.ReserveBytes
		if charge <= 0 || (a.MaxUploadBytes > 0 && charge > a.MaxUploadBytes) {
			charge = a.MaxUploadBytes
		}
		if charge == 0 && a.MaxQueuedBytes == 0 {
			charge = -1
		}
		if charge <= 0 && a.MaxQueuedBytes > 0 {
			return nil, FileRef{}, errors.New("unknown upload requires a reservation ceiling")
		}
	}
	if a.MaxUploadBytes > 0 && charge > a.MaxUploadBytes {
		return nil, FileRef{}, ErrQueueInputTooLarge
	}
	// A burst can queue behind other admissions before the input body is consumed.
	reserveCtx, cancelReserve := context.WithTimeout(ctx, min(a.UploadTTL, admissionDBTimeout))
	reservation := UploadReservation{
		BuildID:         buildID,
		ObjectKey:       key,
		ReservedBytes:   charge,
		EntryScope:      a.EntryScope,
		MaxQueuedBuilds: a.MaxQueuedBuilds,
		MaxQueuedBytes:  a.MaxQueuedBytes,
		Image:           req.Image,
		Mode:            req.Mode,
		ImageType:       req.ImageType,
		Push:            req.Push,
		ExpiresIn:       a.UploadTTL,
	}
	var err error
	var existing *BuildRecord
	if req.ConversionKey != "" {
		existing, err = a.Store.reserveConversion(reserveCtx, &reservation, req.ConversionKey)
		key = reservation.ObjectKey
	} else {
		err = a.Store.ReserveUpload(reserveCtx, reservation)
	}
	cancelReserve()
	if existing != nil && err == nil {
		return existing, FileRef{StoreID: existing.FileStoreID, Key: existing.ObjectKey, Bytes: existing.FileBytes, SHA256: existing.SHA256}, nil
	}
	if err != nil {
		return nil, FileRef{}, fmt.Errorf("reserve upload: %w", err)
	}

	// Before the SQL commit is attempted there is no ambiguous success. Mark
	// malformed/aborted uploads promptly, even if the caller disconnected.
	abandon := true
	defer func() {
		if abandon {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_ = a.Store.AbandonUpload(cleanupCtx, buildID) // TTL covers a failed notification.
		}
	}()

	ref, err := a.Fleet.Put(ctx, key, req.Zip, req.ZipBytes)
	if err != nil {
		// Put removed the partial file. Leave the reservation for the reaper.
		return nil, FileRef{}, fmt.Errorf("store zip: %w", err)
	}
	if ref.Key != key || !validRemoteRef(ref) {
		return nil, FileRef{}, errors.New("unexpected stored object identity")
	}
	// The shard syncs the object and its directory before returning the digest.
	// The executor verifies the persisted bytes while reading them for Solve.
	if (req.ZipBytes >= 0 && ref.Bytes != req.ZipBytes) || (charge > 0 && ref.Bytes > charge) {
		return nil, FileRef{}, ErrQueueInputTooLarge
	}
	if req.Finalize != nil {
		if err := req.Finalize(ctx, ref, &req); err != nil {
			return nil, FileRef{}, err
		}
	}
	if req.Mode == "" {
		req.Mode = DefaultBuildMode
	}
	if req.ImageType == "" {
		req.ImageType = "nydus"
	}
	if req.TimeoutSec <= 0 {
		// Use the service deadline when the caller omits a timeout so queueing does not consume an
		// arbitrary short default.
		if a.MaxDeadline > 0 {
			req.TimeoutSec = int(a.MaxDeadline / time.Second)
		} else {
			req.TimeoutSec = 600
		}
	}
	if int64(req.TimeoutSec) > int64(time.Duration(1<<63-1)/time.Second) {
		return nil, FileRef{}, ErrBuildDeadlineTooLong
	}
	deadline := time.Duration(req.TimeoutSec) * time.Second
	if a.MaxDeadline > 0 && deadline > a.MaxDeadline {
		return nil, FileRef{}, ErrBuildDeadlineTooLong
	}

	rec, err := a.Store.CommitUpload(ctx, UploadCommit{
		SyncWaitToken: req.SyncWaitToken, SyncWaitTTL: req.SyncWaitTTL,
		KeepTTL:      &a.KeepTTL,
		BuildID:      buildID,
		StoreID:      ref.StoreID,
		Options:      req.Options,
		ActualBytes:  ref.Bytes,
		SHA256:       ref.SHA256,
		Image:        req.Image,
		RoutedTarget: req.RoutedTarget,
		Mode:         req.Mode,
		ImageType:    req.ImageType,
		Push:         req.Push,
		EntryScope:   a.EntryScope,
		Deadline:     deadline,
	})
	if err != nil {
		if errors.Is(err, errCommitUncertain) {
			// A row visible on the old primary does not prove synchronous commit.
			// Leave staging to TTL reconciliation; a committed row owns its file.
			abandon = false
			log.Printf("build %s admission commit uncertain: %v", buildID, err)
			return nil, FileRef{}, err
		}
		abandon = true
		return nil, FileRef{}, err
	}
	abandon = false
	return rec, ref, nil
}

// ReapOne claims an expired upload and deletes its key across shards before releasing the
// reservation. The file may never have been written.
func (a *Admission) ReapOne(ctx context.Context) (string, error) {
	items, err := a.Store.ReapExpiredUploads(ctx, a.EntryScope, 1)
	if err != nil {
		return "", err
	}
	if len(items) == 0 {
		return "", nil
	}
	item := items[0]
	_, err = a.Fleet.DeleteKeyContext(ctx, item.ObjectKey)
	if errors.Is(err, ErrUploadActive) {
		if expiry, ok := keyExpiry(item.ObjectKey); ok {
			return item.BuildID, a.Store.deferReap(ctx, item.BuildID, expiry)
		}
	}
	if err != nil {
		return item.BuildID, errors.Join(ErrGCObjectDeferred, err)
	}
	return item.BuildID, a.Store.AckReapedUploads(ctx, []string{item.BuildID})
}
