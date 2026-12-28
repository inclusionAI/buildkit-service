package main

import (
	"buildctl-batch/internal/livelimits"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"buildctl-batch/internal/durable"
	"github.com/labstack/echo/v4"
)

const (
	defaultDurableBodyLimit int64 = 16 << 30
	durableFormLimit        int64 = 128 << 10
	durableMaxLogTail       int64 = 16 << 20
)

type durableEntry struct {
	reads     *durable.Store
	admission *durable.Admission
	files     interface {
		OpenReaderAt(context.Context, durable.FileRef) (io.ReaderAt, error)
		Ready(context.Context) error
	}
	slots     *livelimits.Gate
	bodyLimit int64
	accepted  atomic.Uint64
}
type httpBuildOptions struct {
	Conversion    bool              `json:"conversion,omitempty"`
	SourceDigest  string            `json:"source_digest,omitempty"`
	Target        string            `json:"target,omitempty"`
	Retry         int               `json:"retry"`
	RetryInterval int               `json:"retry_interval_seconds"`
	BuildArgs     map[string]string `json:"build_args,omitempty"`
	NoCache       bool              `json:"no_cache,omitempty"`
}
type submitInputError struct {
	status int
	msg    string
}

func (e *submitInputError) Error() string { return e.msg }
func badInput(msg string) error           { return &submitInputError{http.StatusBadRequest, msg} }

func validDurableQueueLimits(builds, bytes int64) bool {
	return (builds > 0 && bytes > 0) || (builds == 0 && bytes == 0)
}

func openDurableEntry(ctx context.Context, cfg config) (*durableEntry, error) {
	if !validDurableQueueLimits(cfg.DurableMaxQueuedBuilds, cfg.DurableMaxQueuedBytes) {
		return nil, errors.New("durable queue limits must both be positive or both zero")
	}
	if cfg.DurableSyncWaitTTL < time.Second {
		return nil, errors.New("durable-sync-wait-ttl must be at least one second")
	}
	if cfg.DurableMaxBuildTime < time.Second {
		return nil, errors.New("durable-max-build-time must be at least one second")
	}
	if cfg.DurableUploadTimeout <= 0 {
		return nil, errors.New("durable-upload-timeout must be positive")
	}
	if cfg.AuthToken == "" || cfg.DurableScope == "" || cfg.DurableUploads < 1 {
		return nil, errors.New("durable entry requires authentication, scope, and positive upload concurrency")
	}
	if cfg.EnablePromotion {
		return nil, errors.New("durable entry is incompatible with local publication")
	}
	budget := int32(cfg.DurableDBMaxConns)
	if budget == 1 {
		return nil, errors.New("durable entry needs at least two database connections")
	}
	readers := max(int32(1), budget/5)
	store, files, err := openDurableServices(ctx, ctx, max(0, budget-readers))
	if err != nil {
		return nil, err
	}
	reads, err := store.OpenDedicatedPool(ctx, readers)
	if err != nil {
		store.Close()
		return nil, err
	}
	limit := cfg.InputBudget
	if limit == 0 {
		limit = defaultDurableBodyLimit
	}
	entry := &durableEntry{
		reads: reads,
		admission: &durable.Admission{
			Store: store, Fleet: files, EntryScope: cfg.DurableScope, UploadTTL: time.Hour,
			MaxQueuedBuilds: cfg.DurableMaxQueuedBuilds,
			MaxQueuedBytes:  cfg.DurableMaxQueuedBytes, MaxUploadBytes: limit, KeepTTL: cfg.KeepTTL, MaxDeadline: cfg.DurableMaxBuildTime,
		},
		files: files, slots: livelimits.New(cfg.DurableUploads), bodyLimit: limit,
	}
	if err := livelimits.Watch(ctx, func(c livelimits.Config) { entry.slots.Resize(c.Upload) }); err != nil {
		reads.Close()
		store.Close()
		return nil, err
	}
	go reapHTTPWaits(ctx, store, cfg.DurableSyncWaitTTL)
	go reapDurable(ctx, "upload", entry.admission.ReapOne)
	wake := make(chan struct{}, 1)
	go reapCommitted(ctx, wake, entry.admission.GCBatch)
	go reapDurable(ctx, "terminal", func(ctx context.Context) (string, error) {
		id, err := entry.admission.RetireOne(ctx)
		if err == nil && id != "" {
			select {
			case wake <- struct{}{}:
			default:
			}
		}
		return id, err
	})
	return entry, nil
}

func openDurableServices(ctx, lifetime context.Context, maxConns int32) (*durable.Store, *durable.RemoteFleet, error) {
	dsn := os.Getenv("BUILDCTL_DURABLE_DATABASE_URL")
	if dsn == "" {
		return nil, nil, errors.New("BUILDCTL_DURABLE_DATABASE_URL is required")
	}
	files, err := openShardFleet(lifetime)
	if err != nil {
		return nil, nil, err
	}
	store, err := durable.Open(ctx, dsn, maxConns)
	return store, files, err
}

func openShardFleet(ctx context.Context) (*durable.RemoteFleet, error) {
	if prefix := os.Getenv("BUILDKIT_SHARD_SERVICE_PREFIX"); prefix != "" {
		f := durable.NewLiveFleet(os.Getenv("BUILDCTL_DURABLE_SHARD_TOKEN"))
		err := livelimits.WatchWriters(ctx, func(shards map[string]bool, retired ...string) error {
			return f.UpdateDirectory(prefix, shards, retired...)
		})
		return f, err
	}
	var endpoints map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("BUILDCTL_DURABLE_SHARDS")), &endpoints); err != nil {
		return nil, errors.New("BUILDCTL_DURABLE_SHARDS must be a JSON object mapping shard IDs to URLs")
	}
	var writeShards []string
	if value := strings.TrimSpace(os.Getenv("BUILDCTL_DURABLE_WRITE_SHARDS")); value != "" {
		writeShards = strings.Split(value, ",")
	}
	files, err := durable.NewRemoteFleet(endpoints, os.Getenv("BUILDCTL_DURABLE_SHARD_TOKEN"), writeShards...)
	return files, err
}

// Coalesce retirements while draining. A wakeup can shorten an idle minute,
// but it cannot bypass the I/O budget between consecutive batches.
func reapCommitted(ctx context.Context, wake <-chan struct{}, batch func(context.Context) (int, error)) {
	timer := time.NewTimer(time.Minute)
	defer timer.Stop()
	idleWake := wake
	for {
		select {
		case <-ctx.Done():
			return
		case <-idleWake:
		case <-timer.C:
		}
		// A scheduled poll also services any notification already in the buffer.
		select {
		case <-wake:
		default:
		}
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		n, err := batch(attempt)
		cancel()
		if err != nil && ctx.Err() == nil {
			durableDiagnosticf("durable file cleanup: %v\n", err)
		}
		if n > 0 && (err == nil || errors.Is(err, durable.ErrGCObjectDeferred)) {
			idleWake = nil
			timer.Reset(250 * time.Millisecond)
		} else {
			idleWake = wake
			timer.Reset(time.Minute)
		}
	}
}

// A failed attempt to clean an incomplete upload must not delay terminal object GC.
func reapDurable(ctx context.Context, kind string, step func(context.Context) (string, error)) {
	timer := time.NewTimer(time.Minute)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			processed := 0
			for processed < 64 && ctx.Err() == nil {
				attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
				id, err := step(attempt)
				cancel()
				if err != nil {
					if ctx.Err() == nil {
						durableDiagnosticf("durable %s cleanup: %v\n", kind, err)
					}
					if errors.Is(err, durable.ErrGCObjectDeferred) {
						processed++
						continue
					}
					break
				}
				if id == "" {
					break
				}
				processed++
			}
			if processed == 64 {
				// Yield between full batches while expired files are accumulating.
				timer.Reset(time.Second)
			} else {
				timer.Reset(time.Minute)
			}
		}
	}
}

func (s *buildServer) durableRoutes(v1 *echo.Group) {
	v1.GET("/intake-ready", s.durableReady)
	s.durableBuildRoutes(v1)
}
func (s *buildServer) durableBuildRoutes(v1 *echo.Group) {
	v1.POST("/builds", s.durableCreate)
	v1.GET("/builds", s.durableList)
	v1.GET("/builds/:id", s.durableGet)
	v1.GET("/builds/:id/logs", s.durableLogs)
	v1.DELETE("/builds/:id", s.durableCancel)
	v1.POST("/builds/:id/cancel", s.durableCancel)
}

// intakeAdmission classifies why the entry must reject new submissions right
// now. The v1 response stays the generic 503 "daemon intake unavailable"; the
// distinguishing signal is the admission header, and draining-state errors are
// logged instead of being dropped by the boolean fold.
func (s *buildServer) intakeAdmission() (bool, string) {
	draining, err := s.draining()
	switch {
	case err != nil:
		durableDiagnosticf("durable intake draining check: %v\n", err)
		return true, "intake-state-error"
	case draining:
		return true, "draining"
	case s.durable.slots.Full():
		return true, "upload-slots"
	}
	return false, ""
}
func (s *buildServer) durableReady(c echo.Context) error {
	if blocked, reason := s.intakeAdmission(); blocked {
		c.Response().Header().Set("X-Buildkit-Admission", reason)
		c.Response().Header().Set(echo.HeaderConnection, "close")
		return durableHTTPError(c, &submitInputError{503, "daemon intake unavailable"})
	}
	ctx, cancel := context.WithTimeout(c.Request().Context(), 3*time.Second)
	defer cancel()
	if err := s.durable.admission.Store.QueueReady(ctx, s.cfg.DurableMaxQueuedBuilds, s.cfg.DurableMaxQueuedBytes); err != nil {
		return durableHTTPError(c, err)
	}
	if err := s.durable.files.Ready(ctx); err != nil {
		return durableHTTPError(c, err)
	}
	return c.JSON(200, map[string]string{"status": "ready"})
}

func (s *buildServer) durableMetrics(c echo.Context) error {
	return c.Blob(200, "text/plain; version=0.0.4", []byte(fmt.Sprintf("buildctl_durable_uploads_inflight %d\nbuildctl_durable_accepted_total %d\n", s.durable.slots.Used(), s.durable.accepted.Load())))
}
func durableBuildError(c echo.Context, err error) error {
	if errors.Is(err, durable.ErrNotFound) {
		return c.JSON(404, map[string]string{"error": "build not found"})
	}
	return durableHTTPError(c, err)
}

func durableHTTPError(c echo.Context, err error) error {
	code, msg := http.StatusServiceUnavailable, "durable build dependency unavailable"
	var input *submitInputError
	var maxBody *http.MaxBytesError
	switch {
	case errors.Is(err, durable.ErrBuildDeadlineTooLong):
		code, msg = http.StatusBadRequest, err.Error()
	case errors.Is(err, durable.ErrQueueFull):
		c.Response().Header().Set("X-Buildkit-Admission", "queue-full")
		msg = "durable build queue is full"
	case errors.Is(err, durable.ErrObjectTooLarge), errors.Is(err, durable.ErrQueueInputTooLarge):
		code, msg = http.StatusRequestEntityTooLarge, "build input exceeds the configured limit"
	case errors.As(err, &maxBody):
		code, msg = http.StatusRequestEntityTooLarge, "build input exceeds the configured limit"
	case errors.As(err, &input):
		code, msg = input.status, input.msg
	case errors.Is(err, durable.ErrNoShard), errors.Is(err, durable.ErrBudgetExhausted):
		c.Response().Header().Set("X-Buildkit-Admission", "disk-busy")
	}
	if code == http.StatusServiceUnavailable {
		c.Response().Header().Set("Retry-After", "10")
	}
	return c.JSON(code, map[string]string{"error": msg})
}

// A single multipart reader owns the request. File bytes pass directly to the file store;
// only small text fields survive across the upload, including fields following the ZIP.
type uploadRequestBody struct{ io.ReadCloser }

func (b uploadRequestBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	var deadline net.Error
	if errors.As(err, &deadline) && deadline.Timeout() {
		return n, &submitInputError{http.StatusRequestTimeout, "upload body read deadline exceeded"}
	}
	return n, err
}
func multipartError(err error) error {
	var size *http.MaxBytesError
	var input *submitInputError
	if errors.As(err, &size) || errors.As(err, &input) {
		return err
	}
	return badInput("invalid multipart body")
}

type durableForm struct {
	reader *multipart.Reader
	values map[string][]string
	bytes  int64
	count  int
}

func (f *durableForm) nextFile() (*multipart.Part, error) {
	for {
		part, err := f.reader.NextPart()
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		if err != nil {
			return nil, multipartError(err)
		}
		f.count++
		if f.count > 128 {
			return nil, &submitInputError{413, "too many multipart fields"}
		}
		if part.FileName() != "" {
			if part.FormName() != "file" {
				return nil, badInput("unexpected file field")
			}
			return part, nil
		}
		name := part.FormName()
		f.bytes += int64(len(name))
		if f.bytes > durableFormLimit {
			return nil, &submitInputError{413, "multipart fields exceed limit"}
		}
		raw, err := io.ReadAll(io.LimitReader(part, durableFormLimit-f.bytes+1))
		if err != nil {
			return nil, multipartError(err)
		}
		f.bytes += int64(len(raw))
		if f.bytes > durableFormLimit {
			return nil, &submitInputError{413, "multipart fields exceed limit"}
		}
		f.values[name] = append(f.values[name], string(raw))
	}
}
func (s *buildServer) acquireIntake(c echo.Context) error {
	d := s.durable
	if blocked, reason := s.intakeAdmission(); blocked {
		c.Response().Header().Set("X-Buildkit-Admission", reason)
		// A keep-alive connection pinned to this draining Pod would keep hitting
		// 503 until the drain window closes; close it so the client reconnects
		// to a healthy Pod instead.
		c.Response().Header().Set(echo.HeaderConnection, "close")
		return &submitInputError{503, "daemon intake unavailable"}
	}
	if !d.slots.Try() {
		c.Response().Header().Set("X-Buildkit-Admission", "upload-slots")
		c.Response().Header().Set(echo.HeaderConnection, "close")
		return &submitInputError{503, "daemon intake unavailable"}
	}
	return nil
}

func (s *buildServer) durableCreate(c echo.Context) error {
	d := s.durable
	s.submitting.Add(1)
	defer s.submitting.Add(-1)
	if err := s.acquireIntake(c); err != nil {
		return durableHTTPError(c, err)
	}
	held := true
	defer func() {
		if held {
			d.slots.Release()
		}
	}()
	r := c.Request()
	controller := http.NewResponseController(c.Response().Writer)
	if err := controller.SetReadDeadline(time.Now().Add(s.cfg.DurableUploadTimeout)); err != nil {
		return durableHTTPError(c, err)
	}
	// Errors before EOF must not drain a stalled body or leave a short deadline
	// on a reused HTTP/1 connection. Successful bodies clear it before sync wait.
	bodyComplete := false
	// net/http watches the connection for the next request after consuming a
	// small body. An aborted read deadline also cancels that connection's
	// context, so an incomplete request must not return it to the HTTP/1 pool.
	c.Response().Before(func() {
		if !bodyComplete && r.ProtoMajor == 1 {
			c.Response().Header().Set("Connection", "close")
		}
	})
	defer func() {
		if !bodyComplete {
			_ = controller.SetReadDeadline(time.Now())
			_ = r.Body.Close()
		}
	}()
	if r.ContentLength > d.bodyLimit {
		return durableHTTPError(c, &submitInputError{413, "build input exceeds the configured limit"})
	}
	r.Body = http.MaxBytesReader(c.Response(), uploadRequestBody{r.Body}, d.bodyLimit)
	reader, err := r.MultipartReader()
	if err != nil {
		return durableHTTPError(c, badInput("invalid multipart body"))
	}
	form := &durableForm{reader: reader, values: make(map[string][]string)}
	file, err := form.nextFile()
	if err != nil {
		return durableHTTPError(c, err)
	}
	if file == nil {
		return durableHTTPError(c, badInput("file is required"))
	}
	var waitToken string
	reserveBytes := r.ContentLength
	if reserveBytes < 0 {
		reserveBytes = d.bodyLimit
	}
	rec, _, err := d.admission.Submit(r.Context(), durable.SubmitRequest{Zip: file, ZipBytes: -1, ReserveBytes: reserveBytes, Finalize: func(ctx context.Context, ref durable.FileRef, req *durable.SubmitRequest) error {
		extra, err := form.nextFile()
		if err != nil {
			return err
		}
		if extra != nil {
			return badInput("duplicate file field")
		}
		// MaxBytesReader also counts any multipart epilogue and catches over-limit chunked bodies.
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			return err
		}
		if err := controller.SetReadDeadline(time.Time{}); err != nil {
			return err
		}
		bodyComplete = true
		r.MultipartForm = &multipart.Form{Value: form.values}
		value := func(name string) string {
			if values := c.QueryParams()[name]; len(values) > 0 {
				return values[0]
			}
			if values := form.values[name]; len(values) > 0 {
				return values[0]
			}
			return ""
		}
		req.ImageType, err = parseImageType(firstNonEmpty(value("image_type"), value("compression")))
		if err != nil {
			return badInput(err.Error())
		}
		req.Push, err = parseOptionalBool(value("push"), "push", true)
		if err != nil {
			return badInput(err.Error())
		}
		if req.Push && s.cfg.Executor.repository == "" {
			return badInput("push is disabled for this build service")
		}
		// Routing-enabled modes are accepted: the executor derives the same v1
		// source-context digest from the extracted tree and pins the target
		// before any Solve (routeBuild); the entry never extracts the archive.
		mode, cfg, err := s.modes.resolve(value("mode"))
		if err != nil {
			return badInput(err.Error())
		}
		req.Mode = mode
		opts := httpBuildOptions{Target: strings.TrimSpace(value("target")), BuildArgs: parseBuildArgs(r), NoCache: queryBool(value("no_cache"))}
		opts.Retry, err = parseOptionalNonNegativeInt(value("retry"), "retry", defaultBuildRetry)
		if err != nil {
			return badInput(err.Error())
		}
		opts.RetryInterval, err = parseOptionalNonNegativeInt(value("retry-interval"), "retry-interval", int(defaultRetryInterval/time.Second))
		if err != nil {
			return badInput(err.Error())
		}
		req.TimeoutSec, err = parseOptionalPositiveInt(value("timeout_seconds"))
		if err != nil || int64(req.TimeoutSec) > int64((1<<63-1)/int64(time.Second)) {
			return badInput("timeout_seconds must be a positive integer within the supported duration")
		}
		req.Options, err = json.Marshal(opts)
		if err != nil {
			return err
		}
		if queryBool(value("sync")) {
			waitToken, err = newTaskID()
			if err != nil {
				return err
			}
			req.SyncWaitToken = waitToken
			req.SyncWaitTTL = s.cfg.DurableSyncWaitTTL
		}
		at, err := d.files.OpenReaderAt(ctx, ref)
		if err != nil {
			return err
		}
		req.Image, err = inspectDurableArchive(at, ref.Bytes, value("image"), d.bodyLimit)
		if err != nil {
			return err
		}
		if cfg.RoutingEnabled && req.Push && !s.router.allowsPublish(req.Image, s.cfg.Executor.repository) {
			return badInput("publication policy must allow the image on every routing target")
		}
		if !cfg.RoutingEnabled {
			req.RoutedTarget = req.Image
		}
		return nil
	}})
	if err != nil {
		return durableHTTPError(c, err)
	}
	d.accepted.Add(1)
	d.slots.Release()
	held = false
	if waitToken != "" {
		return s.durableWait(c, rec.ID, waitToken)
	}
	return c.JSON(http.StatusAccepted, durableView(rec))
}
func durableView(rec *durable.BuildRecord) buildTaskView {
	opts := httpBuildOptions{Retry: defaultBuildRetry, RetryInterval: int(defaultRetryInterval / time.Second)}
	_ = json.Unmarshal(rec.Options, &opts)
	// Redacted diagnostics cannot be reclassified reliably. Older records
	// without structured metadata retain the original classification rules.
	var failure buildFailureInfo
	if rec.FailureInfo != nil {
		failure = *rec.FailureInfo
	} else if rec.Error != "" {
		switch rec.Error {
		case "oci export: " + durable.ExportRegistryInternal, "nydus export: " + durable.ExportRegistryInternal:
			failure = buildFailureInfo{Code: "acr_http_500", Phase: "push", RegistryError: true}
		case "oci export: " + durable.ExportRegistryTimeout, "nydus export: " + durable.ExportRegistryTimeout:
			failure = buildFailureInfo{Code: "acr_http_504", Phase: "push", RegistryError: true}
		case "oci export: " + durable.ExportRegistryGateway, "nydus export: " + durable.ExportRegistryGateway:
			failure = buildFailureInfo{Code: "acr_http_502", Phase: "push", RegistryError: true}
		default:
			failure = classifyBuildFailure(rec.Error)
		}
	}
	return buildTaskView{ID: rec.ID, Status: rec.State, Image: rec.Image, Mode: rec.Mode, RoutedTarget: rec.RoutedTarget, ImageType: rec.ImageType, Push: rec.Push, BuildkitAddr: rec.WorkerAddr, NodeIP: rec.NodeIP, Target: opts.Target, Retry: opts.Retry, RetryIntervalSeconds: opts.RetryInterval, CreatedAt: rec.CreatedAt, StartedAt: rec.StartedAt, FinishedAt: rec.FinishedAt, Error: rec.Error, ErrorCode: failure.Code, ErrorPhase: failure.Phase, RegistryError: failure.RegistryError}
}
func (s *buildServer) durableWait(c echo.Context, id, token string) error {
	ctx := c.Request().Context()
	store := s.durable.admission.Store
	scope := s.durable.admission.EntryScope
	complete := false
	defer func() {
		if complete {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := store.CloseHTTPWait(cleanup, id, token); err != nil {
			durableDiagnosticf("release synchronous wait: %v\n", err)
		}
	}()
	poll := time.NewTicker(250 * time.Millisecond)
	renew := time.NewTicker(s.cfg.DurableSyncWaitTTL / 3)
	defer poll.Stop()
	defer renew.Stop()
	// Reads and renewals may use different pools. Neither proves that the
	// other is healthy. On a lost lease, check for concurrent completion once.
	lastRenew, lastRead := time.Now(), time.Now()
	ttl := s.cfg.DurableSyncWaitTTL
	for {
		lost := false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-renew.C:
			leaseCtx, cancel := context.WithTimeout(ctx, min(s.cfg.DurableSyncWaitTTL/3, 3*time.Second))
			ok, err := store.RenewHTTPWait(leaseCtx, id, token, s.cfg.DurableSyncWaitTTL)
			cancel()
			if err == nil && ok {
				lastRenew = time.Now()
				continue
			}
			if err != nil && time.Since(lastRenew) <= ttl/2 {
				continue
			}
			lost = true
		case <-poll.C:
		}
		readCtx, cancel := context.WithTimeout(ctx, min(ttl/3, 3*time.Second))
		rec, err := s.durable.reads.GetHTTPWaitBuild(readCtx, scope, id, token)
		cancel()
		if err == nil && rec.FinishedAt != nil {
			complete = true
			return c.JSON(200, durableView(rec))
		}
		if lost {
			return durableHTTPError(c, errors.New("synchronous wait lease unavailable"))
		}
		if err == nil {
			lastRead = time.Now()
		} else if time.Since(lastRead) > ttl/2 {
			return durableBuildError(c, err)
		}
	}
}

func reapHTTPWaits(ctx context.Context, store *durable.Store, ttl time.Duration) {
	tick := time.NewTicker(min(5*time.Second, ttl/3))
	defer tick.Stop()
	for {
		for i := 0; i < 4; i++ {
			attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
			n, err := store.ExpireHTTPWaits(attempt, 256)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					durableDiagnosticf("reap synchronous waits: %v\n", err)
				}
				break
			}
			if n < 256 {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (s *buildServer) durableGet(c echo.Context) error {
	rec, err := s.durable.reads.GetBuild(c.Request().Context(), s.durable.admission.EntryScope, c.Param("id"))
	if err != nil {
		return durableBuildError(c, err)
	}
	return c.JSON(200, durableView(rec))
}
func (s *buildServer) durableCancel(c echo.Context) error {
	rec, err := s.durable.admission.Store.RequestCancel(c.Request().Context(), s.durable.admission.EntryScope, c.Param("id"))
	if err != nil {
		return durableBuildError(c, err)
	}
	return c.JSON(202, durableView(rec))
}
func (s *buildServer) durableList(c echo.Context) error {
	w := c.Response()
	w.Header().Set("Content-Type", "application/json")
	store := s.durable.reads
	scope := s.durable.admission.EntryScope
	// Pages are fully materialized server-side and the PostgreSQL connection is
	// released between them: a slow client's response write speed must not pin
	// a pooled connection for the whole list (the E4 entry write outage).
	// The response keeps v1's unbounded JSON array semantics.
	end, err := store.ListBuildEnd(c.Request().Context(), scope)
	if err != nil {
		return durableHTTPError(c, err)
	}
	var after durable.BuildCursor
	first := true
	for {
		page, err := store.ListBuildPage(c.Request().Context(), scope, after, end, 500)
		if err != nil {
			if !w.Committed {
				return durableHTTPError(c, err)
			}
			return err
		}
		for _, rec := range page {
			separator := ","
			if first {
				separator = "["
				first = false
			}
			if _, err := io.WriteString(w, separator); err != nil {
				return err
			}
			if err := json.NewEncoder(w).Encode(durableView(rec)); err != nil {
				return err
			}
		}
		if len(page) < 500 {
			break
		}
		last := page[len(page)-1]
		after = durable.BuildCursor{Created: last.CreatedAt, ID: last.ID}
	}
	if first {
		_, err = io.WriteString(w, "[]\n")
	} else {
		_, err = io.WriteString(w, "]\n")
	}
	return err
}
func (s *buildServer) durableLogs(c echo.Context) error {
	ctx, id := c.Request().Context(), c.Param("id")
	d := s.durable
	status, err := d.reads.HTTPLogStatus(ctx, d.admission.EntryScope, id)
	if err != nil {
		return durableBuildError(c, err)
	}
	limit := min(s.cfg.MaxLogBytes, int64(durableMaxLogTail))
	if raw := strings.TrimSpace(c.QueryParam("tail_bytes")); raw != "" {
		var err error
		limit, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || limit <= 0 {
			return durableHTTPError(c, badInput("tail_bytes must be a positive integer"))
		}
	}
	if limit > min(s.cfg.MaxLogBytes, int64(durableMaxLogTail)) {
		return durableHTTPError(c, badInput("tail_bytes exceeds configured limit"))
	}
	parts, total, err := d.reads.HTTPLogTail(ctx, d.admission.EntryScope, id, limit)
	if err != nil {
		return durableHTTPError(c, err)
	}
	w := c.Response()
	w.Header().Set("X-Buildkit-Log-Status", status)
	if total == 0 {
		return c.String(200, "")
	}
	left := total
	for _, ref := range parts[:len(parts)-1] {
		left -= ref.Bytes
	}
	for i := len(parts) - 1; i >= 0; i-- {
		ref := parts[i]
		n := ref.Bytes
		if i == len(parts)-1 {
			n = left
		}
		at, err := d.files.OpenReaderAt(ctx, ref)
		if err != nil {
			if !w.Committed {
				return durableHTTPError(c, err)
			}
			return err
		}
		if !w.Committed {
			w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
			w.Header().Set("Content-Length", strconv.FormatInt(total, 10))
		}
		if _, err = io.CopyN(w, io.NewSectionReader(at, ref.Bytes-n, n), n); err != nil {
			if !w.Committed {
				w.Header().Del("Content-Length")
				return durableHTTPError(c, err)
			}
			return err
		}
	}
	return nil
}
