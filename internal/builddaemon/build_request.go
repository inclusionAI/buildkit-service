package builddaemon

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/inclusionAI/buildkit-service/pkg/dockerfilepreprocess"
	"github.com/inclusionAI/buildkit-service/pkg/telemetry"
	"github.com/labstack/echo/v4"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (s *buildServer) handleCreateBuild(c echo.Context) error {
	return s.admitBuild(c, "")
}

// Only conversions provide a source image instead of uploading a build context.
func (s *buildServer) admitBuild(c echo.Context, source string) error {
	_, admissionSpan := otel.Tracer(telemetry.Scope).Start(c.Request().Context(), "build.admission_wait")
	s.admissionMu.Lock()
	admissionSpan.End()
	admissionLocked := true
	defer func() {
		if admissionLocked {
			s.admissionMu.Unlock()
		}
	}()
	if source != "" {
		if task := s.store.pendingConversion(source); task != nil {
			return c.JSON(http.StatusAccepted, viewTask(task))
		}
	}
	maxRetainedTasks := s.cfg.MaxRetainedTasks
	if maxRetainedTasks <= 0 {
		maxRetainedTasks = defaultMaxRetainedTasks
	}
	if s.store.len() >= maxRetainedTasks {
		return c.JSON(http.StatusTooManyRequests, map[string]string{"error": "maximum retained task count reached"})
	}
	maxWorkDirBytes := s.cfg.MaxWorkDirBytes
	if maxWorkDirBytes <= 0 {
		maxWorkDirBytes = defaultMaxWorkDirBytes
	}
	workDirBytes, err := directorySize(s.cfg.WorkDir)
	if err != nil {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	remainingWorkDirBytes := maxWorkDirBytes - workDirBytes
	if remainingWorkDirBytes <= 0 {
		return c.JSON(http.StatusInsufficientStorage, map[string]string{"error": "work directory byte budget exhausted"})
	}
	if source != "" {
		return s.submitConversion(c, source)
	}
	maxRequestBytes := s.cfg.MaxRequestBytes
	if maxRequestBytes <= 0 {
		maxRequestBytes = defaultMaxRequestBytes
	}
	if remainingWorkDirBytes < maxRequestBytes {
		maxRequestBytes = remainingWorkDirBytes
	}
	uploadReadTimeout := s.cfg.UploadReadTimeout
	if uploadReadTimeout <= 0 {
		uploadReadTimeout = defaultUploadReadTimeout
	}
	controller := http.NewResponseController(c.Response().Writer)
	deadlineSet := controller.SetReadDeadline(time.Now().Add(uploadReadTimeout)) == nil
	c.Request().Body = http.MaxBytesReader(c.Response().Writer, c.Request().Body, maxRequestBytes)
	_, uploadSpan := otel.Tracer(telemetry.Scope).Start(c.Request().Context(), "build.upload")
	parseErr := c.Request().ParseMultipartForm(32 << 20)
	uploadSpan.End()
	if deadlineSet {
		_ = controller.SetReadDeadline(time.Time{})
	}
	if c.Request().MultipartForm != nil {
		defer c.Request().MultipartForm.RemoveAll()
	}
	if parseErr != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(parseErr, &maxBytesErr) {
			return c.JSON(http.StatusRequestEntityTooLarge, map[string]string{"error": "build request exceeds max-request-bytes"})
		}
		return c.JSON(http.StatusBadRequest, map[string]string{"error": "invalid multipart build request"})
	}
	imageType, err := parseImageType(firstNonEmpty(c.FormValue("image_type"), c.FormValue("compression")))
	if err != nil {
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
	mode, modeCfg, err := s.modes.resolve(c.FormValue("mode"))
	if err != nil {
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}

	upload, err := c.FormFile("file")
	if err != nil {
		return c.JSON(http.StatusBadRequest, map[string]string{"error": "file is required"})
	}

	id, err := newTaskID()
	if err != nil {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	taskDir := filepath.Join(s.cfg.WorkDir, id)
	contextParentDir := filepath.Join(taskDir, "context")
	if err := os.MkdirAll(contextParentDir, 0o755); err != nil {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}

	zipPath := filepath.Join(taskDir, "source.zip")
	if err := saveUploadedFile(upload, zipPath, maxRequestBytes); err != nil {
		_ = os.RemoveAll(taskDir)
		if errors.Is(err, errArchiveLimit) {
			return c.JSON(http.StatusRequestEntityTooLarge, map[string]string{"error": err.Error()})
		}
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	zipInfo, err := os.Stat(zipPath)
	if err != nil {
		_ = os.RemoveAll(taskDir)
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	remainingWorkDirBytes -= zipInfo.Size()
	if remainingWorkDirBytes <= 0 {
		_ = os.RemoveAll(taskDir)
		return c.JSON(http.StatusInsufficientStorage, map[string]string{"error": "work directory byte budget exhausted"})
	}
	maxExtractedBytes := s.cfg.MaxExtractedBytes
	if maxExtractedBytes <= 0 {
		maxExtractedBytes = defaultMaxExtractedBytes
	}
	if remainingWorkDirBytes < maxExtractedBytes {
		maxExtractedBytes = remainingWorkDirBytes
	}
	maxArchiveFiles := s.cfg.MaxArchiveFiles
	if maxArchiveFiles <= 0 {
		maxArchiveFiles = defaultMaxArchiveFiles
	}
	_, extractSpan := otel.Tracer(telemetry.Scope).Start(c.Request().Context(), "context.extract")
	extractErr := extractZip(zipPath, contextParentDir, maxExtractedBytes, maxArchiveFiles)
	extractSpan.End()
	if err := extractErr; err != nil {
		_ = os.RemoveAll(taskDir)
		if errors.Is(err, errArchiveLimit) {
			return c.JSON(http.StatusRequestEntityTooLarge, map[string]string{"error": err.Error()})
		}
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
	contextDir, err := findBuildContext(contextParentDir)
	if err != nil {
		_ = os.RemoveAll(taskDir)
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
	hashStartedAt := time.Now()
	fmt.Fprintf(os.Stderr, "buildctl-daemon: hashing source context for task %s at %s\n", id, contextDir)
	_, hashSpan := otel.Tracer(telemetry.Scope).Start(c.Request().Context(), "context.hash")
	scheduleKey, err := sourceContextContentHash(contextDir)
	hashSpan.End()
	if err != nil {
		_ = os.RemoveAll(taskDir)
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
	fmt.Fprintf(os.Stderr, "buildctl-daemon: source context hash for task %s done in %s key=%s\n", id, time.Since(hashStartedAt).Round(100*time.Millisecond), shortScheduleKey(scheduleKey))
	_, preprocessSpan := otel.Tracer(telemetry.Scope).Start(c.Request().Context(), "dockerfile.preprocess")
	_, preprocessErr := dockerfilepreprocess.PreprocessDockerfile(filepath.Join(contextDir, "Dockerfile"))
	preprocessSpan.End()
	if err := preprocessErr; err != nil {
		_ = os.RemoveAll(taskDir)
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
	image, err := resolveBuildImage(contextDir, c.FormValue("image"))
	if err != nil {
		_ = os.RemoveAll(taskDir)
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
	routedTarget := image
	routingDigest := strings.TrimPrefix(scheduleKey, "source:")
	if modeCfg.RoutingEnabled {
		if s.router == nil {
			_ = os.RemoveAll(taskDir)
			return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": "registry routing is not configured"})
		}
		routedTarget, err = s.router.Route(image, routingDigest)
		if err != nil {
			_ = os.RemoveAll(taskDir)
			return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
		}
	}
	syncBuild := queryBool(firstNonEmpty(c.FormValue("sync"), c.QueryParam("sync")))
	buildParentCtx := trace.ContextWithSpan(context.Background(), trace.SpanFromContext(c.Request().Context()))
	if syncBuild {
		buildParentCtx = c.Request().Context()
	}
	buildCtx, cancel := context.WithCancel(buildParentCtx)
	if timeout, err := parseOptionalPositiveInt(c.FormValue("timeout_seconds")); err != nil {
		cancel()
		_ = os.RemoveAll(taskDir)
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	} else if timeout > 0 {
		cancel()
		buildCtx, cancel = context.WithTimeout(buildParentCtx, time.Duration(timeout)*time.Second)
	}
	retry, err := parseOptionalNonNegativeInt(firstNonEmpty(c.FormValue("retry"), c.QueryParam("retry")), "retry", defaultBuildRetry)
	if err != nil {
		cancel()
		_ = os.RemoveAll(taskDir)
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
	retryIntervalSeconds, err := parseOptionalNonNegativeInt(firstNonEmpty(c.FormValue("retry-interval"), c.QueryParam("retry-interval")), "retry-interval", int(defaultRetryInterval/time.Second))
	if err != nil {
		cancel()
		_ = os.RemoveAll(taskDir)
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	}

	done := make(chan struct{})
	task := &buildTask{
		ID:            id,
		Image:         image,
		Mode:          mode,
		RoutedTarget:  routedTarget,
		ImageType:     imageType,
		Target:        strings.TrimSpace(c.FormValue("target")),
		WorkDir:       taskDir,
		contextDir:    contextDir,
		scheduleKey:   scheduleKey,
		routingDigest: routingDigest,
		noCache:       queryBool(c.FormValue("no_cache")),
		retry:         retry,
		retryInterval: time.Duration(retryIntervalSeconds) * time.Second,
		buildArgs:     parseBuildArgs(c.Request()),
		ctx:           buildCtx,
		cancel:        cancel,
		done:          done,
	}
	if err := s.enqueueBuild(task); err != nil {
		return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	}
	s.admissionMu.Unlock()
	admissionLocked = false
	if syncBuild {
		return s.handleSyncBuild(c, task.ID, done)
	}

	snapshot, _ := s.store.get(task.ID)
	return c.JSON(http.StatusAccepted, viewTask(snapshot))
}

func (s *buildServer) enqueueBuild(task *buildTask) error {
	task.ctx, task.span = otel.Tracer(telemetry.Scope).Start(task.ctx, "build", trace.WithAttributes(attribute.String("build.id", task.ID), attribute.String("build.mode", task.Mode), attribute.String("build.image_type", task.ImageType)))
	_, task.queueSpan = otel.Tracer(telemetry.Scope).Start(task.ctx, "build.queue")
	if sc := task.span.SpanContext(); sc.IsValid() {
		task.TraceID = sc.TraceID().String()
	}
	task.Status = buildStatusQueued
	task.CreatedAt = time.Now()
	task.queuedAt = task.CreatedAt
	task.LogPath = filepath.Join(task.WorkDir, "build.log")
	s.store.add(task)
	telemetry.Event(task.ctx, "build_queued", "build_id", task.ID, "mode", task.Mode, "image_type", task.ImageType)
	if s.scheduler == nil {
		go s.runBuildTask(task.ID)
	} else if err := s.scheduler.enqueue(task.Mode, task.ID); err != nil {
		task.cancel()
		s.finishTask(task.ID, buildStatusCanceled, nil, context.Canceled)
		close(task.done)
		s.cleanupTask(task.ID)
		return err
	}
	return nil
}

func parseBuildArgs(req *http.Request) map[string]string {
	if req.MultipartForm == nil {
		return nil
	}
	args := make(map[string]string)
	for key, values := range req.MultipartForm.Value {
		if len(values) == 0 {
			continue
		}
		var name string
		switch {
		case strings.HasPrefix(key, "build_arg."):
			name = strings.TrimPrefix(key, "build_arg.")
		case strings.HasPrefix(key, "build_arg:"):
			name = strings.TrimPrefix(key, "build_arg:")
		default:
			continue
		}
		name = strings.TrimSpace(name)
		if name != "" {
			args[name] = values[0]
		}
	}
	if len(args) == 0 {
		return nil
	}
	return args
}

func queryBool(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "t", "true", "y", "yes", "on":
		return true
	default:
		return false
	}
}

func parseOptionalPositiveInt(raw string) (int, error) {
	if strings.TrimSpace(raw) == "" {
		return 0, nil
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("timeout_seconds must be a positive integer")
	}
	return parsed, nil
}

func parseOptionalNonNegativeInt(raw, name string, def int) (int, error) {
	if strings.TrimSpace(raw) == "" {
		return def, nil
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", name)
	}
	return parsed, nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
