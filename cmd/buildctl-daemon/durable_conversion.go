package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"buildctl-batch/internal/durable"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	"github.com/labstack/echo/v4"
)

// Keep the ordinary upload receipt, recovery and GC paths. The marker contains
// no executable instructions: an older executor cannot push an unchecked FROM.
// Only the executor can materialize the Dockerfile after registry validation.
func conversionArchive(image string) (*bytes.Buffer, error) {
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	f, err := w.CreateHeader(&zip.FileHeader{Name: "Dockerfile", Method: zip.Store})
	if err != nil {
		return nil, err
	}
	if _, err = io.WriteString(f, "# Native conversion requires a compatible executor: "+image+"\n"); err != nil {
		return nil, err
	}
	if err = w.Close(); err != nil {
		return nil, err
	}
	return &buf, nil
}

func (s *buildServer) durableConversion(c echo.Context) error {
	s.submitting.Add(1)
	defer s.submitting.Add(-1)
	if err := s.acquireIntake(c); err != nil {
		return durableHTTPError(c, err)
	}
	d := s.durable
	defer d.slots.Release()
	image, err := s.parseConversion(c)
	if err != nil {
		return durableHTTPError(c, err)
	}
	if s.cfg.Executor.repository == "" {
		return durableHTTPError(c, badInput("push is disabled for this build service"))
	}
	if _, _, err := s.cfg.Executor.conversionRefs(image, "durable-check"); err != nil {
		return c.JSON(http.StatusForbidden, map[string]string{"error": "conversion destination not allowed"})
	}
	mode, cfg, err := s.modes.resolve("")
	if err != nil || cfg.RoutingEnabled {
		return durableHTTPError(c, &submitInputError{http.StatusServiceUnavailable, "conversions require an unrouted default mode"})
	}
	// Deduplicate registry aliases only after checking the requested name.
	host, path, _ := strings.Cut(image, "/")
	if registryUsesPlainHTTP(host) {
		host = strings.TrimSuffix(host, ":80")
	} else {
		host = strings.TrimSuffix(host, ":443")
	}
	api, err := docker.DefaultHost(host)
	if err != nil {
		return durableHTTPError(c, err)
	}
	archive, err := conversionArchive(image)
	if err != nil {
		return durableHTTPError(c, err)
	}
	options, err := json.Marshal(httpBuildOptions{Conversion: true, Retry: defaultBuildRetry, RetryInterval: int(defaultRetryInterval / time.Second)})
	if err != nil {
		return durableHTTPError(c, err)
	}
	// This is a tiny server-generated input. A crashed entry must not
	// reserve its tag for the normal (potentially hour-long) ZIP upload TTL.
	admission := *d.admission
	admission.UploadTTL = min(admission.UploadTTL, 30*time.Second)
	rec, _, err := admission.Submit(c.Request().Context(), durable.SubmitRequest{
		ConversionKey: api + "/" + path, Image: image, RoutedTarget: image, Mode: mode, ImageType: imageTypeNydus, Push: true,
		Zip: archive, ZipBytes: int64(archive.Len()), Options: options,
	})
	if errors.Is(err, durable.ErrConversionActive) {
		d.accepted.Add(1)
		return c.JSON(http.StatusAccepted, map[string]bool{"accepted": true})
	}
	if err != nil {
		return durableHTTPError(c, err)
	}
	d.accepted.Add(1)
	return c.JSON(http.StatusAccepted, durableView(rec))
}

func (x *buildExecutor) prepareConversion(ctx context.Context, l *durable.ExecutionLease, input *executorInput, pinned string, logs io.Writer) *executionResult {
	image := l.Build.Image
	var err error
	if pinned == "" {
		pinned, err = x.publication.conversionSource(ctx, image)
		if err == nil && pinned != "" {
			if err = x.store.PinConversionSource(ctx, l, pinned); err != nil {
				// The database commit may be ambiguous. Recovery reads the saved digest.
				return &executionResult{err: err}
			}
		}
	} else {
		// A previous Solve may have published the destination but lost its receipt.
		var exists bool
		exists, err = x.publication.conversionDestinationExists(ctx, conversionTarget(image))
		if exists {
			pinned = ""
		}
	}
	if err != nil {
		return &executionResult{outcome: durable.ExecutionFailed, err: err}
	}
	if pinned == "" {
		_, _ = io.WriteString(logs, "skip conversion: Nydus destination already exists\n")
		return &executionResult{outcome: durable.ExecutionConversionSkipped}
	}
	base, err := writeConversionDockerfile(input.contextDir, image, pinned)
	if err != nil {
		return &executionResult{outcome: durable.ExecutionFailed, err: err}
	}
	input.sourceKey = "buildctl-native-conversion-v2:" + base
	return nil
}
