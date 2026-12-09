package builddaemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/inclusionAI/buildkit-service/internal/durable"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/distribution/reference"
	dockerconfig "github.com/docker/cli/cli/config"
	buildkit "github.com/moby/buildkit/client"
	"github.com/moby/buildkit/session"
	"github.com/moby/buildkit/session/auth/authprovider"
	digest "github.com/opencontainers/go-digest"
	"go.opentelemetry.io/otel"
)

const (
	nydusV3TargetSuffix    = "_nydus_v3"
	imageTypeNydus         = "nydus"
	imageTypeOCI           = "oci"
	imageTypeBoth          = "both"
	exporterImageDigestKey = "containerimage.digest"
	buildkitDockerFrontend = "dockerfile.v0"
)

type buildRunner interface {
	Build(ctx context.Context, req buildRunRequest, log io.Writer) (map[string]string, error)
	Close() error
}

type buildRunRequest struct {
	OnWorkerProgress    func()
	SolveRef, SourceKey string
	Push                bool
	ContextDir          string
	BuildkitAddr        string
	Image               string
	Format              string
	Target              string
	NoCache             bool
	BuildArgs           map[string]string
}

func isRetryableBuildkitAddrError(err error, buildkitAddr string) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"connect: no route to host",
		"connect: connection refused",
		"failed to dial",
		"i/o timeout",
	} {
		if strings.Contains(msg, needle) {
			return errorMentionsBuildkitAddr(msg, buildkitAddr)
		}
	}
	for _, needle := range []string{
		"connection reset by peer",
		"connection error",
		"error reading server preface",
		"transport is closing",
		"unavailable",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func isDeterministicBuildError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"did not complete successfully: exit code:",
		"dockerfile parse error",
		"failed to parse dockerfile",
		"syntax error",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func errorMentionsBuildkitAddr(msg, buildkitAddr string) bool {
	addr := strings.ToLower(strings.TrimSpace(buildkitAddr))
	if addr == "" {
		return false
	}
	hostPort := strings.TrimPrefix(strings.TrimPrefix(addr, "tcp://"), "http://")
	hostPort = strings.TrimPrefix(hostPort, "https://")
	hostPort = strings.Trim(hostPort, "/")
	if hostPort == "" {
		return false
	}
	return strings.Contains(msg, hostPort)
}

type buildStep struct {
	SourceKey  string
	Image      string
	Format     string
	BaseImage  string
	ContextDir string
}

func buildStepsForImageType(image, imageType string) []buildStep {
	switch imageType {
	case imageTypeOCI:
		return []buildStep{{Image: stripNydusV3Suffix(image), Format: imageTypeOCI}}
	case imageTypeBoth:
		ociImage := stripNydusV3Suffix(image)
		return []buildStep{
			{Image: ociImage, Format: imageTypeOCI},
			{Image: ensureNydusV3Suffix(ociImage), Format: imageTypeNydus, BaseImage: ociImage},
		}
	default:
		return []buildStep{{Image: ensureNydusV3Suffix(image), Format: imageTypeNydus}}
	}
}

func createNydusFromOCIContext(workDir, image string, exporter map[string]string) (string, string, error) {
	digestValue := strings.TrimSpace(exporter[exporterImageDigestKey])
	if digestValue == "" {
		return "", "", fmt.Errorf("OCI build did not return %s", exporterImageDigestKey)
	}
	parsedDigest, err := digest.Parse(digestValue)
	if err != nil {
		return "", "", fmt.Errorf("parse OCI image digest %q: %w", digestValue, err)
	}
	named, err := reference.ParseNormalizedNamed(strings.TrimSpace(image))
	if err != nil {
		return "", "", fmt.Errorf("parse OCI image reference %q: %w", image, err)
	}
	canonical, err := reference.WithDigest(named, parsedDigest)
	if err != nil {
		return "", "", fmt.Errorf("pin OCI image reference %q: %w", image, err)
	}

	baseImage := reference.FamiliarString(canonical)
	contextDir := filepath.Join(workDir, "nydus-from-oci")
	if err := os.MkdirAll(contextDir, 0o755); err != nil {
		return "", "", fmt.Errorf("create nydus conversion context: %w", err)
	}
	dockerfile := []byte("FROM " + baseImage + "\n")
	if err := os.WriteFile(filepath.Join(contextDir, "Dockerfile"), dockerfile, 0o644); err != nil {
		return "", "", fmt.Errorf("write nydus conversion Dockerfile: %w", err)
	}
	return contextDir, baseImage, nil
}

func parseImageType(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", imageTypeNydus:
		return imageTypeNydus, nil
	case imageTypeOCI, "gzip":
		return imageTypeOCI, nil
	case imageTypeBoth:
		return imageTypeBoth, nil
	default:
		return "", fmt.Errorf("image_type must be one of nydus, oci, both")
	}
}

func outputAttrs(image, format string) map[string]string {
	attrs := map[string]string{
		"name":              image,
		"push":              "true",
		"force-compression": "true",
		"oci-mediatypes":    "true",
	}
	if format == imageTypeOCI {
		attrs["compression"] = "gzip"
	} else {
		attrs["compression"] = "nydus"
		attrs["fs-version"] = "5"
	}
	return attrs
}

func frontendAttrs(target string, noCache bool, buildArgs map[string]string) map[string]string {
	attrs := make(map[string]string, len(buildArgs)+2)
	if strings.TrimSpace(target) != "" {
		attrs["target"] = strings.TrimSpace(target)
	}
	if noCache {
		attrs["no-cache"] = ""
	}
	for k, v := range buildArgs {
		attrs["build-arg:"+k] = v
	}
	return attrs
}

func hasNydusV3Suffix(target string) bool {
	return strings.HasSuffix(strings.TrimSpace(target), nydusV3TargetSuffix)
}

func ensureNydusV3Suffix(target string) string {
	trimmed := strings.TrimSpace(target)
	if trimmed == "" || hasNydusV3Suffix(trimmed) {
		return trimmed
	}
	return trimmed + nydusV3TargetSuffix
}

func stripNydusV3Suffix(target string) string {
	return strings.TrimSuffix(strings.TrimSpace(target), nydusV3TargetSuffix)
}

type realBuildRunner struct {
	tls     TLSConfig
	clients map[string]*buildkit.Client
	mu      sync.Mutex
}

func newRealBuildRunner(tls TLSConfig) (*realBuildRunner, error) {
	resolved, err := resolveTLSConfig(tls)
	if err != nil {
		return nil, err
	}
	return &realBuildRunner{tls: resolved, clients: make(map[string]*buildkit.Client)}, nil
}

func (r *realBuildRunner) Build(ctx context.Context, req buildRunRequest, log io.Writer) (map[string]string, error) {
	client, err := r.getClient(ctx, req)
	if err != nil {
		return nil, err
	}
	dockerConfig, err := dockerconfig.Load("")
	if err != nil {
		return nil, fmt.Errorf("load docker config: %w", err)
	}
	statusCh := make(chan *buildkit.SolveStatus)
	done := make(chan string, 1)
	go func() {
		done <- writeSolveStatus(log, statusCh, req.OnWorkerProgress)
	}()

	attrs := outputAttrs(req.Image, req.Format)
	if req.SolveRef != "" {
		attrs["push"] = strconv.FormatBool(req.Push)
	}
	resp, err := client.Solve(ctx, nil, buildkit.SolveOpt{
		Ref:       req.SolveRef,
		SharedKey: req.SourceKey,
		Exports: []buildkit.ExportEntry{{
			Type:  buildkit.ExporterImage,
			Attrs: attrs,
		}},
		LocalDirs:     map[string]string{"context": req.ContextDir, "dockerfile": req.ContextDir},
		Frontend:      buildkitDockerFrontend,
		FrontendAttrs: frontendAttrs(req.Target, req.NoCache, req.BuildArgs),
		Session:       []session.Attachable{authprovider.NewDockerAuthProvider(authprovider.DockerAuthProviderConfig{ConfigFile: dockerConfig})},
	}, statusCh)
	exportFailure := <-done
	if err != nil {
		if exportFailure != "" && req.Push && req.SolveRef != "" && ctx.Err() == nil {
			// BuildKit may report only a closed pipe in the terminal export vertex
			// while the Solve RPC retains the registry HTTP status.
			if exportFailure == durable.ExportFailed && registryBadGatewayStatus.MatchString(err.Error()) {
				exportFailure = durable.ExportRegistryGateway
			}
			return nil, &workerExportFailure{err, exportFailure}
		}
		return nil, err
	}
	return resp.ExporterResponse, nil
}

func (r *realBuildRunner) getClient(ctx context.Context, req buildRunRequest) (*buildkit.Client, error) {
	addr := strings.TrimSpace(req.BuildkitAddr)
	if addr == "" {
		return nil, errors.New("internal error: buildkit address was not set")
	}
	return r.clientForAddr(ctx, addr)
}

func (r *realBuildRunner) clientForAddr(ctx context.Context, addr string) (*buildkit.Client, error) {
	r.mu.Lock()
	if c, ok := r.clients[addr]; ok {
		r.mu.Unlock()
		return c, nil
	}
	r.mu.Unlock()

	var opts []buildkit.ClientOpt
	if r.tls.CACert != "" || r.tls.Cert != "" || r.tls.Key != "" {
		serverName := r.tls.ServerName
		if serverName == "" {
			if parsed, err := url.Parse(addr); err == nil {
				serverName = parsed.Hostname()
			}
		}
		if r.tls.CACert != "" || serverName != "" {
			opts = append(opts, buildkit.WithServerConfig(serverName, r.tls.CACert))
		}
		if r.tls.Cert != "" || r.tls.Key != "" {
			opts = append(opts, buildkit.WithCredentials(r.tls.Cert, r.tls.Key))
		}
	}

	opts = append(opts, buildkit.WithTracerProvider(otel.GetTracerProvider()))
	c, err := buildkit.New(ctx, addr, opts...)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	if existing, ok := r.clients[addr]; ok {
		r.mu.Unlock()
		_ = c.Close()
		return existing, nil
	}
	r.clients[addr] = c
	r.mu.Unlock()
	return c, nil
}

func (r *realBuildRunner) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var errs []string
	for addr, client := range r.clients {
		if err := client.Close(); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", addr, err))
		}
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func resolveTLSConfig(tls TLSConfig) (TLSConfig, error) {
	if tls.Dir == "" {
		return tls, nil
	}
	if tls.CACert != "" || tls.Cert != "" || tls.Key != "" {
		return TLSConfig{}, errors.New("cannot specify tlsdir and tlscacert/tlscert/tlskey at the same time")
	}
	return TLSConfig{
		CACert:     filepath.Join(tls.Dir, "ca.pem"),
		Cert:       filepath.Join(tls.Dir, "cert.pem"),
		Key:        filepath.Join(tls.Dir, "key.pem"),
		Dir:        tls.Dir,
		ServerName: tls.ServerName,
	}, nil
}

type logText []byte

func (t logText) MarshalJSON() ([]byte, error) { return json.Marshal(string(t)) }

// Use the worker status stream for state evidence even when diagnostic logs are dropped.
type workerExportFailure struct {
	cause error
	kind  string
}

func (e *workerExportFailure) Error() string { return e.cause.Error() }
func (e *workerExportFailure) Unwrap() error { return e.cause }

// Match the status in a registry error, never a digest, port or Dockerfile exit code.
var registryBadGatewayStatus = regexp.MustCompile(`(?i)(?:\b502\s+bad gateway\b|\b(?:status(?: code)?|http/[12](?:\.[01])?)[: ]+502\b)`)

func writeSolveStatus(w io.Writer, statusCh <-chan *buildkit.SolveStatus, onWorkerProgress func()) string {
	var failure string
	encoder := json.NewEncoder(w)
	emit := func(fields map[string]any, _ int) { _ = encoder.Encode(fields) }
	if logs, ok := w.(*executorLog); ok {
		emit = logs.record
	}
	for status := range statusCh {
		if status == nil {
			continue
		}
		if onWorkerProgress != nil && (len(status.Vertexes) != 0 || len(status.Statuses) != 0 || len(status.Logs) != 0) {
			onWorkerProgress()
			onWorkerProgress = nil
		}
		for _, vertex := range status.Vertexes {
			if vertex.Name == "exporting to image" && vertex.Completed != nil && vertex.Error != "" {
				// Store a bounded classification. Registry errors can contain signed URLs.
				if failure == "" {
					failure = durable.ExportFailed
				}
				if registryBadGatewayStatus.MatchString(vertex.Error) {
					failure = durable.ExportRegistryGateway
				} else if failure != durable.ExportRegistryGateway && strings.Contains(vertex.Error, "failed to fetch oauth token") && strings.Contains(vertex.Error, "TLS handshake timeout") {
					failure = durable.ExportRegistryAuthTLS
				}
			}
			emit(map[string]any{
				"type":      "vertex",
				"digest":    vertex.Digest.String(),
				"name":      vertex.Name,
				"cached":    vertex.Cached,
				"error":     vertex.Error,
				"started":   vertex.Started,
				"completed": vertex.Completed,
			}, len(vertex.Name)+len(vertex.Error)+len(vertex.Digest))
		}
		for _, progress := range status.Statuses {
			emit(map[string]any{
				"type":      "status",
				"id":        progress.ID,
				"name":      progress.Name,
				"current":   progress.Current,
				"total":     progress.Total,
				"timestamp": progress.Timestamp,
			}, len(progress.ID)+len(progress.Name))
		}
		for _, log := range status.Logs {
			emit(map[string]any{
				"type":      "log",
				"stream":    log.Stream,
				"data":      logText(log.Data),
				"timestamp": log.Timestamp,
			}, len(log.Data))
		}
		for _, warning := range status.Warnings {
			size := len(warning.Short) + len(warning.URL) + 24*len(warning.Detail)
			for _, line := range warning.Detail {
				size += len(line)
			}
			emit(map[string]any{
				"type":   "warning",
				"level":  warning.Level,
				"short":  logText(warning.Short),
				"detail": warning.Detail,
				"url":    warning.URL,
			}, size)
		}
	}
	return failure
}

func durableBuildSteps(image, imageType string, push bool) []buildStep {
	steps := buildStepsForImageType(image, imageType)
	if !push && imageType == imageTypeBoth {
		steps[1].BaseImage = ""
	}
	return steps
}
