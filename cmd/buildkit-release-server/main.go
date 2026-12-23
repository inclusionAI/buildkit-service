package main

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	statusQueued          = "queued"
	statusRunning         = "running"
	statusWaitingForDrain = "waiting_for_drain"
	statusSucceeded       = "succeeded"
	statusFailed          = "failed"
)

var (
	versionPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	jobIDPattern   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
)

type config struct {
	ListenAddr      string
	DataDir         string
	ContextZip      string
	APITokenFile    string
	TargetsFile     string
	DefaultTarget   string
	PipelineTargets []string
	Targets         map[string]deploymentTarget
	ImageRepository string
	BaseImage       string
	GoBinary        string
	DockerBinary    string
	HelmBinary      string
	KubectlBinary   string
	MaxUploadBytes  int64
	MaxExtractBytes int64
	MaxArchiveFiles int
	JobTimeout      time.Duration
	DrainTimeout    time.Duration
	DrainPoll       time.Duration
	CommandTimeout  time.Duration
}

type deploymentTarget struct {
	ReleaseWorker   bool           `json:"release_worker"`
	Kubeconfig      string         `json:"kubeconfig"`
	Namespace       string         `json:"namespace"`
	HelmRelease     string         `json:"helm_release"`
	ValuesFiles     []string       `json:"values_files"`
	DrainMetricsURL string         `json:"drain_metrics_url"`
	HealthURL       string         `json:"health_url"`
	DeployEnabled   bool           `json:"deploy_enabled"`
	FullTest        fullTestConfig `json:"full_test"`
}

type fullTestConfig struct {
	DefaultMode     string `json:"default_mode"`
	RoutedMode      string `json:"routed_mode"`
	APIURL          string `json:"api_url"`
	APITokenFile    string `json:"api_token_file"`
	ImageRepository string `json:"image_repository"`
	BaseImage       string `json:"base_image"`
}

type releaseTargetResult struct {
	Name         string     `json:"name"`
	Status       string     `json:"status"`
	Stage        string     `json:"stage"`
	HelmRevision int        `json:"helm_revision,omitempty"`
	Error        string     `json:"error,omitempty"`
	StartedAt    *time.Time `json:"started_at,omitempty"`
	CompletedAt  *time.Time `json:"completed_at,omitempty"`
}

type releaseJob struct {
	ID             string                `json:"release_id"`
	IdempotencyKey string                `json:"idempotency_key,omitempty"`
	Version        string                `json:"version"`
	Target         string                `json:"target,omitempty"`
	Targets        []string              `json:"targets,omitempty"`
	TargetResults  []releaseTargetResult `json:"target_results,omitempty"`
	Deploy         bool                  `json:"deploy"`
	Status         string                `json:"status"`
	Stage          string                `json:"stage"`
	SourceSHA256   string                `json:"source_sha256"`
	Image          string                `json:"image,omitempty"`
	ImageDigest    string                `json:"image_digest,omitempty"`
	HelmRevision   int                   `json:"helm_revision,omitempty"`
	Error          string                `json:"error,omitempty"`
	CreatedAt      time.Time             `json:"created_at"`
	UpdatedAt      time.Time             `json:"updated_at"`
	CompletedAt    *time.Time            `json:"completed_at,omitempty"`
	StatusURL      string                `json:"status_url"`
	LogsURL        string                `json:"logs_url"`
}

type server struct {
	cfg   config
	token []byte

	mu          sync.RWMutex
	jobs        map[string]*releaseJob
	idempotency map[string]string
	queue       chan string
}

func main() {
	cfg, err := configFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	token, err := readSecret(cfg.APITokenFile)
	if err != nil {
		log.Fatalf("read API token: %v", err)
	}
	s, err := newServer(cfg, token)
	if err != nil {
		log.Fatal(err)
	}
	go s.worker()

	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           s.routes(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Minute,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
	log.Printf("buildkit release server listening on %s", cfg.ListenAddr)
	log.Fatal(httpServer.ListenAndServe())
}

func configFromEnv() (config, error) {
	cfg := config{
		ListenAddr:      envOr("BUILDKIT_RELEASE_LISTEN", "127.0.0.1:18088"),
		DataDir:         envOr("BUILDKIT_RELEASE_DATA_DIR", "/var/lib/buildkit-release"),
		ContextZip:      strings.TrimSpace(os.Getenv("BUILDKIT_RELEASE_CONTEXT_ZIP")),
		APITokenFile:    envOr("BUILDKIT_RELEASE_API_TOKEN_FILE", "/etc/buildkit-release/api-token"),
		TargetsFile:     envOr("BUILDKIT_RELEASE_TARGETS_FILE", "/etc/buildkit-release/targets.json"),
		DefaultTarget:   envOr("BUILDKIT_RELEASE_DEFAULT_TARGET", "staging"),
		PipelineTargets: splitCommaList(envOr("BUILDKIT_RELEASE_PIPELINE_TARGETS", "staging,production")),
		ImageRepository: strings.TrimSpace(os.Getenv("BUILDKIT_RELEASE_IMAGE_REPOSITORY")),
		BaseImage:       strings.TrimSpace(os.Getenv("BUILDKIT_RELEASE_BASE_IMAGE")),
		GoBinary:        envOr("BUILDKIT_RELEASE_GO", "/usr/local/go/bin/go"),
		DockerBinary:    envOr("BUILDKIT_RELEASE_DOCKER", "/usr/bin/docker"),
		HelmBinary:      envOr("BUILDKIT_RELEASE_HELM", "/usr/local/bin/helm"),
		KubectlBinary:   envOr("BUILDKIT_RELEASE_KUBECTL", "/usr/local/bin/kubectl"),
		MaxUploadBytes:  256 << 20,
		MaxExtractBytes: 2 << 30,
		MaxArchiveFiles: 50_000,
		JobTimeout:      3 * time.Hour,
		DrainTimeout:    30 * time.Minute,
		DrainPoll:       10 * time.Second,
		CommandTimeout:  45 * time.Minute,
	}
	if cfg.ImageRepository == "" {
		return config{}, errors.New("BUILDKIT_RELEASE_IMAGE_REPOSITORY is required")
	}
	var err error
	if cfg.MaxUploadBytes, err = envInt64("BUILDKIT_RELEASE_MAX_UPLOAD_BYTES", cfg.MaxUploadBytes); err != nil {
		return config{}, err
	}
	if cfg.JobTimeout, err = envDuration("BUILDKIT_RELEASE_JOB_TIMEOUT", cfg.JobTimeout); err != nil {
		return config{}, err
	}
	if cfg.DrainTimeout, err = envDuration("BUILDKIT_RELEASE_DRAIN_TIMEOUT", cfg.DrainTimeout); err != nil {
		return config{}, err
	}
	if cfg.DrainPoll, err = envDuration("BUILDKIT_RELEASE_DRAIN_POLL", cfg.DrainPoll); err != nil {
		return config{}, err
	}
	if cfg.CommandTimeout, err = envDuration("BUILDKIT_RELEASE_COMMAND_TIMEOUT", cfg.CommandTimeout); err != nil {
		return config{}, err
	}
	if cfg.Targets, err = loadTargets(cfg.TargetsFile); err != nil {
		return config{}, err
	}
	return cfg, nil
}

func loadTargets(path string) (map[string]deploymentTarget, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read deployment targets file %s: %w", path, err)
	}
	var targets map[string]deploymentTarget
	if err := json.Unmarshal(data, &targets); err != nil {
		return nil, fmt.Errorf("parse deployment targets file %s: %w", path, err)
	}
	return targets, nil
}

func newServer(cfg config, token []byte) (*server, error) {
	if len(token) < 32 {
		return nil, errors.New("API token must contain at least 32 bytes")
	}
	if len(cfg.Targets) == 0 {
		return nil, errors.New("at least one deployment target is required")
	}
	if _, ok := cfg.Targets[cfg.DefaultTarget]; !ok {
		return nil, fmt.Errorf("default target %q is not configured", cfg.DefaultTarget)
	}
	if len(cfg.PipelineTargets) == 0 {
		return nil, errors.New("at least one pipeline target is required")
	}
	seenPipelineTargets := make(map[string]struct{}, len(cfg.PipelineTargets))
	for _, name := range cfg.PipelineTargets {
		if _, ok := cfg.Targets[name]; !ok {
			return nil, fmt.Errorf("pipeline target %q is not configured", name)
		}
		if _, exists := seenPipelineTargets[name]; exists {
			return nil, fmt.Errorf("pipeline target %q is duplicated", name)
		}
		seenPipelineTargets[name] = struct{}{}
	}
	if cfg.ContextZip != "" && !regularFile(cfg.ContextZip) {
		return nil, fmt.Errorf("required image context %s is missing", cfg.ContextZip)
	}
	for name, target := range cfg.Targets {
		if !versionPattern.MatchString(name) {
			return nil, fmt.Errorf("invalid deployment target name %q", name)
		}
		if target.Namespace == "" || target.HelmRelease == "" {
			return nil, fmt.Errorf("deployment target %q requires namespace and helm_release", name)
		}
		if len(target.ValuesFiles) == 0 {
			return nil, fmt.Errorf("deployment target %q requires at least one values file", name)
		}
		for _, path := range append(append([]string(nil), target.ValuesFiles...), target.Kubeconfig) {
			if _, err := os.Stat(path); err != nil {
				return nil, fmt.Errorf("deployment target %q required file %s: %w", name, path, err)
			}
		}
		if target.DeployEnabled {
			if err := target.FullTest.validateModes(); err != nil {
				return nil, fmt.Errorf("deployment target %q: %w", name, err)
			}
			if target.DrainMetricsURL == "" || target.HealthURL == "" {
				return nil, fmt.Errorf("deploy-enabled target %q requires drain_metrics_url and health_url", name)
			}
			if target.FullTest.APIURL == "" || target.FullTest.APITokenFile == "" || target.FullTest.ImageRepository == "" || target.FullTest.BaseImage == "" {
				return nil, fmt.Errorf("deploy-enabled target %q requires full_test api_url, api_token_file, image_repository and base_image", name)
			}
			if _, err := os.Stat(target.FullTest.APITokenFile); err != nil {
				return nil, fmt.Errorf("deployment target %q full-test token %s: %w", name, target.FullTest.APITokenFile, err)
			}
		}
	}
	if err := os.MkdirAll(filepath.Join(cfg.DataDir, "jobs"), 0o700); err != nil {
		return nil, err
	}
	s := &server{
		cfg:         cfg,
		token:       token,
		jobs:        make(map[string]*releaseJob),
		idempotency: make(map[string]string),
		queue:       make(chan string, 32),
	}
	if err := s.loadJobs(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /v1/releases", s.requireAuth(s.handleCreate))
	mux.HandleFunc("GET /v1/targets", s.requireAuth(s.handleTargets))
	mux.HandleFunc("GET /v1/releases/{id}", s.requireAuth(s.handleGet))
	mux.HandleFunc("GET /v1/releases/{id}/logs", s.requireAuth(s.handleLogs))
	return mux
}

func (s *server) handleTargets(w http.ResponseWriter, _ *http.Request) {
	type targetInfo struct {
		Name          string `json:"name"`
		Default       bool   `json:"default"`
		PipelineOrder int    `json:"pipeline_order,omitempty"`
		DeployEnabled bool   `json:"deploy_enabled"`
		Namespace     string `json:"namespace"`
		HelmRelease   string `json:"helm_release"`
	}
	names := make([]string, 0, len(s.cfg.Targets))
	for name := range s.cfg.Targets {
		names = append(names, name)
	}
	sort.Strings(names)
	response := make([]targetInfo, 0, len(names))
	for _, name := range names {
		target := s.cfg.Targets[name]
		response = append(response, targetInfo{
			Name: name, Default: name == s.cfg.DefaultTarget,
			PipelineOrder: pipelineOrder(s.cfg.PipelineTargets, name),
			DeployEnabled: target.DeployEnabled,
			Namespace:     target.Namespace, HelmRelease: target.HelmRelease,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"targets": response})
}

func (s *server) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if len(raw) != len(s.token) || subtle.ConstantTimeCompare([]byte(raw), s.token) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next(w, r)
	}
}

func (s *server) handleCreate(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxUploadBytes)
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid multipart request"})
		return
	}
	defer r.MultipartForm.RemoveAll()

	version := strings.TrimSpace(r.FormValue("version"))
	if !versionPattern.MatchString(version) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "version must match [A-Za-z0-9][A-Za-z0-9._-]{0,63}"})
		return
	}
	deploy, err := strconv.ParseBool(defaultString(strings.TrimSpace(r.FormValue("deploy")), "true"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "deploy must be true or false"})
		return
	}
	requestedTarget := strings.TrimSpace(r.FormValue("target"))
	if requestedTarget == "" {
		requestedTarget = strings.TrimSpace(r.FormValue("cluster"))
	}
	if deploy && requestedTarget != "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "target is only allowed when deploy=false; deployments must run the complete pipeline"})
		return
	}
	targetNames := append([]string(nil), s.cfg.PipelineTargets...)
	if requestedTarget != "" {
		if _, ok := s.cfg.Targets[requestedTarget]; !ok {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown deployment target"})
			return
		}
		targetNames = []string{requestedTarget}
	}
	if deploy {
		for _, targetName := range targetNames {
			if !s.cfg.Targets[targetName].DeployEnabled {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "deployment is disabled for target " + targetName})
				return
			}
		}
	}
	idempotencyKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(idempotencyKey) > 128 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key is too long"})
		return
	}
	if idempotencyKey != "" {
		if job := s.jobByIdempotencyKey(idempotencyKey); job != nil {
			writeJSON(w, http.StatusOK, job)
			return
		}
	}

	upload, header, err := r.FormFile("source")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "source zip is required"})
		return
	}
	defer upload.Close()
	if !strings.HasSuffix(strings.ToLower(header.Filename), ".zip") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "source must be a zip file"})
		return
	}

	now := time.Now().UTC()
	temporaryID := fmt.Sprintf("rel-%s-%06d-%s", now.Format("20060102-150405"), now.Nanosecond()/1000, sanitizeVersion(version))
	jobDir := filepath.Join(s.cfg.DataDir, "jobs", temporaryID)
	if err := os.Mkdir(jobDir, 0o700); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "create release workspace"})
		return
	}
	uploadPath := filepath.Join(jobDir, "source.zip")
	digest, err := saveUpload(upload, uploadPath)
	if err != nil {
		os.RemoveAll(jobDir)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := validateZip(uploadPath, s.cfg.MaxArchiveFiles, s.cfg.MaxExtractBytes); err != nil {
		os.RemoveAll(jobDir)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	job := &releaseJob{
		ID:             temporaryID,
		IdempotencyKey: idempotencyKey,
		Version:        version,
		Targets:        targetNames,
		Deploy:         deploy,
		Status:         statusQueued,
		Stage:          "queued",
		SourceSHA256:   digest,
		CreatedAt:      now,
		UpdatedAt:      now,
		StatusURL:      "/v1/releases/" + temporaryID,
		LogsURL:        "/v1/releases/" + temporaryID + "/logs",
	}
	if len(targetNames) == 1 {
		job.Target = targetNames[0]
	}
	for _, name := range targetNames {
		job.TargetResults = append(job.TargetResults, releaseTargetResult{Name: name, Status: statusQueued, Stage: "pending"})
	}
	if err := s.addJob(job); err != nil {
		os.RemoveAll(jobDir)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "persist release job"})
		return
	}
	s.queue <- job.ID
	writeJSON(w, http.StatusAccepted, job)
}

func (s *server) handleGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	job := s.getJob(id)
	if job == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "release not found"})
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *server) handleLogs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !jobIDPattern.MatchString(id) || s.getJob(id) == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "release not found"})
		return
	}
	f, err := os.Open(filepath.Join(s.cfg.DataDir, "jobs", id, "release.log"))
	if errors.Is(err, os.ErrNotExist) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "open release log"})
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = io.Copy(w, f)
}

func (s *server) worker() {
	for id := range s.queue {
		s.runJob(id)
	}
}

func (s *server) runJob(id string) {
	job := s.getJob(id)
	if job == nil {
		return
	}
	targetNames := append([]string(nil), job.Targets...)
	if len(targetNames) == 0 && job.Target != "" {
		targetNames = []string{job.Target}
	}
	if len(targetNames) == 0 {
		s.failJob(id, "release has no deployment targets")
		return
	}
	for _, name := range targetNames {
		if _, ok := s.cfg.Targets[name]; !ok {
			s.failJob(id, "deployment target is no longer configured: "+name)
			return
		}
	}
	jobDir := filepath.Join(s.cfg.DataDir, "jobs", id)
	logFile, err := os.OpenFile(filepath.Join(jobDir, "release.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		s.failJob(id, "open release log")
		return
	}
	defer logFile.Close()
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.JobTimeout)
	defer cancel()

	fail := func(stage string, err error) {
		fmt.Fprintf(logFile, "[%s] FAILED: %v\n", time.Now().UTC().Format(time.RFC3339), err)
		s.failJobAt(id, stage, stage+": "+err.Error())
	}
	setStage := func(stage string) {
		fmt.Fprintf(logFile, "[%s] stage=%s\n", time.Now().UTC().Format(time.RFC3339), stage)
		s.updateJob(id, func(job *releaseJob) {
			job.Status = statusRunning
			job.Stage = stage
			job.Error = ""
		})
	}

	sourceDir := filepath.Join(jobDir, "source")
	setStage("extracting_source")
	if err := extractZip(filepath.Join(jobDir, "source.zip"), sourceDir, s.cfg.MaxArchiveFiles, s.cfg.MaxExtractBytes); err != nil {
		fail("extracting_source", err)
		return
	}
	projectRoot, err := findProjectRoot(sourceDir)
	if err != nil {
		fail("validating_source", err)
		return
	}
	for _, required := range []string{"go.mod", "Makefile", filepath.Join("chart", "Chart.yaml")} {
		if _, err := os.Stat(filepath.Join(projectRoot, required)); err != nil {
			fail("validating_source", fmt.Errorf("required project file %s is missing", required))
			return
		}
	}

	setStage("testing")
	if err := s.runCommand(ctx, logFile, projectRoot, s.cfg.GoBinary, "test", "./..."); err != nil {
		fail("testing", err)
		return
	}
	if err := s.runCommand(ctx, logFile, projectRoot, s.cfg.GoBinary, "vet", "./..."); err != nil {
		fail("testing", err)
		return
	}

	contextRoot := projectRoot
	if s.cfg.ContextZip != "" {
		setStage("compiling")
		if err := s.runCommand(ctx, logFile, projectRoot, "make", "clean"); err != nil {
			fail("compiling", err)
			return
		}
		if err := s.runCommand(ctx, logFile, projectRoot, "make", "all", "GOOS=linux", "GOARCH=amd64", "GO="+s.cfg.GoBinary); err != nil {
			fail("compiling", err)
			return
		}
		for _, binary := range []string{"buildctl-batch", "buildctl-daemon"} {
			if err := validateAMD64ELF(filepath.Join(projectRoot, "bin", binary)); err != nil {
				fail("compiling", fmt.Errorf("%s: %w", binary, err))
				return
			}
		}

		contextDir := filepath.Join(jobDir, "image-context")
		setStage("preparing_image_context")
		if err := extractZip(s.cfg.ContextZip, contextDir, s.cfg.MaxArchiveFiles, s.cfg.MaxExtractBytes); err != nil {
			fail("preparing_image_context", err)
			return
		}
		contextRoot, err = findImageContextRoot(contextDir)
		if err != nil {
			fail("preparing_image_context", err)
			return
		}
		if s.cfg.BaseImage != "" {
			if err := rewriteDockerfileBase(filepath.Join(contextRoot, "Dockerfile"), s.cfg.BaseImage); err != nil {
				fail("preparing_image_context", err)
				return
			}
		}
		for _, binary := range []string{"buildctl-batch", "buildctl-daemon"} {
			if err := copyFile(filepath.Join(projectRoot, "bin", binary), filepath.Join(contextRoot, binary), 0o755); err != nil {
				fail("preparing_image_context", err)
				return
			}
		}

	}
	image := s.cfg.ImageRepository + ":" + job.Version
	s.updateJob(id, func(job *releaseJob) { job.Image = image })
	setStage("building_image")
	buildArgs, err := s.cfg.imageBuildArgs(contextRoot, image)
	if err != nil {
		fail("building_image", err)
		return
	}
	if err := s.runCommand(ctx, logFile, "", s.cfg.DockerBinary, buildArgs...); err != nil {
		fail("building_image", err)
		return
	}
	setStage("pushing_image")
	if err := s.runCommand(ctx, logFile, "", s.cfg.DockerBinary, "push", image); err != nil {
		fail("pushing_image", err)
		return
	}
	digestRef, err := s.commandOutput(ctx, "", s.cfg.DockerBinary, "image", "inspect", "--format={{index .RepoDigests 0}}", image)
	if err != nil {
		fail("pushing_image", err)
		return
	}
	digestRef = strings.TrimSpace(digestRef)
	if digestRef == "" || !strings.Contains(digestRef, "@sha256:") {
		fail("pushing_image", fmt.Errorf("docker did not return an immutable repo digest for %s", image))
		return
	}
	s.updateJob(id, func(job *releaseJob) { job.ImageDigest = digestRef })

	chartDir := filepath.Join(projectRoot, "chart")

	expected := make(map[string][]releaseWorkload)
	for _, targetName := range targetNames {
		target := s.cfg.Targets[targetName]
		setArgs := releaseImageArgs(digestRef, target.ReleaseWorker)
		stage := targetStage(targetName, "rendering_helm")
		setStage(stage)
		s.setTargetStage(id, targetName, statusRunning, "rendering_helm", "")
		valueArgs := helmValueArgs(target.ValuesFiles)
		lintArgs := append([]string{"lint", chartDir}, valueArgs...)
		lintArgs = append(lintArgs, setArgs...)
		if err := s.runCommand(ctx, logFile, "", s.cfg.HelmBinary, lintArgs...); err != nil {
			s.setTargetStage(id, targetName, statusFailed, "rendering_helm", err.Error())
			fail(stage, err)
			return
		}
		renderedPath := filepath.Join(jobDir, "rendered."+targetName+".yaml")
		templateArgs := []string{"template", target.HelmRelease, chartDir, "--namespace", target.Namespace}
		templateArgs = append(templateArgs, valueArgs...)
		templateArgs = append(templateArgs, setArgs...)
		if err := s.commandToPrivateFile(ctx, renderedPath, s.cfg.HelmBinary, templateArgs...); err != nil {
			s.setTargetStage(id, targetName, statusFailed, "rendering_helm", err.Error())
			fail(stage, err)
			return
		}
		diffPath := filepath.Join(jobDir, "kubectl."+targetName+".diff")
		expected[targetName], err = releaseWorkloads(renderedPath, digestRef, target.ReleaseWorker)
		if err != nil {
			s.setTargetStage(id, targetName, statusFailed, "rendering_helm", err.Error())
			fail(stage, err)
			return
		}
		// The chart intentionally renders pull secrets in both the release namespace
		// and default, so kubectl must honor each object's namespace from the manifest.
		diffExit, err := s.commandToPrivateFileAllowExit(ctx, diffPath, []int{0, 1}, s.cfg.KubectlBinary, "--kubeconfig", target.Kubeconfig, "diff", "-f", renderedPath)
		if err != nil {
			s.setTargetStage(id, targetName, statusFailed, "rendering_helm", err.Error())
			fail(stage, err)
			return
		}
		fmt.Fprintf(logFile, "target=%s kubectl diff exit=%d; private diff saved to %s\n", targetName, diffExit, filepath.Base(diffPath))
		s.setTargetStage(id, targetName, statusQueued, "ready_to_deploy", "")
	}

	if !job.Deploy {
		for _, targetName := range targetNames {
			s.completeTarget(id, targetName, "dry_run_complete", 0)
		}
		s.completeJob(id, "dry_run_complete")
		return
	}

	failedTarget, err := runTargetPipeline(targetNames, func(targetName string) error {
		target := s.cfg.Targets[targetName]
		return s.deployAndTestTarget(ctx, logFile, id, jobDir, chartDir, digestRef, targetName, target, expected[targetName])
	})
	if err != nil {
		stage := targetStage(failedTarget, s.targetResultStage(id, failedTarget))
		fail(stage, err)
		return
	}
	s.completeJob(id, "pipeline_deployed")
}

func runTargetPipeline(targets []string, run func(string) error) (string, error) {
	for _, target := range targets {
		if err := run(target); err != nil {
			return target, err
		}
	}
	return "", nil
}

func (s *server) runCommand(parent context.Context, logFile io.Writer, dir, name string, args ...string) error {
	ctx, cancel := context.WithTimeout(parent, s.cfg.CommandTimeout)
	defer cancel()
	fmt.Fprintf(logFile, "$ %s %s\n", filepath.Base(name), strings.Join(redactArgs(args), " "))
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

func helmValueArgs(files []string) []string {
	args := make([]string, 0, len(files)*2)
	for _, file := range files {
		args = append(args, "-f", file)
	}
	return args
}

func (s *server) deployAndTestTarget(ctx context.Context, logFile io.Writer, jobID, jobDir, chartDir, image, targetName string, target deploymentTarget, expected []releaseWorkload) error {
	setStage := func(status, stage string) {
		fullStage := targetStage(targetName, stage)
		fmt.Fprintf(logFile, "[%s] stage=%s\n", time.Now().UTC().Format(time.RFC3339), fullStage)
		s.updateJob(jobID, func(job *releaseJob) {
			job.Status = status
			job.Stage = fullStage
			job.Error = ""
		})
		s.setTargetStage(jobID, targetName, status, stage, "")
	}
	fail := func(stage string, err error) error {
		s.setTargetStage(jobID, targetName, statusFailed, stage, err.Error())
		return err
	}

	setStage(statusWaitingForDrain, "waiting_for_drain")
	if err := s.waitForDrain(ctx, logFile, target.DrainMetricsURL); err != nil {
		return fail("waiting_for_drain", err)
	}

	setStage(statusRunning, "deploying")
	valueArgs := helmValueArgs(target.ValuesFiles)
	deployArgs := []string{
		"upgrade", "--install", target.HelmRelease, chartDir,
		"--namespace", target.Namespace,
		"--kubeconfig", target.Kubeconfig,
	}
	deployArgs = append(deployArgs, valueArgs...)
	deployArgs = append(deployArgs, releaseImageArgs(image, target.ReleaseWorker)...)
	deployArgs = append(deployArgs, "--atomic", "--wait", "--timeout", "30m")
	if err := s.runCommand(ctx, logFile, "", s.cfg.HelmBinary, deployArgs...); err != nil {
		return fail("deploying", err)
	}

	setStage(statusRunning, "verifying_rollout")
	if err := s.verifyReleaseImages(ctx, target, expected); err != nil {
		return fail("verifying_rollout", err)
	}
	if err := waitForHTTP(ctx, target.HealthURL, 5*time.Minute, 5*time.Second); err != nil {
		return fail("verifying_rollout", err)
	}
	revision := s.helmRevision(ctx, target)

	setStage(statusRunning, "running_full_test")
	if err := s.runFullTest(ctx, logFile, filepath.Join(jobDir, "smoke."+targetName+".zip"), jobID, targetName, target.FullTest); err != nil {
		return fail("running_full_test", err)
	}

	setStage(statusWaitingForDrain, "waiting_for_test_drain")
	if err := s.waitForDrain(ctx, logFile, target.DrainMetricsURL); err != nil {
		return fail("waiting_for_test_drain", err)
	}
	s.completeTarget(jobID, targetName, "tested", revision)
	if revision > 0 {
		s.updateJob(jobID, func(job *releaseJob) { job.HelmRevision = revision })
	}
	return nil
}

func (s *server) helmRevision(ctx context.Context, target deploymentTarget) int {
	history, err := s.commandOutput(ctx, "", s.cfg.HelmBinary, "history", target.HelmRelease, "--namespace", target.Namespace, "--kubeconfig", target.Kubeconfig, "--output", "json")
	if err != nil {
		return 0
	}
	var rows []struct {
		Revision int `json:"revision"`
	}
	if json.Unmarshal([]byte(history), &rows) != nil || len(rows) == 0 {
		return 0
	}
	return rows[len(rows)-1].Revision
}

func (s *server) commandOutput(parent context.Context, dir, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(parent, s.cfg.CommandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	out, err := cmd.Output()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	return string(out), err
}

func (s *server) commandToPrivateFile(parent context.Context, path, name string, args ...string) error {
	_, err := s.commandToPrivateFileAllowExit(parent, path, []int{0}, name, args...)
	return err
}

func (s *server) commandToPrivateFileAllowExit(parent context.Context, path string, allowed []int, name string, args ...string) (int, error) {
	ctx, cancel := context.WithTimeout(parent, s.cfg.CommandTimeout)
	defer cancel()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return -1, err
	}
	defer f.Close()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout = f
	cmd.Stderr = f
	err = cmd.Run()
	if ctx.Err() != nil {
		return -1, ctx.Err()
	}
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			return -1, err
		}
		exitCode = exitErr.ExitCode()
	}
	for _, code := range allowed {
		if exitCode == code {
			return exitCode, nil
		}
	}
	return exitCode, fmt.Errorf("%s exited with code %d", filepath.Base(name), exitCode)
}

func (s *server) waitForDrain(ctx context.Context, logFile io.Writer, metricsURL string) error {
	deadline := time.Now().Add(s.cfg.DrainTimeout)
	consecutiveIdle := 0
	client := &http.Client{Timeout: 10 * time.Second}
	for {
		if time.Now().After(deadline) {
			return errors.New("timed out waiting for buildctl-daemon queues to drain")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, metricsURL, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			if readErr == nil && resp.StatusCode == http.StatusOK && metricsIdle(string(body)) {
				consecutiveIdle++
				fmt.Fprintf(logFile, "drain sample idle (%d/3)\n", consecutiveIdle)
				if consecutiveIdle >= 3 {
					return nil
				}
			} else {
				consecutiveIdle = 0
				fmt.Fprintln(logFile, "drain sample busy")
			}
		} else {
			consecutiveIdle = 0
			fmt.Fprintf(logFile, "drain sample error: %v\n", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.cfg.DrainPoll):
		}
	}
}

func metricsIdle(metrics string) bool {
	seenQueued := false
	seenRunning := false
	for _, line := range strings.Split(metrics, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		name, value, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		if name != "buildctl_daemon_builds_queued" && name != "buildctl_daemon_builds_running" && name != "buildctl_daemon_builds_active" {
			continue
		}
		if name == "buildctl_daemon_builds_queued" {
			seenQueued = true
		}
		if name == "buildctl_daemon_builds_running" {
			seenRunning = true
		}
		if strings.TrimSpace(value) != "0" {
			return false
		}
	}
	return seenQueued && seenRunning
}

func waitForHTTP(ctx context.Context, url string, timeout, interval time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 10 * time.Second}
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err == nil {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
	return fmt.Errorf("health check %s did not become ready", url)
}

func (s *server) loadJobs() error {
	entries, err := os.ReadDir(filepath.Join(s.cfg.DataDir, "jobs"))
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() || !jobIDPattern.MatchString(entry.Name()) {
			continue
		}
		data, err := os.ReadFile(filepath.Join(s.cfg.DataDir, "jobs", entry.Name(), "job.json"))
		if err != nil {
			continue
		}
		var job releaseJob
		if json.Unmarshal(data, &job) != nil {
			continue
		}
		if job.Status == statusQueued || job.Status == statusRunning || job.Status == statusWaitingForDrain {
			now := time.Now().UTC()
			job.Status = statusFailed
			job.Stage = "interrupted"
			job.Error = "release server restarted before the job completed"
			job.UpdatedAt = now
			job.CompletedAt = &now
			_ = writeJobFile(s.cfg.DataDir, &job)
		}
		s.jobs[job.ID] = cloneJob(&job)
		if job.IdempotencyKey != "" {
			s.idempotency[job.IdempotencyKey] = job.ID
		}
	}
	return nil
}

func (s *server) addJob(job *releaseJob) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := writeJobFile(s.cfg.DataDir, job); err != nil {
		return err
	}
	s.jobs[job.ID] = cloneJob(job)
	if job.IdempotencyKey != "" {
		s.idempotency[job.IdempotencyKey] = job.ID
	}
	return nil
}

func (s *server) updateJob(id string, update func(*releaseJob)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job := s.jobs[id]
	if job == nil {
		return
	}
	update(job)
	job.UpdatedAt = time.Now().UTC()
	_ = writeJobFile(s.cfg.DataDir, job)
}

func (s *server) completeJob(id, stage string) {
	now := time.Now().UTC()
	s.updateJob(id, func(job *releaseJob) {
		job.Status = statusSucceeded
		job.Stage = stage
		job.CompletedAt = &now
	})
}

func (s *server) failJob(id, message string) {
	s.failJobAt(id, "failed", message)
}

func (s *server) failJobAt(id, stage, message string) {
	now := time.Now().UTC()
	s.updateJob(id, func(job *releaseJob) {
		job.Status = statusFailed
		job.Stage = stage
		job.Error = message
		job.CompletedAt = &now
	})
}

func (s *server) setTargetStage(id, name, status, stage, message string) {
	now := time.Now().UTC()
	s.updateJob(id, func(job *releaseJob) {
		for i := range job.TargetResults {
			result := &job.TargetResults[i]
			if result.Name != name {
				continue
			}
			result.Status = status
			result.Stage = stage
			result.Error = message
			if result.StartedAt == nil && status != statusQueued {
				result.StartedAt = &now
			}
			if status == statusFailed {
				result.CompletedAt = &now
			}
			return
		}
		job.TargetResults = append(job.TargetResults, releaseTargetResult{
			Name: name, Status: status, Stage: stage, Error: message, StartedAt: &now,
		})
	})
}

func (s *server) completeTarget(id, name, stage string, revision int) {
	now := time.Now().UTC()
	s.updateJob(id, func(job *releaseJob) {
		for i := range job.TargetResults {
			result := &job.TargetResults[i]
			if result.Name != name {
				continue
			}
			result.Status = statusSucceeded
			result.Stage = stage
			result.Error = ""
			result.HelmRevision = revision
			result.CompletedAt = &now
			return
		}
	})
}

func (s *server) targetResultStage(id, name string) string {
	job := s.getJob(id)
	if job == nil {
		return "failed"
	}
	for _, result := range job.TargetResults {
		if result.Name == name {
			return result.Stage
		}
	}
	return "failed"
}

func (s *server) getJob(id string) *releaseJob {
	if !jobIDPattern.MatchString(id) {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneJob(s.jobs[id])
}

func (s *server) jobByIdempotencyKey(key string) *releaseJob {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneJob(s.jobs[s.idempotency[key]])
}

func cloneJob(job *releaseJob) *releaseJob {
	if job == nil {
		return nil
	}
	copy := *job
	copy.Targets = append([]string(nil), job.Targets...)
	copy.TargetResults = append([]releaseTargetResult(nil), job.TargetResults...)
	return &copy
}

func writeJobFile(dataDir string, job *releaseJob) error {
	path := filepath.Join(dataDir, "jobs", job.ID, "job.json")
	temporary := path + ".tmp"
	data, err := json.MarshalIndent(job, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.WriteFile(temporary, data, 0o600); err != nil {
		return err
	}
	return os.Rename(temporary, path)
}

func saveUpload(src multipart.File, dst string) (string, error) {
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(f, hash), src)
	closeErr := f.Close()
	if copyErr != nil {
		return "", copyErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func validateZip(path string, maxFiles int, maxBytes int64) error {
	r, err := zip.OpenReader(path)
	if err != nil {
		return fmt.Errorf("open zip: %w", err)
	}
	defer r.Close()
	if len(r.File) == 0 || len(r.File) > maxFiles {
		return fmt.Errorf("zip contains %d files; limit is %d", len(r.File), maxFiles)
	}
	var total uint64
	for _, entry := range r.File {
		if err := validateArchivePath(entry.Name); err != nil {
			return err
		}
		if entry.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("zip symlink is not allowed: %s", entry.Name)
		}
		total += entry.UncompressedSize64
		if total > uint64(maxBytes) {
			return fmt.Errorf("zip expands beyond %d bytes", maxBytes)
		}
	}
	return nil
}

func extractZip(path, dst string, maxFiles int, maxBytes int64) error {
	if err := validateZip(path, maxFiles, maxBytes); err != nil {
		return err
	}
	r, err := zip.OpenReader(path)
	if err != nil {
		return err
	}
	defer r.Close()
	if err := os.Mkdir(dst, 0o700); err != nil {
		return err
	}
	for _, entry := range r.File {
		target := filepath.Join(dst, filepath.FromSlash(entry.Name))
		if entry.FileInfo().IsDir() {
			if err := os.MkdirAll(target, 0o700); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return err
		}
		rc, err := entry.Open()
		if err != nil {
			return err
		}
		mode := entry.Mode().Perm()
		if mode == 0 {
			mode = 0o600
		}
		mode &= 0o755
		f, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
		if err != nil {
			rc.Close()
			return err
		}
		_, copyErr := io.Copy(f, rc)
		closeErr := f.Close()
		rc.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func validateArchivePath(name string) error {
	clean := filepath.Clean(filepath.FromSlash(name))
	if name == "" || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return fmt.Errorf("unsafe zip path: %q", name)
	}
	return nil
}

func findProjectRoot(root string) (string, error) {
	if regularFile(filepath.Join(root, "go.mod")) {
		return root, nil
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", err
	}
	var matches []string
	for _, entry := range entries {
		if entry.IsDir() && regularFile(filepath.Join(root, entry.Name(), "go.mod")) {
			matches = append(matches, filepath.Join(root, entry.Name()))
		}
	}
	if len(matches) != 1 {
		return "", fmt.Errorf("source zip must contain exactly one project root with go.mod; found %d", len(matches))
	}
	return matches[0], nil
}

func findImageContextRoot(root string) (string, error) {
	if regularFile(filepath.Join(root, "Dockerfile")) && regularFile(filepath.Join(root, "buildkitd")) {
		return root, nil
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", err
	}
	var matches []string
	for _, entry := range entries {
		candidate := filepath.Join(root, entry.Name())
		if entry.IsDir() && regularFile(filepath.Join(candidate, "Dockerfile")) && regularFile(filepath.Join(candidate, "buildkitd")) {
			matches = append(matches, candidate)
		}
	}
	if len(matches) != 1 {
		return "", fmt.Errorf("image context zip must contain exactly one Dockerfile/buildkitd root; found %d", len(matches))
	}
	return matches[0], nil
}

func validateAMD64ELF(path string) error {
	f, err := elf.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if f.Machine != elf.EM_X86_64 || f.Class != elf.ELFCLASS64 {
		return fmt.Errorf("expected 64-bit x86 ELF, got machine=%s class=%s", f.Machine, f.Class)
	}
	return nil
}

func copyFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func rewriteDockerfileBase(path, image string) error {
	if image == "" || strings.ContainsAny(image, " \t\r\n") {
		return errors.New("base image must be a non-empty image reference without whitespace")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	lines := strings.Split(string(data), "\n")
	for i, line := range lines {
		fields := strings.Fields(line)
		if len(fields) < 2 || !strings.EqualFold(fields[0], "FROM") {
			continue
		}
		imageIndex := 1
		if strings.HasPrefix(fields[imageIndex], "--platform=") {
			imageIndex++
		}
		if imageIndex >= len(fields) {
			return errors.New("Dockerfile FROM instruction has no image")
		}
		fields[imageIndex] = image
		lines[i] = strings.Join(fields, " ")
		return os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0o600)
	}
	return errors.New("Dockerfile has no FROM instruction")
}

func regularFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}

func readSecret(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return []byte(strings.TrimSpace(string(data))), nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func envOr(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return parsed, nil
}

func envInt64(key string, fallback int64) (int64, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return parsed, nil
}

func defaultString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func sanitizeVersion(version string) string {
	version = strings.Trim(version, ".-")
	if len(version) > 48 {
		version = version[:48]
	}
	return version
}

func splitCommaList(value string) []string {
	var result []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			result = append(result, item)
		}
	}
	return result
}

func pipelineOrder(targets []string, name string) int {
	for i, target := range targets {
		if target == name {
			return i + 1
		}
	}
	return 0
}

func targetStage(target, stage string) string {
	return target + "_" + stage
}

func redactArgs(args []string) []string {
	redacted := append([]string(nil), args...)
	for i, arg := range redacted {
		if strings.HasPrefix(arg, "/etc/buildkit-release/") || strings.Contains(arg, "api-token") {
			redacted[i] = "<private-file>"
		}
	}
	return redacted
}
