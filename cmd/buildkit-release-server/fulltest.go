package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

var modeName = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

func (c fullTestConfig) expectedMode() string {
	if c.DefaultMode == "" {
		return "default_mode"
	}
	return c.DefaultMode
}

func (c fullTestConfig) validateModes() error {
	if !modeName.MatchString(c.expectedMode()) || (c.RoutedMode != "" && (!modeName.MatchString(c.RoutedMode) || c.RoutedMode == c.expectedMode())) {
		return fmt.Errorf("full_test requires valid, distinct default_mode and routed_mode names")
	}
	return nil
}

const nydusImageSuffix = "_nydus_v3"

type smokeBuild struct {
	ID           string `json:"id"`
	Status       string `json:"status"`
	Image        string `json:"image"`
	Mode         string `json:"mode"`
	RoutedTarget string `json:"routed_target"`
	ImageType    string `json:"image_type"`
	Error        string `json:"error"`
}

type fullTestClient struct {
	baseURL string
	token   string
	client  *http.Client
}

func (s *server) runFullTest(ctx context.Context, logFile io.Writer, sourceZip, releaseID, targetName string, cfg fullTestConfig) error {
	token, err := readSecret(cfg.APITokenFile)
	if err != nil {
		return fmt.Errorf("read full-test API token: %w", err)
	}
	client, err := newFullTestClient(cfg.APIURL, string(token))
	if err != nil {
		return err
	}
	if err := createSmokeZip(sourceZip, cfg.BaseImage, releaseID, targetName); err != nil {
		return fmt.Errorf("create smoke source: %w", err)
	}
	if err := waitForHTTP(ctx, client.baseURL+"/healthz", 5*time.Minute, 5*time.Second); err != nil {
		return err
	}

	tag := smokeTag(releaseID + "-" + targetName)
	legacyImage := strings.TrimRight(cfg.ImageRepository, ":") + ":" + tag + "-legacy"
	fmt.Fprintf(logFile, "full-test target=%s case=legacy_oci image=%s\n", targetName, legacyImage)
	legacy, err := client.runBuild(ctx, sourceZip, legacyImage, "", "oci")
	if err != nil {
		return fmt.Errorf("legacy OCI smoke: %w", err)
	}
	if legacy.Status != "succeeded" || legacy.Mode != cfg.expectedMode() || legacy.ImageType != "oci" || legacy.RoutedTarget != legacyImage {
		return fmt.Errorf("legacy OCI smoke returned status=%q mode=%q image_type=%q routed_target=%q error=%q", legacy.Status, legacy.Mode, legacy.ImageType, legacy.RoutedTarget, legacy.Error)
	}
	if err := client.waitForManifest(ctx, legacy.RoutedTarget); err != nil {
		return fmt.Errorf("legacy OCI manifest: %w", err)
	}

	if cfg.RoutedMode == "" {
		fmt.Fprintf(logFile, "full-test target=%s passed legacy_oci\n", targetName)
		return nil
	}
	logicalImage := "release.invalid/smoke:" + tag + "-both"
	fmt.Fprintf(logFile, "full-test target=%s case=routed_both image=%s\n", targetName, logicalImage)
	both, err := client.runBuild(ctx, sourceZip, logicalImage, cfg.RoutedMode, "both")
	if err != nil {
		return fmt.Errorf("routed both smoke: %w", err)
	}
	if both.Status != "succeeded" || both.Mode != cfg.RoutedMode || both.ImageType != "both" || both.RoutedTarget == "" || both.RoutedTarget == logicalImage {
		return fmt.Errorf("routed both smoke returned status=%q mode=%q image_type=%q routed_target=%q error=%q", both.Status, both.Mode, both.ImageType, both.RoutedTarget, both.Error)
	}
	buildLog, err := client.buildLogs(ctx, both.ID)
	if err != nil {
		return fmt.Errorf("routed both logs: %w", err)
	}
	if err := verifyBothBuildOrder(buildLog, both.RoutedTarget); err != nil {
		return err
	}
	for _, image := range []string{both.RoutedTarget, both.RoutedTarget + nydusImageSuffix} {
		if err := client.waitForManifest(ctx, image); err != nil {
			return fmt.Errorf("routed both manifest %s: %w", image, err)
		}
	}
	fmt.Fprintf(logFile, "full-test target=%s passed legacy_oci and routed_both\n", targetName)
	return nil
}

func newFullTestClient(rawURL, token string) (*fullTestClient, error) {
	parsed, err := url.Parse(strings.TrimRight(strings.TrimSpace(rawURL), "/"))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, fmt.Errorf("invalid full-test api_url %q", rawURL)
	}
	if strings.TrimSpace(token) == "" {
		return nil, fmt.Errorf("full-test API token is empty")
	}
	return &fullTestClient{
		baseURL: parsed.String(),
		token:   strings.TrimSpace(token),
		client:  &http.Client{},
	}, nil
}

func (c *fullTestClient) runBuild(ctx context.Context, sourceZip, image, mode, imageType string) (smokeBuild, error) {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", filepath.Base(sourceZip))
	if err != nil {
		return smokeBuild{}, err
	}
	data, err := os.ReadFile(sourceZip)
	if err != nil {
		return smokeBuild{}, err
	}
	if _, err := part.Write(data); err != nil {
		return smokeBuild{}, err
	}
	for key, value := range map[string]string{
		"image": image, "image_type": imageType, "mode": mode,
		"sync": "true", "retry": "0", "retry-interval": "0",
	} {
		if value != "" {
			if err := writer.WriteField(key, value); err != nil {
				return smokeBuild{}, err
			}
		}
	}
	if err := writer.Close(); err != nil {
		return smokeBuild{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/builds", &body)
	if err != nil {
		return smokeBuild{}, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	var result smokeBuild
	if err := c.doJSON(req, &result); err != nil {
		return smokeBuild{}, err
	}
	return result, nil
}

func (c *fullTestClient) buildLogs(ctx context.Context, id string) (string, error) {
	if !jobIDPattern.MatchString(id) {
		return "", fmt.Errorf("invalid build id %q", id)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/builds/"+id+"/logs?tail_bytes=50000", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if readErr != nil {
		return "", readErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("build logs returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return string(body), nil
}

func (c *fullTestClient) waitForManifest(ctx context.Context, image string) error {
	deadline := time.Now().Add(5 * time.Minute)
	lastResult := "no response"
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, c.baseURL+"/v1/images?image="+url.QueryEscape(image), nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+c.token)
		resp, err := c.client.Do(req)
		if err == nil {
			resp.Body.Close()
			lastResult = fmt.Sprintf("HTTP %d", resp.StatusCode)
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				return fmt.Errorf("manifest check returned HTTP %d", resp.StatusCode)
			}
		} else {
			lastResult = err.Error()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("manifest did not become readable: %s", lastResult)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func (c *fullTestClient) doJSON(req *http.Request, dst any) error {
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("decode HTTP response: %w", err)
	}
	return nil
}

func verifyBothBuildOrder(logs, routedTarget string) error {
	oci := strings.Index(logs, "build oci image "+routedTarget+" on")
	from := strings.Index(logs, "build nydus from OCI image "+routedTarget+"@sha256:")
	nydus := strings.Index(logs, "build nydus image "+routedTarget+nydusImageSuffix+" on")
	if oci < 0 || from < 0 || nydus < 0 || oci >= from || from >= nydus {
		return fmt.Errorf("routed both smoke did not run OCI -> digest-pinned FROM -> Nydus in order")
	}
	return nil
}

func createSmokeZip(path, baseImage, releaseID, targetName string) error {
	if strings.TrimSpace(baseImage) == "" || strings.ContainsAny(baseImage, " \t\r\n") {
		return fmt.Errorf("base image must be a non-empty image reference without whitespace")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	zw := zip.NewWriter(f)
	entry, err := zw.Create("Dockerfile")
	if err == nil {
		_, err = fmt.Fprintf(entry, "FROM %s\nRUN true\nLABEL buildkit-release-smoke=%q\n", baseImage, releaseID+"-"+targetName)
	}
	closeZipErr := zw.Close()
	closeFileErr := f.Close()
	if err != nil {
		return err
	}
	if closeZipErr != nil {
		return closeZipErr
	}
	return closeFileErr
}

func smokeTag(value string) string {
	value = strings.ToLower(value)
	var result strings.Builder
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			result.WriteRune(r)
		} else {
			result.WriteByte('-')
		}
	}
	tag := strings.Trim(result.String(), ".-")
	if len(tag) > 112 {
		tag = tag[:112]
	}
	return tag
}
