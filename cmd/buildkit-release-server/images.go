package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// Only opt in to releasing workers when the service image includes buildkitd.
// Canary and durable roles follow their own rollout schedules.
func releaseImageArgs(image string, combined bool) []string {
	args := []string{"--set-string", "image=" + image, "--set-string", "buildctlDaemon.image=" + image,
		"--set", "buildkit.enabled=true", "--set", "packageMirror.enabled=false"}
	if combined {
		args = append(args, "--set-string", "workerImage="+image)
	}
	return args
}

type releaseWorkload struct {
	namespace, name, container, image string
}

// Read the primary container of each rendered deployment. Do not log the
// manifest or decoder errors, since the stream may also contain Secrets.
func releaseWorkloads(path, image string, combined bool) ([]releaseWorkload, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := yaml.NewDecoder(f)
	var workloads []releaseWorkload
	worker, entry := false, false
	for {
		var obj struct {
			Kind     string
			Metadata struct {
				Name, Namespace string
				Labels          map[string]string
			}
			Spec struct {
				Template struct {
					Spec struct {
						Containers []struct{ Name, Image string }
					}
				}
			}
		}
		if err := dec.Decode(&obj); err == io.EOF {
			break
		} else if err != nil {
			return nil, errors.New("invalid Helm manifest")
		}
		if obj.Kind != "Deployment" {
			continue
		}
		component := obj.Metadata.Labels["app.kubernetes.io/component"]
		switch component {
		case "buildkitd":
			worker = true
		case "buildctl-daemon":
			entry = true
		default:
			continue
		}
		cs := obj.Spec.Template.Spec.Containers
		if obj.Metadata.Name == "" || obj.Metadata.Namespace == "" || len(cs) == 0 || cs[0].Name == "" || cs[0].Image == "" || ((combined || component == "buildctl-daemon") && cs[0].Image != image) {
			return nil, fmt.Errorf("deployment %q does not specify the release image", obj.Metadata.Name)
		}
		workloads = append(workloads, releaseWorkload{obj.Metadata.Namespace, obj.Metadata.Name, cs[0].Name, cs[0].Image})
	}
	if !worker || !entry {
		return nil, errors.New("release requires both worker and standalone entry deployments")
	}
	return workloads, nil
}

func (s *server) verifyReleaseImages(ctx context.Context, target deploymentTarget, workloads []releaseWorkload) error {
	for _, w := range workloads {
		args := []string{"--kubeconfig", target.Kubeconfig, "--namespace", w.namespace}
		resource := "deployment/" + w.name
		if _, err := s.commandOutput(ctx, "", s.cfg.KubectlBinary, append(args, "rollout", "status", resource, "--timeout=5m")...); err != nil {
			return fmt.Errorf("waiting for %s rollout: %w", resource, err)
		}
		got, err := s.commandOutput(ctx, "", s.cfg.KubectlBinary, append(args, "get", resource, "-o", "jsonpath={.spec.template.spec.containers[0].name}={.spec.template.spec.containers[0].image}")...)
		if err != nil {
			return fmt.Errorf("reading %s image: %w", resource, err)
		}
		if strings.TrimSpace(got) != w.container+"="+w.image {
			return fmt.Errorf("%s did not roll out the release image", resource)
		}
	}
	return nil
}

// Source releases use the same multi-stage build as the public deployment.
// External contexts already contain the worker and receive compiled binaries.
func (cfg config) imageBuildArgs(root, image string) ([]string, error) {
	args := []string{"build", "--pull=false", "-t", image}
	if cfg.ContextZip == "" {
		dockerfile := filepath.Join(root, "chart", "images", "buildkit", "Dockerfile")
		if !regularFile(dockerfile) {
			return nil, errors.New("missing chart/images/buildkit/Dockerfile in release source")
		}
		args = append(args, "-f", dockerfile)
		if cfg.BaseImage != "" {
			args = append(args, "--build-arg", "BASE_IMAGE="+cfg.BaseImage)
		}
	}
	return append(args, root), nil
}
