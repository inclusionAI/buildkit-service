package main

import (
	"fmt"
	"io"
	"os/exec"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestConfiguredImageType(t *testing.T) {
	for _, tt := range []struct{ env, request, want string }{{"", "", "nydus"}, {"oci", "", "oci"}, {"oci", "nydus", "nydus"}, {"oci", "both", "both"}} {
		t.Setenv("BUILDCTL_DAEMON_DEFAULT_IMAGE_TYPE", tt.env)
		if got, err := parseImageType(tt.request); err != nil || got != tt.want {
			t.Fatal(tt, got, err)
		}
	}
}
func TestChartPublisherRules(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm unavailable")
	}
	args := []string{"template", "example", "../../chart", "-f", "../../chart/tests/durable-values.yaml"}
	for _, key := range []string{"workerImage", "durableExecution.entry.image", "durableExecution.executor.image", "durableExecution.filestoreImage"} {
		args = append(args, "--set-string", key+"=example.invalid/test@sha256:"+strings.Repeat("a", 64))
	}
	args = append(args, "--set", "durableExecution.modes.default_mode.concurrency=2,durableExecution.modes.default_mode.routingEnabled=true",
		"--set-json", `durableExecution.acrRoutingTargets=["one.example.org/team","two.example.org/team"]`,
		"--set-json", `durableExecution.executor.publishRepositories="one.example.org/team/app,two.example.org/team/app"`)
	raw, err := exec.Command("helm", args...).Output()
	if err != nil {
		t.Fatal(err)
	}
	dec := yaml.NewDecoder(strings.NewReader(string(raw)))
	for {
		var obj struct {
			Metadata struct{ Name string }
			Spec     struct {
				Template struct {
					Spec struct{ Containers []struct{ Args []string } }
				}
			}
		}
		if err := dec.Decode(&obj); err == io.EOF {
			t.Fatal("missing executor")
		} else if err != nil {
			t.Fatal(err)
		}
		if obj.Metadata.Name != "example-durable-executor" || len(obj.Spec.Template.Spec.Containers) == 0 {
			continue
		}
		var cfg config
		cfg.Executor.publisherConfig = t.TempDir()
		for _, a := range obj.Spec.Template.Spec.Containers[0].Args {
			key, val, _ := strings.Cut(a, "=")
			switch key {
			case "--acr-routing-targets-json":
				cfg.ACRTargetsJSON = val
			case "--registry-check-host-rules":
				cfg.RegistryRules = val
			case "--executor-publish-repository":
				cfg.Executor.repository = val
			}
		}
		if cfg.Executor.repository == "" {
			t.Fatal("missing repository")
		}
		if _, err := newExecutorPublisher(cfg); err != nil {
			t.Fatal(err)
		}
		router, err := parseACRRoutingTargets(cfg.ACRTargetsJSON)
		if err != nil || router == nil {
			t.Fatal("missing routes", err)
		}
		seen := map[string]bool{}
		for i := 0; i < 64; i++ {
			dest, err := router.Route("source.example.org/team/app:v1", fmt.Sprintf("%064x", i))
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = publicationRefs(dest, "durable-attempt", cfg.Executor.repository, ""); err != nil {
				t.Fatal(dest, err)
			}
			seen[dest] = true
		}
		if len(seen) != 2 {
			t.Fatal(seen)
		}
		return
	}
}
