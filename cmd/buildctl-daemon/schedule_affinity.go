package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/distribution/reference"
	"github.com/moby/buildkit/frontend/dockerfile/instructions"
	"github.com/moby/buildkit/frontend/dockerfile/parser"
	"github.com/moby/buildkit/frontend/dockerfile/shell"
)

const scheduleByBaseImage = "base_image"

type dockerfileArgEnv map[string]string

func (e dockerfileArgEnv) Get(key string) (string, bool) {
	value, ok := e[key]
	return value, ok
}

func (e dockerfileArgEnv) Keys() []string {
	keys := make([]string, 0, len(e))
	for key := range e {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func automaticScheduleKey(strategy, contextKey, dockerfilePath string, buildArgs map[string]string) (key, policy string) {
	if strategy != scheduleByBaseImage {
		return contextKey, "context"
	}
	bases, err := externalDockerfileBaseImages(dockerfilePath, buildArgs)
	if err != nil || len(bases) == 0 {
		return contextKey, "context_fallback"
	}
	// Spread builds of a frequently used base across workers instead of
	// directing every build to the same worker.
	if matchesSharedProductionBase(bases, os.Getenv("BUILDCTL_DAEMON_SHARED_BASE_IMAGE")) {
		return contextKey, "context_shared_base"
	}

	hash := sha256.New()
	for _, base := range bases {
		_, _ = hash.Write([]byte(base))
		_, _ = hash.Write([]byte{0})
	}
	return fmt.Sprintf("from:%x", hash.Sum(nil)), "from_affinity"
}

func externalDockerfileBaseImages(path string, buildArgs map[string]string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	parsed, err := parser.Parse(file)
	if err != nil {
		return nil, err
	}
	stages, metaArgs, err := instructions.Parse(parsed.AST, nil)
	if err != nil {
		return nil, err
	}

	env := make(dockerfileArgEnv)
	lex := shell.NewLex(parsed.EscapeToken)
	for _, command := range metaArgs {
		for _, arg := range command.Args {
			if value, ok := buildArgs[arg.Key]; ok {
				env[arg.Key] = value
				continue
			}
			if arg.Value == nil {
				continue
			}
			expanded, err := lex.ProcessWordWithMatches(*arg.Value, env)
			if err != nil {
				return nil, err
			}
			if len(expanded.Unmatched) > 0 {
				return nil, fmt.Errorf("unresolved ARG in default value for %s", arg.Key)
			}
			env[arg.Key] = expanded.Result
		}
	}

	stageNames := make(map[string]struct{}, len(stages))
	uniqueBases := make(map[string]struct{}, len(stages))
	for _, stage := range stages {
		expanded, err := lex.ProcessWordWithMatches(stage.BaseName, env)
		if err != nil {
			return nil, err
		}
		if len(expanded.Unmatched) > 0 || strings.TrimSpace(expanded.Result) == "" {
			return nil, fmt.Errorf("unresolved ARG in FROM %q", stage.BaseName)
		}

		base := strings.TrimSpace(expanded.Result)
		if _, internal := stageNames[strings.ToLower(base)]; !internal && !strings.EqualFold(base, "scratch") {
			normalized, err := normalizeBaseImage(base)
			if err != nil {
				return nil, err
			}
			uniqueBases[normalized] = struct{}{}
		}
		if stage.Name != "" {
			stageNames[strings.ToLower(stage.Name)] = struct{}{}
		}
	}

	bases := make([]string, 0, len(uniqueBases))
	for base := range uniqueBases {
		bases = append(bases, base)
	}
	sort.Strings(bases)
	return bases, nil
}

func normalizeBaseImage(image string) (string, error) {
	named, err := reference.ParseNormalizedNamed(strings.TrimSpace(image))
	if err != nil {
		return "", fmt.Errorf("parse FROM image %q: %w", image, err)
	}
	if reference.IsNameOnly(named) {
		named = reference.TagNameOnly(named)
	}
	return named.String(), nil
}

func matchesSharedProductionBase(bases []string, configured string) bool {
	configured = strings.TrimSpace(configured)
	if configured == "" {
		return false
	}
	shared, err := reference.ParseNormalizedNamed(configured)
	if err != nil {
		return false
	}
	tagged, ok := shared.(reference.NamedTagged)
	if !ok {
		return false
	}
	// A Dockerfile may pin the same tag by digest.
	want := tagged.Name() + ":" + tagged.Tag()
	for _, base := range bases {
		if name, _, _ := strings.Cut(base, "@"); name == want {
			return true
		}
	}
	return false
}
