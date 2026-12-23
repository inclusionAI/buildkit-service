// Command v1compat runs protocol checks by default. Run cases that submit builds only against
// an isolated deployment.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"buildctl-batch/compat"
)

func main() {
	var (
		base                = flag.String("base", "", "被测入口地址，例如 http://127.0.0.1:18080")
		tokenEnv            = flag.String("token-env", "", "从该环境变量读取 Bearer token（避免落入命令行历史）")
		tokenFlag           = flag.String("token", "", "直接提供 Bearer token（优先级低于 -token-env）")
		classes             = flag.String("classes", "protocol", "要运行的用例类别，逗号分隔：protocol,intake,registry,optional")
		image               = flag.String("intake-image", "", "intake 用例的目标镜像；必须指向隔离测试仓库")
		syncImage           = flag.String("sync-image", "", "sync=true 用例的目标镜像；默认复用 -intake-image")
		expectedImageType   = flag.String("default-image-type", "oci", "expected image type when omitted (oci, nydus, both)")
		expectedDefaultMode = flag.String("default-mode", compat.DefaultMode, "expected mode when a request omits mode")
		mode                = flag.String("mode", "", "非默认 mode 的回显用例（需部署侧已配置该 mode）")
		registryExists      = flag.String("registry-existing", "", "HEAD /v1/images 存在性探针引用（需在目标 allowlist 内）")
		registryMiss        = flag.String("registry-missing", "", "HEAD /v1/images 缺失探针引用（需在目标 allowlist 内）")
		pollTimeout         = flag.Duration("poll-timeout", 120*time.Second, "异步用例轮询终态上限")
		syncTimeout         = flag.Duration("sync-timeout", 180*time.Second, "sync=true 用例等待上限")
		outReport           = flag.String("out", "", "把 JSON 回执写入该文件（A/B 留档）")
	)
	flag.Parse()
	switch *expectedImageType {
	case "oci", "nydus", "both":
	default:
		fmt.Fprintln(os.Stderr, "invalid -default-image-type")
		os.Exit(2)
	}

	if *base == "" {
		fmt.Fprintln(os.Stderr, "usage: v1compat -base http://... [-token-env NAME] [-classes protocol[,intake]]")
		os.Exit(2)
	}
	token := ""
	if *tokenEnv != "" {
		token = os.Getenv(*tokenEnv)
		if token == "" {
			fmt.Fprintf(os.Stderr, "environment variable %q is empty\n", *tokenEnv)
			os.Exit(2)
		}
	} else if *tokenFlag != "" {
		token = *tokenFlag
	}

	selected := map[string]bool{}
	for _, class := range strings.Split(*classes, ",") {
		selected[strings.TrimSpace(class)] = true
	}

	params := compat.Params{
		ExpectedDefaultMode: *expectedDefaultMode,
		ExpectedImageType:   *expectedImageType,
		Image:               *image,
		SyncImage:           firstNonEmpty(*syncImage, *image),
		Mode:                *mode,
		PollTimeout:         *pollTimeout,
		SyncTimeout:         *syncTimeout,
		RegistryExisting:    *registryExists,
		RegistryMissing:     *registryMiss,
	}

	cases := collect(selected, params)
	if selected["intake"] && *image == "" {
		fmt.Fprintln(os.Stderr, "intake 类需要 -intake-image 指向隔离测试仓库")
		os.Exit(2)
	}

	client := &compat.Client{BaseURL: *base, Token: sharedToken(token)}
	results := compat.Run(cases, client)

	fmt.Printf("v1compat against %s\n", *base)
	for _, result := range results {
		switch {
		case result.Skipped != "":
			fmt.Printf("SKIP  %-38s %s\n", result.Name, result.Skipped)
		case result.Pass:
			fmt.Printf("PASS  %-38s %s\n", result.Name, result.Duration.Round(time.Millisecond))
		default:
			fmt.Printf("FAIL  %-38s %s\n", result.Name, strings.Join(result.Failures, "; "))
		}
	}
	pass, failures := compat.Failures(results)
	if !pass {
		fmt.Fprintf(os.Stderr, "\n%d case(s) failed\n", len(failures))
	}

	if *outReport != "" {
		raw, err := json.MarshalIndent(results, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal report: %v\n", err)
			os.Exit(1)
		}
		if err := os.WriteFile(*outReport, raw, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write report: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("report written to %s\n", *outReport)
	}
	if !pass {
		os.Exit(1)
	}
}

// Local cases require control of the entry process and cannot run through the remote CLI.
func collect(selected map[string]bool, params compat.Params) []compat.Case {
	all := append(compat.ProtocolCases(), compat.IntakeCases(params)...)
	var cases []compat.Case
	for _, c := range all {
		if selected[c.Class] {
			cases = append(cases, c)
		}
	}
	return cases
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func sharedToken(token string) *string {
	if token == "" {
		return nil
	}
	return &token
}
