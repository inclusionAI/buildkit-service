package compat

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Keep these defaults independent of the implementation so changes surface as contract
// failures.
const (
	DefaultMode                = "default_mode"
	DefaultRetry               = 3
	DefaultRetryIntervalSecond = 10
)

var terminalStatuses = map[string]bool{"succeeded": true, "failed": true, "canceled": true}

// Params supplies deployment-specific inputs for the compatibility suite.
type Params struct {
	// ExpectedDefaultMode is the name returned when a request omits mode.
	ExpectedDefaultMode string
	ExpectedImageType   string
	// Image must point to a disposable test repository.
	Image string
	// Mode selects a non-default queue. Leave it empty to skip the mode probe.
	Mode string
	// SyncImage enables the synchronous submission probe when set.
	SyncImage   string
	SyncTimeout time.Duration
	PollTimeout time.Duration
	// Registry probes require allowed hosts. An empty reference skips the corresponding case.
	RegistryExisting  string
	RegistryMissing   string
	OversizeProbeSize int
}

const IntakeSideEffects = "intake/registry 类用例会在目标入口创建真实任务；必须只指向隔离环境与测试仓库"

// ForbiddenResponseFields lists internal fields that must stay out of the public job view.
var ForbiddenResponseFields = []string{"log_path", "logs", "exporter_response"}

// TaskSchema checks required fields, ID format and defaults.
func TaskSchema(doc map[string]any) []string {
	return Combine(
		RequireFields(doc, "id", "status", "image", "mode", "routed_target", "image_type",
			"push", "retry", "retry_interval_seconds", "created_at"),
		FieldIsHexID(doc, "id"),
		FieldIsInteger(doc, "retry"),
		FieldIsInteger(doc, "retry_interval_seconds"),
		FieldIsTime(doc, "created_at"),
		ForbidFields(doc, ForbiddenResponseFields...),
	)
}

// ProtocolCases checks the public contract without submitting valid jobs.
func ProtocolCases() []Case {
	agent := func(name, note string, run func(*Client) []string) Case {
		return Case{Name: name, Class: "protocol", Note: note, Run: run}
	}
	cases := []Case{
		agent("healthz", "无需鉴权，返回 {status:ok}", func(c *Client) []string {
			resp, body, err := Do(noAuth(c), http.MethodGet, "/healthz", nil, nil)
			if err != "" {
				return []string{err}
			}
			failures := ExpectStatus(resp, body, http.StatusOK)
			if len(failures) > 0 {
				return failures
			}
			doc, msg := DecodeJSON(body)
			if msg != "" {
				return []string{msg}
			}
			return FieldEquals(doc, "status", "ok")
		}),
		agent("metrics", "无需鉴权暴露 Prometheus 指标", func(c *Client) []string {
			resp, body, err := Do(noAuth(c), http.MethodGet, "/metrics", nil, nil)
			if err != "" {
				return []string{err}
			}
			failures := ExpectStatus(resp, body, http.StatusOK)
			if len(failures) == 0 && len(body) == 0 {
				failures = append(failures, "metrics body is empty")
			}
			return failures
		}),
		agent("auth/builds-without-token", "v1 缺 token 或 token 错误一律 401 {error:unauthorized}", func(c *Client) []string {
			resp, body, err := Do(noAuth(c), http.MethodGet, "/v1/builds", nil, nil)
			if err != "" {
				return []string{err}
			}
			failures := ExpectStatus(resp, body, http.StatusUnauthorized)
			if len(failures) > 0 {
				return failures
			}
			doc, _ := DecodeJSON(body)
			return FieldEquals(doc, "error", "unauthorized")
		}),
		agent("auth/builds-wrong-token", "", func(c *Client) []string {
			resp, body, err := Do(wrongAuth(c), http.MethodGet, "/v1/builds", nil, nil)
			if err != "" {
				return []string{err}
			}
			failures := ExpectStatus(resp, body, http.StatusUnauthorized)
			if len(failures) > 0 {
				return failures
			}
			doc, _ := DecodeJSON(body)
			return FieldEquals(doc, "error", "unauthorized")
		}),
		agent("auth/create-without-token", "", func(c *Client) []string {
			resp, body, err := CreateBuild(noAuth(c), RoundtripZip(), map[string]string{
				"image": "registry.example.test/compat/ns:tag",
			})
			if err != "" {
				return []string{err}
			}
			failures := ExpectStatus(resp, body, http.StatusUnauthorized)
			if len(failures) > 0 {
				return failures
			}
			doc, _ := DecodeJSON(body)
			return FieldEquals(doc, "error", "unauthorized")
		}),
		agent("auth/head-image-without-token", "", func(c *Client) []string {
			resp, body, err := Do(noAuth(c), http.MethodHead, "/v1/images?image=registry.example.test/compat/ns:tag", nil, nil)
			if err != "" {
				return []string{err}
			}
			return ExpectStatus(resp, body, http.StatusUnauthorized)
		}),
		agent("unknown-route", "未知路径返回 404", func(c *Client) []string {
			resp, body, err := Do(c, http.MethodGet, "/v1/no-such-route", nil, nil)
			if err != "" {
				return []string{err}
			}
			return ExpectStatus(resp, body, http.StatusNotFound)
		}),
		agent("drain-status", "排空状态返回 draining/submitting/retained/replaceable", func(c *Client) []string {
			resp, body, err := Do(c, http.MethodGet, "/v1/drain-status", nil, nil)
			if err != "" {
				return []string{err}
			}
			failures := ExpectStatus(resp, body, http.StatusOK)
			if len(failures) > 0 {
				return failures
			}
			doc, msg := DecodeJSON(body)
			if msg != "" {
				return []string{msg}
			}
			return Combine(
				FieldIsBoolean(doc, "draining"),
				FieldIsBoolean(doc, "replaceable"),
				FieldIsInteger(doc, "submitting"),
				FieldIsInteger(doc, "retained"),
			)
		}),
	}

	// Unknown IDs must return the same error across all job endpoints.
	unknownProbe := func(method, suffix string) func(*Client) []string {
		return func(c *Client) []string {
			path := "/v1/builds/" + UnknownID() + suffix
			resp, body, err := Do(c, method, path, nil, nil)
			if err != "" {
				return []string{err}
			}
			failures := ExpectStatus(resp, body, http.StatusNotFound)
			if len(failures) > 0 {
				return failures
			}
			doc, _ := DecodeJSON(body)
			return FieldEquals(doc, "error", "build not found")
		}
	}
	cases = append(cases,
		agent("unknown-id/get", "未登记 ID 状态 404；双入口下已含跨副本对查", unknownProbe(http.MethodGet, "")),
		agent("unknown-id/logs", "未登记 ID 日志 404；tail_bytes 不参与该判断", unknownProbe(http.MethodGet, "/logs?tail_bytes=300")),
		agent("unknown-id/delete", "未登记 ID DELETE 取消 404", unknownProbe(http.MethodDelete, "")),
		agent("unknown-id/cancel-post", "未登记 ID POST /cancel 404", unknownProbe(http.MethodPost, "/cancel")),
	)

	// These HEAD checks require no upstream registry.
	cases = append(cases,
		agent("head-image/missing-param", "缺 image 参数 400", func(c *Client) []string {
			resp, body, err := Do(c, http.MethodHead, "/v1/images", nil, nil)
			if err != "" {
				return []string{err}
			}
			return ExpectStatus(resp, body, http.StatusBadRequest)
		}),
		agent("head-image/invalid-ref", "非完整引用 400", func(c *Client) []string {
			resp, body, err := Do(c, http.MethodHead, "/v1/images?image=invalid", nil, nil)
			if err != "" {
				return []string{err}
			}
			return ExpectStatus(resp, body, http.StatusBadRequest)
		}),
		agent("head-image/digest-ref", "digest 引用 400", func(c *Client) []string {
			resp, body, err := Do(c, http.MethodHead,
				"/v1/images?image=registry.example.test/compat/ns:tag@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", nil, nil)
			if err != "" {
				return []string{err}
			}
			return ExpectStatus(resp, body, http.StatusBadRequest)
		}),
		agent("head-image/unlisted-host", "allowlist 外 host 403", func(c *Client) []string {
			resp, body, err := Do(c, http.MethodHead, "/v1/images?image=unlisted.example.test/compat/ns:tag", nil, nil)
			if err != "" {
				return []string{err}
			}
			return ExpectStatus(resp, body, http.StatusForbidden)
		}),
	)

	// Invalid submissions must fail before enqueueing.
	const rejectImage = "registry.example.test/compat/ns:tag"
	createReject := func(name, note, wantError string, zipBts []byte, fields map[string]string, rawHeaders map[string]string) Case {
		return agent(name, note, func(c *Client) []string {
			method, body, headers := CreateBuildRequest(zipBts, fields, rawHeaders)
			resp, respBody, err := Do(c, method, "/v1/builds", bytes.NewReader(body), headers)
			if err != "" {
				return []string{err}
			}
			failures := ExpectStatus(resp, respBody, http.StatusBadRequest)
			if len(failures) > 0 {
				return failures
			}
			doc, _ := DecodeJSON(respBody)
			if wantError == "" {
				return nil
			}
			got, _ := doc["error"].(string)
			if !strings.Contains(got, wantError) {
				return []string{fmt.Sprintf("error = %q, want containing %q", got, wantError)}
			}
			return nil
		})
	}

	cases = append(cases,
		createReject("create/missing-file", "缺 file 表单 400 且 error=file is required", "file is required",
			nil, map[string]string{"image": rejectImage}, nil),
		createReject("create/invalid-multipart", "非 multipart body 400", "invalid multipart body",
			nil, nil, map[string]string{"Content-Type": "text/plain"}),
		createReject("create/bad-image-type", "非法 image_type 400", "",
			RoundtripZip(), map[string]string{"image": rejectImage, "image_type": "definitely-not"}, nil),
		createReject("create/bad-push", "非法 push 400", "",
			RoundtripZip(), map[string]string{"image": rejectImage, "push": "maybe"}, nil),
		createReject("create/unknown-mode", "未知 mode 返回 400", "\"compat-unknown-mode\"",
			RoundtripZip(), map[string]string{"image": rejectImage, "mode": "compat-unknown-mode"}, nil),
		createReject("create/bad-timeout-seconds", "非法 timeout_seconds 400", "",
			RoundtripZip(), map[string]string{"image": rejectImage, "timeout_seconds": "abc"}, nil),
		createReject("create/bad-retry", "负数 retry 400", "",
			RoundtripZip(), map[string]string{"image": rejectImage, "retry": "-1"}, nil),
		createReject("create/bad-retry-interval", "非法 retry-interval 400", "",
			RoundtripZip(), map[string]string{"image": rejectImage, "retry-interval": "abc"}, nil),
		createReject("create/zip-without-dockerfile", "zip 无 Dockerfile context 400", "",
			ZipBytes(map[string]string{"notes.md": "nothing to build"}), map[string]string{"image": rejectImage}, nil),
		createReject("create/no-image-and-no-metadata", "无 image 且无 metadata.json target 400", "image is required when metadata.json is missing",
			RoundtripZip(), nil, nil),
		createReject("create/not-a-zip", "file 非 zip 400", "",
			[]byte("this is definitely not a zip archive"), map[string]string{"image": rejectImage}, nil),
	)
	return cases
}

// IntakeCases includes live submissions and registry probes. Missing inputs skip the
// corresponding cases.
func IntakeCases(p Params) []Case {
	if p.ExpectedImageType == "" {
		p.ExpectedImageType = "oci"
	}
	if p.ExpectedDefaultMode == "" {
		p.ExpectedDefaultMode = DefaultMode
	}
	pollTimeout := p.PollTimeout
	if pollTimeout <= 0 {
		pollTimeout = 120 * time.Second
	}
	cases := []Case{
		{
			Name:  "intake/create-accepted-defaults",
			Class: "intake",
			Note: "push=false 只影响构建导出，视图字段与真实现一致；" +
				"no_cache/target/build_arg 接受但不在视图回显；无路由时 routed_target 恒等于 image",
			Skip: func() string {
				if p.Image == "" {
					return "params.Image 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				resp, body, err := CreateBuild(c, RoundtripZip(), map[string]string{
					"image":             p.Image,
					"push":              "false",
					"target":            "release",
					"no_cache":          "true",
					"build_arg.VERSION": "1.2.3",
				})
				if err != "" {
					return []string{err}
				}
				failures := ExpectStatus(resp, body, http.StatusAccepted)
				if len(failures) > 0 {
					return failures
				}
				doc, msg := DecodeJSON(body)
				if msg != "" {
					return []string{msg}
				}
				retry, _ := doc["retry"].(float64)
				interval, _ := doc["retry_interval_seconds"].(float64)
				push, _ := doc["push"].(bool)
				return Combine(
					TaskSchema(doc),
					FieldEquals(doc, "status", "queued"),
					FieldEquals(doc, "image", p.Image),
					FieldEquals(doc, "routed_target", p.Image),
					FieldEquals(doc, "mode", p.ExpectedDefaultMode),
					FieldEquals(doc, "image_type", p.ExpectedImageType),
					FieldEquals(doc, "target", "release"),
					FieldAbsent(doc, "no_cache"),
					boolEquals(push, false, "push"),
					intEquals(retry, DefaultRetry, "retry"),
					intEquals(interval, DefaultRetryIntervalSecond, "retry_interval_seconds"),
				)
			},
		},
		{
			Name:  "intake/create-metadata",
			Class: "intake",
			Note:  "metadata.json.target 是 image 的缺省来源；显式 image 优先级更高",
			Skip: func() string {
				if p.Image == "" {
					return "params.Image 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				loser := "registry.example.test/compat/precedence-loser:tag"
				resp, body, err := CreateBuild(c, MetadataZip(loser), map[string]string{"image": p.Image, "push": "false"})
				if err != "" {
					return []string{err}
				}
				failures := ExpectStatus(resp, body, http.StatusAccepted)
				if len(failures) > 0 {
					return failures
				}
				doc, msg := DecodeJSON(body)
				if msg != "" {
					return []string{msg}
				}
				preferenceFailures := Combine(TaskSchema(doc), FieldEquals(doc, "image", p.Image))

				resp, body, err = CreateBuild(c, MetadataZip(p.Image), map[string]string{"push": "false"})
				if err != "" {
					return append(preferenceFailures, err)
				}
				if failures = ExpectStatus(resp, body, http.StatusAccepted); len(failures) > 0 {
					return append(preferenceFailures, failures...)
				}
				doc, msg = DecodeJSON(body)
				if msg != "" {
					return append(preferenceFailures, msg)
				}
				return Combine(preferenceFailures,
					TaskSchema(doc),
					FieldEquals(doc, "image", p.Image))
			},
		},
		{
			Name:  "intake/create-nested-context",
			Class: "intake",
			Note:  "zip 允许唯一顶层目录内含 Dockerfile",
			Skip: func() string {
				if p.Image == "" {
					return "params.Image 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				zipBytes := ZipBytes(map[string]string{"context-dir/Dockerfile": smokeDockerfile, "context-dir/message": "hello"})
				resp, body, err := CreateBuild(c, zipBytes, map[string]string{"image": p.Image, "push": "false"})
				if err != "" {
					return []string{err}
				}
				failures := ExpectStatus(resp, body, http.StatusAccepted)
				if len(failures) > 0 {
					return failures
				}
				doc, msg := DecodeJSON(body)
				if msg != "" {
					return []string{msg}
				}
				return Combine(TaskSchema(doc), FieldEquals(doc, "image", p.Image))
			},
		},
		{
			Name:  "intake/flow-terminal-and-logs",
			Class: "intake",
			Note:  "任务在轮询窗口内构建成功；支持异步日志的入口可稍后提供已持久化文本",
			Skip: func() string {
				if p.Image == "" {
					return "params.Image 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				id, failures := createQueued(c, p.Image)
				if len(failures) > 0 {
					return failures
				}
				doc, failures := pollTerminal(c, id, pollTimeout)
				if len(failures) > 0 {
					return failures
				}
				failures = Combine(failures, FieldEquals(doc, "status", "succeeded"), FieldIsTime(doc, "finished_at"))
				until := time.Now().Add(15 * time.Second)
				for {
					resp, body, err := Do(c, http.MethodGet, "/v1/builds/"+id+"/logs", nil, nil)
					if err != "" {
						return append(failures, err)
					}
					if problems := ExpectStatus(resp, body, http.StatusOK); len(problems) > 0 {
						return Combine(failures, problems)
					}
					if len(body) > 0 {
						return failures
					}
					if resp.Header.Get("X-Buildkit-Log-Status") != "partial" || time.Now().After(until) {
						return append(failures, "logs body is empty after terminal status")
					}
					time.Sleep(200 * time.Millisecond)
				}
			},
		},
		{
			Name:  "intake/flow-cancel-idempotent",
			Class: "intake",
			Note:  "取消已存在任务 202；重复取消幂等返回 202 与一致状态",
			Skip: func() string {
				if p.Image == "" {
					return "params.Image 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				id, failures := createQueued(c, p.Image)
				if len(failures) > 0 {
					return failures
				}
				resp, body, err := Do(c, http.MethodDelete, "/v1/builds/"+id, nil, nil)
				if err != "" {
					return []string{err}
				}
				if failures = ExpectStatus(resp, body, http.StatusAccepted); len(failures) > 0 {
					return failures
				}
				doc, msg := DecodeJSON(body)
				if msg != "" {
					return []string{msg}
				}
				firstFailures := Combine(TaskSchema(doc))
				firstStatus, _ := doc["status"].(string)

				resp, body, err = Do(c, http.MethodPost, "/v1/builds/"+id+"/cancel", nil, nil)
				if err != "" {
					return append(firstFailures, err)
				}
				if failures = ExpectStatus(resp, body, http.StatusAccepted); len(failures) > 0 {
					return append(firstFailures, failures...)
				}
				doc, msg = DecodeJSON(body)
				if msg != "" {
					return append(firstFailures, msg)
				}
				return Combine(firstFailures,
					TaskSchema(doc),
					FieldEquals(doc, "status", firstStatus))
			},
		},
		{
			Name:  "intake/flow-list-shape",
			Class: "intake",
			Note:  "list 是 JSON 数组且逐项符合视图条约；单实例下包含本请求创建的任务，双入口下范围以实际 owner 为准",
			Skip: func() string {
				if p.Image == "" {
					return "params.Image 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				id, failures := createQueued(c, p.Image)
				if len(failures) > 0 {
					return failures
				}
				resp, body, err := Do(c, http.MethodGet, "/v1/builds", nil, nil)
				if err != "" {
					return []string{err}
				}
				if failures = ExpectStatus(resp, body, http.StatusOK); len(failures) > 0 {
					return failures
				}
				list, msg := DecodeJSONList(body)
				if msg != "" {
					return []string{msg}
				}
				var schema []string
				contains := false
				for _, item := range list {
					schema = append(schema, ForbidFields(item, ForbiddenResponseFields...)...)
					if value, _ := item["id"].(string); value == id {
						contains = true
					}
				}
				if !contains {
					schema = append(schema, fmt.Sprintf("created task %s not present in list of %d items", id, len(list)))
				}
				return schema
			},
		},
		{
			Name:  "intake/logs-bad-tail-bytes",
			Class: "intake",
			Note:  "tail_bytes 必须为正整数，非法值 400",
			Skip: func() string {
				if p.Image == "" {
					return "params.Image 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				id, failures := createQueued(c, p.Image)
				if len(failures) > 0 {
					return failures
				}
				resp, body, err := Do(c, http.MethodGet, "/v1/builds/"+id+"/logs?tail_bytes=0", nil, nil)
				if err != "" {
					return []string{err}
				}
				if failures = ExpectStatus(resp, body, http.StatusBadRequest); len(failures) > 0 {
					return failures
				}
				doc, _ := DecodeJSON(body)
				got, _ := doc["error"].(string)
				if got != "tail_bytes must be a positive integer" {
					return []string{fmt.Sprintf("error = %q, want %q", got, "tail_bytes must be a positive integer")}
				}
				return nil
			},
		},
		{
			Name:  "intake/create-sync",
			Class: "intake",
			Note:  "sync=true returns HTTP 200 and a successful build",
			Skip: func() string {
				if p.SyncImage == "" {
					return "params.SyncImage 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				timeout := p.SyncTimeout
				if timeout <= 0 {
					timeout = 180 * time.Second
				}
				sync := *c
				sync.HTTP = &http.Client{Timeout: timeout}
				resp, body, err := CreateBuild(&sync, RoundtripZip(), map[string]string{
					"image": p.SyncImage, "push": "false", "sync": "true",
				})
				if err != "" {
					return []string{err}
				}
				failures := ExpectStatus(resp, body, http.StatusOK)
				if len(failures) > 0 {
					return failures
				}
				doc, msg := DecodeJSON(body)
				if msg != "" {
					return []string{msg}
				}
				return Combine(failures, TaskSchema(doc), FieldEquals(doc, "status", "succeeded"))
			},
		},
		{
			Name:  "optional/mode-echo",
			Class: "optional",
			Note:  "显式 mode 回显到视图 mode 字段；routingEnabled mode 的 routed_target 差异只做记录不设断言",
			Skip: func() string {
				if p.Mode == "" {
					return "params.Mode 未设置"
				}
				if p.Image == "" {
					return "params.Image 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				resp, body, err := CreateBuild(c, RoundtripZip(), map[string]string{
					"image": p.Image, "mode": p.Mode, "push": "false",
				})
				if err != "" {
					return []string{err}
				}
				failures := ExpectStatus(resp, body, http.StatusAccepted)
				if len(failures) > 0 {
					return failures
				}
				doc, msg := DecodeJSON(body)
				if msg != "" {
					return []string{msg}
				}
				return Combine(TaskSchema(doc), FieldEquals(doc, "mode", p.Mode))
			},
		},
		{
			Name:  "registry/head-image-existing",
			Class: "registry",
			Note:  "manifest 存在返回 200 与 Docker-Content-Digest；探针引用必须在目标入口 allowlist 内",
			Skip: func() string {
				if p.RegistryExisting == "" {
					return "params.RegistryExisting 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				return headImageExpect(c, p.RegistryExisting, http.StatusOK)
			},
		},
		{
			Name:  "registry/head-image-missing",
			Class: "registry",
			Note:  "registry 明确无 manifest 返回 404",
			Skip: func() string {
				if p.RegistryMissing == "" {
					return "params.RegistryMissing 未设置"
				}
				return ""
			},
			Run: func(c *Client) []string {
				return headImageExpect(c, p.RegistryMissing, http.StatusNotFound)
			},
		},
	}
	return cases
}

// LocalEnv supplies controls available only to in-process tests.
type LocalEnv struct {
	SetDraining       func(on bool) error
	SetImagesDisabled func(on bool) error
	// OversizeBaseURL points to an entry with a small input budget for the 413 probe.
	OversizeBaseURL string
	OversizeToken   *string
}

// LocalCases exercises paths that require direct control of server state.
func LocalCases(env LocalEnv) []Case {
	var cases []Case
	if env.SetDraining != nil {
		cases = append(cases, Case{
			Name:  "local/drain-503",
			Class: "local",
			Note:  "排空后新提交 503 + Retry-After:10 + error=daemon intake unavailable；恢复标记后 intake 立即可用",
			Run: func(c *Client) []string {
				if err := env.SetDraining(true); err != nil {
					return []string{fmt.Sprintf("enable draining failed: %v", err)}
				}
				resp, body, err := CreateBuild(c, RoundtripZip(), map[string]string{"image": "registry.example.test/compat/ns:tag"})
				if err != "" {
					return []string{err}
				}
				failures := ExpectStatus(resp, body, http.StatusServiceUnavailable)
				if len(failures) == 0 {
					doc, _ := DecodeJSON(body)
					failures = Combine(failures,
						FieldEquals(doc, "error", "daemon intake unavailable"),
						HeaderEquals(resp, "Retry-After", "10"))
				}
				if err := env.SetDraining(false); err != nil {
					return append(failures, fmt.Sprintf("disable draining failed: %v", err))
				}
				recovered, recoveredBody, recoverErr := Do(c, http.MethodPost, "/v1/builds", bytes.NewReader([]byte("x")), map[string]string{"Content-Type": "text/plain"})
				if recoverErr != "" {
					return append(failures, recoverErr)
				}
				if recovered.StatusCode == http.StatusServiceUnavailable {
					failures = append(failures, fmt.Sprintf("draining disabled but create still 503: %s", clip(recoveredBody)))
				}
				return failures
			},
		})
	}
	if env.SetImagesDisabled != nil {
		cases = append(cases, Case{
			Name:  "local/head-image-unconfigured-503",
			Class: "local",
			Note:  "入口未配置 image checker 时 HEAD 503；线上正常部署不会出现",
			Run: func(c *Client) []string {
				if err := env.SetImagesDisabled(true); err != nil {
					return []string{fmt.Sprintf("disable image checker failed: %v", err)}
				}
				resp, body, err := Do(c, http.MethodHead, "/v1/images?image=registry.example.test/compat/ns:tag", nil, nil)
				restoreErr := env.SetImagesDisabled(false)
				if err != "" {
					return []string{err}
				}
				failures := ExpectStatus(resp, body, http.StatusServiceUnavailable)
				if restoreErr != nil {
					failures = append(failures, fmt.Sprintf("restore image checker failed: %v", restoreErr))
				}
				return failures
			},
		})
	}
	if env.OversizeBaseURL != "" {
		cases = append(cases, Case{
			Name:  "local/oversize-413",
			Class: "local",
			Note:  "超过 InputBudget 的包返回 413；线上预算以部署配置为准，探针实例使用极小预算",
			Run: func(_ *Client) []string {
				oversize := Client{BaseURL: env.OversizeBaseURL, Token: env.OversizeToken}
				resp, body, err := CreateBuild(&oversize, RoundtripZip(), map[string]string{"image": "registry.example.test/compat/ns:tag"})
				if err != "" {
					return []string{err}
				}
				return ExpectStatus(resp, body, http.StatusRequestEntityTooLarge)
			},
		})
	}
	return cases
}

func headImageExpect(c *Client, image string, want int) []string {
	resp, body, err := Do(c, http.MethodHead, "/v1/images?image="+image, nil, nil)
	if err != "" {
		return []string{err}
	}
	failures := ExpectStatus(resp, body, want)
	if want == http.StatusOK {
		failures = Combine(failures, func() []string {
			if resp.Header.Get("Docker-Content-Digest") == "" {
				return []string{"200 response missing Docker-Content-Digest header"}
			}
			return nil
		}())
	}
	return failures
}

func createQueued(c *Client, image string) (string, []string) {
	resp, body, err := CreateBuild(c, RoundtripZip(), map[string]string{"image": image, "push": "false"})
	if err != "" {
		return "", []string{err}
	}
	failures := ExpectStatus(resp, body, http.StatusAccepted)
	if len(failures) > 0 {
		return "", failures
	}
	doc, msg := DecodeJSON(body)
	if msg != "" {
		return "", []string{msg}
	}
	id, _ := doc["id"].(string)
	if id == "" {
		return "", []string{"create response has no id"}
	}
	return id, nil
}

func pollTerminal(c *Client, id string, timeout time.Duration) (map[string]any, []string) {
	deadline := time.Now().Add(timeout)
	for {
		resp, body, err := Do(c, http.MethodGet, "/v1/builds/"+id, nil, nil)
		if err != "" {
			return nil, []string{err}
		}
		if failures := ExpectStatus(resp, body, http.StatusOK); len(failures) > 0 {
			return nil, failures
		}
		doc, msg := DecodeJSON(body)
		if msg != "" {
			return nil, []string{msg}
		}
		status, _ := doc["status"].(string)
		if terminalStatuses[status] {
			return doc, nil
		}
		if status != "queued" && status != "running" {
			return doc, []string{fmt.Sprintf("unexpected status %q", status)}
		}
		if time.Now().After(deadline) {
			return doc, []string{fmt.Sprintf("task %s still %q after %s", id, status, timeout)}
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func noAuth(c *Client) *Client {
	shallow := *c
	shallow.Token = nil
	return &shallow
}

func wrongAuth(c *Client) *Client {
	shallow := *c
	junk := "compat-wrong-token"
	shallow.Token = &junk
	return &shallow
}

func boolEquals(got bool, want bool, field string) []string {
	if got != want {
		return []string{fmt.Sprintf("field %q = %v, want %v", field, got, want)}
	}
	return nil
}

func intEquals(got float64, want int, field string) []string {
	if got != float64(want) {
		return []string{fmt.Sprintf("field %q = %v, want %d", field, got, want)}
	}
	return nil
}
