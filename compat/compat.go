// Package compat tests the public v1 HTTP contract against both in-process and deployed
// entries.
package compat

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Client omits authorization when Token is nil so probes can exercise anonymous requests.
type Client struct {
	BaseURL string
	Token   *string
	HTTP    *http.Client
}

// Case returns a list of failures from Run. A nonempty reason from Skip prevents execution.
type Case struct {
	Name  string
	Class string // protocol / intake / local / registry / optional
	Note  string // Included in the JSON report.
	Skip  func() string
	Run   func(*Client) []string
}

// Result records the outcome of one case for comparison across deployments.
type Result struct {
	Name     string        `json:"name"`
	Class    string        `json:"class"`
	Note     string        `json:"note,omitempty"`
	Pass     bool          `json:"pass"`
	Duration time.Duration `json:"duration_seconds"`
	Failures []string      `json:"failures,omitempty"`
	Skipped  string        `json:"skipped,omitempty"`
}

// Run executes cases in catalog order.
func Run(cases []Case, client *Client) []Result {
	results := make([]Result, 0, len(cases))
	for _, c := range cases {
		started := time.Now()
		result := Result{Name: c.Name, Class: c.Class, Note: c.Note, Pass: true}
		switch {
		case c.Run == nil:
			result.Skipped = "case has no runner"
		case c.Skip != nil && c.Skip() != "":
			result.Skipped = c.Skip()
		default:
			failures := c.Run(client)
			if len(failures) > 0 {
				result.Pass = false
				result.Failures = failures
			}
		}
		result.Duration = time.Since(started)
		results = append(results, result)
	}
	return results
}

// Failures excludes skipped cases. Callers that require full coverage must check skips
// separately.
func Failures(results []Result) (pass bool, lines []string) {
	pass = true
	for _, r := range results {
		if r.Skipped != "" {
			continue
		}
		if !r.Pass {
			pass = false
			lines = append(lines, fmt.Sprintf("[%s] %s: %s", r.Class, r.Name, strings.Join(r.Failures, "; ")))
		}
	}
	return pass, lines
}

// Do turns transport errors into assertion failures so the remaining cases can still run.
func Do(client *Client, method, path string, body io.Reader, headers map[string]string) (*http.Response, []byte, string) {
	target := strings.TrimRight(client.BaseURL, "/") + path
	req, err := http.NewRequest(method, target, body)
	if err != nil {
		return nil, nil, fmt.Sprintf("build request failed: %v", err)
	}
	if client.Token != nil {
		req.Header.Set("Authorization", "Bearer "+*client.Token)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	httpClient := client.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 2 * time.Minute}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, nil, fmt.Sprintf("request failed: %v", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return resp, nil, fmt.Sprintf("read body failed: %v", err)
	}
	return resp, data, ""
}

func DecodeJSON(body []byte) (map[string]any, string) {
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Sprintf("response is not a JSON object: %s", clip(body))
	}
	return doc, ""
}

func DecodeJSONList(body []byte) ([]map[string]any, string) {
	var list []map[string]any
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Sprintf("response is not a JSON array: %s", clip(body))
	}
	return list, ""
}

func clip(body []byte) string {
	if len(body) > 300 {
		return string(body[:300]) + "..."
	}
	return string(body)
}

// ExpectStatus checks error payloads when present. HEAD responses have no body, and framework
// errors may use a different schema.
func ExpectStatus(resp *http.Response, body []byte, want int) []string {
	if resp == nil {
		return []string{"no response"}
	}
	if resp.StatusCode != want {
		return []string{fmt.Sprintf("status = %d, want %d, body: %s", resp.StatusCode, want, clip(body))}
	}
	if want >= 400 && len(body) > 0 {
		doc, msg := DecodeJSON(body)
		if msg != "" {
			return []string{msg}
		}
		if _, hasError := doc["error"]; hasError {
			if s, _ := doc["error"].(string); s == "" {
				return []string{fmt.Sprintf("status %d with empty error field: %s", want, clip(body))}
			}
		}
	}
	return nil
}

func RequireFields(doc map[string]any, fields ...string) []string {
	var failures []string
	for _, field := range fields {
		if _, ok := doc[field]; !ok {
			failures = append(failures, fmt.Sprintf("missing field %q in %v", field, keys(doc)))
		}
	}
	return failures
}

func ForbidFields(doc map[string]any, fields ...string) []string {
	var failures []string
	for _, field := range fields {
		if _, ok := doc[field]; ok {
			failures = append(failures, fmt.Sprintf("unexpected internal field %q in response", field))
		}
	}
	return failures
}

func keys(doc map[string]any) []string {
	out := make([]string, 0, len(doc))
	for key := range doc {
		out = append(out, key)
	}
	return out
}

func FieldEquals(doc map[string]any, field, want string) []string {
	value, _ := doc[field].(string)
	if value != want {
		return []string{fmt.Sprintf("field %q = %q, want %q", field, value, want)}
	}
	return nil
}

// FieldIsHexID checks for a 32-character hexadecimal job ID.
func FieldIsHexID(doc map[string]any, field string) []string {
	value, _ := doc[field].(string)
	if len(value) != 32 {
		return []string{fmt.Sprintf("field %q = %q, want 32 hex characters", field, value)}
	}
	for _, ch := range value {
		if !strings.ContainsRune("0123456789abcdef", ch) {
			return []string{fmt.Sprintf("field %q = %q, want hex characters only", field, value)}
		}
	}
	return nil
}

// FieldIsTime checks for an RFC3339 timestamp.
func FieldIsTime(doc map[string]any, field string) []string {
	value, _ := doc[field].(string)
	if _, err := time.Parse(time.RFC3339, value); err != nil {
		return []string{fmt.Sprintf("field %q = %q, want RFC3339 timestamp: %v", field, value, err)}
	}
	return nil
}

func FieldIsBoolean(doc map[string]any, field string) []string {
	if _, ok := doc[field].(bool); !ok {
		return []string{fmt.Sprintf("field %q is not a boolean: %v", field, doc[field])}
	}
	return nil
}

func FieldIsInteger(doc map[string]any, field string) []string {
	value, ok := doc[field].(float64)
	if !ok || value != float64(int64(value)) {
		return []string{fmt.Sprintf("field %q is not an integer number: %v", field, doc[field])}
	}
	return nil
}

func FieldAbsent(doc map[string]any, field string) []string {
	if _, ok := doc[field]; ok {
		return []string{fmt.Sprintf("field %q should be omitted", field)}
	}
	return nil
}

func HeaderEquals(resp *http.Response, name, want string) []string {
	if got := resp.Header.Get(name); got != want {
		return []string{fmt.Sprintf("header %q = %q, want %q", name, got, want)}
	}
	return nil
}

func Combine(groups ...[]string) []string {
	var failures []string
	for _, group := range groups {
		failures = append(failures, group...)
	}
	return failures
}
