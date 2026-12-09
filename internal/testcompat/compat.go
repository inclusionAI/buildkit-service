package compat

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Client 指向任意 v1 入口。Token 为 nil 时不携带鉴权头（用于 401 用例）。
type Client struct {
	BaseURL string
	Token   *string
	HTTP    *http.Client
}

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

// DecodeJSON 把响应解析为 map；解析失败返回断言消息。
func DecodeJSON(body []byte) (map[string]any, string) {
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Sprintf("response is not a JSON object: %s", clip(body))
	}
	return doc, ""
}

func clip(body []byte) string {
	if len(body) > 300 {
		return string(body[:300]) + "..."
	}
	return string(body)
}
