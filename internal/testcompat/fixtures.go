package compat

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
)

// ZipBytes 构造一个只含给定文件的 source zip（根目录直含 Dockerfile 的形态）。
func ZipBytes(files map[string]string) []byte {
	var buf bytes.Buffer
	writer := zip.NewWriter(&buf)
	for name, content := range files {
		entry, err := writer.Create(name)
		if err != nil {
			panic(err)
		}
		if _, err := entry.Write([]byte(content)); err != nil {
			panic(err)
		}
	}
	if err := writer.Close(); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// MetadataZip 返回带 metadata.json 目标镜像的 context。
func MetadataZip(target string) []byte {
	metadata, err := json.Marshal(map[string]string{"target": target})
	if err != nil {
		panic(err)
	}
	return ZipBytes(map[string]string{
		"Dockerfile":    "FROM scratch\n",
		"metadata.json": string(metadata),
	})
}

// CreateBuildRequest 组装 POST /v1/builds 的 multipart 请求。zipBytes 为 nil 时省略文件 part，
// headers 为每个请求附加的自定义头（Content-Type 由 multipart writer 生成）。
func CreateBuildRequest(zipBytes []byte, fields map[string]string, headers map[string]string) (string, []byte, map[string]string) {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for key, value := range fields {
		if err := writer.WriteField(key, value); err != nil {
			panic(err)
		}
	}
	if zipBytes != nil {
		part, err := writer.CreateFormFile("file", "source.zip")
		if err != nil {
			panic(err)
		}
		if _, err := part.Write(zipBytes); err != nil {
			panic(err)
		}
	}
	if err := writer.Close(); err != nil {
		panic(err)
	}
	allHeaders := map[string]string{"Content-Type": writer.FormDataContentType()}
	for key, value := range headers {
		allHeaders[key] = value
	}
	return http.MethodPost, body.Bytes(), allHeaders
}

// CreateBuild 提交构建并返回响应与 body，参数见 CreateBuildRequest。
func CreateBuild(client *Client, zipBytes []byte, fields map[string]string) (*http.Response, []byte, string) {
	method, body, headers := CreateBuildRequest(zipBytes, fields, nil)
	return Do(client, method, "/v1/builds", bytes.NewReader(body), headers)
}
