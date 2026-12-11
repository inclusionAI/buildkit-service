package compat

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
)

// ZipBytes builds a source zip containing just the given file (the layout with the Dockerfile at the archive root).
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

// MetadataZip returns a context whose metadata.json designates the target image.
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

// CreateBuildRequest assembles the POST /v1/builds multipart request. A nil zipBytes omits the file part, and
// headers appends per-request custom headers (the multipart writer generates Content-Type).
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

// CreateBuild submits the build and returns the response and body; parameters are described in CreateBuildRequest.
func CreateBuild(client *Client, zipBytes []byte, fields map[string]string) (*http.Response, []byte, string) {
	method, body, headers := CreateBuildRequest(zipBytes, fields, nil)
	return Do(client, method, "/v1/builds", bytes.NewReader(body), headers)
}
