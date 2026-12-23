package compat

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
)

// ZipBytes places the supplied files at the archive root.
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

// Include a real layer and the named target used by the intake contract.
const smokeDockerfile = "FROM scratch AS release\nCOPY message /message\n"

// RoundtripZip creates a minimal build context with a root Dockerfile.
func RoundtripZip() []byte {
	return ZipBytes(map[string]string{"Dockerfile": smokeDockerfile, "message": "hello"})
}

// MetadataZip sets the target in metadata.json.
func MetadataZip(target string) []byte {
	metadata, err := json.Marshal(map[string]string{"target": target})
	if err != nil {
		panic(err)
	}
	return ZipBytes(map[string]string{
		"Dockerfile": smokeDockerfile, "message": "hello",
		"metadata.json": string(metadata),
	})
}

// CreateBuildRequest omits the file part when zipBytes is nil. The multipart writer supplies
// the content type.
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

func CreateBuild(client *Client, zipBytes []byte, fields map[string]string) (*http.Response, []byte, string) {
	method, body, headers := CreateBuildRequest(zipBytes, fields, nil)
	return Do(client, method, "/v1/builds", bytes.NewReader(body), headers)
}

// UnknownID returns a syntactically valid ID for missing-job probes.
func UnknownID() string {
	return "ffffffffffffffffffffffffffffffff"
}
