package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDrainPreservesInflightUploadAndRetainedBuild(t *testing.T) {
	server := newTestServer(t, "", &fakeRunner{})
	api := httptest.NewServer(server.routes())
	defer api.Close()
	client := api.Client()
	client.Timeout = 5 * time.Second
	get := func(path string, dst any) {
		t.Helper()
		resp, err := client.Get(api.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatal(path, resp.StatusCode)
		}
		if dst != nil {
			if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
				t.Fatal(err)
			}
		}
	}
	type drainState struct {
		Draining, Replaceable bool
		Submitting, Retained  int
	}
	state := func() drainState { var st drainState; get("/v1/drain-status", &st); return st }

	upload, ct := multipartZipRequest(t, map[string]string{"image": "example.com/ns/pending:tag", "image_type": "oci"}, map[string]string{"Dockerfile": "FROM scratch\n"})
	pre, post := io.Pipe()
	defer post.Close()
	ch := make(chan struct {
		resp *http.Response
		err  error
	}, 1)
	go func() {
		resp, err := client.Post(api.URL+"/v1/builds", ct, pre)
		ch <- struct {
			resp *http.Response
			err  error
		}{resp, err}
	}()
	// Write the first byte to put a real streaming multipart request in the handler.
	if _, err := io.CopyN(post, upload, 1); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for server.submitting.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if err := os.WriteFile(filepath.Join(server.cfg.WorkDir, ".draining"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if st := state(); !st.Draining || st.Replaceable || st.Submitting != 1 || st.Retained != 0 {
		t.Fatalf("during upload: %+v", st)
	}
	resp, err := client.Post(api.URL+"/v1/builds", ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 503 || resp.Header.Get("Retry-After") == "" {
		t.Fatal("submission admitted during drain", resp.StatusCode)
	}
	if _, err := io.Copy(post, upload); err != nil {
		t.Fatal(err)
	}
	post.Close()
	result := <-ch
	if result.err != nil {
		t.Fatal(result.err)
	}
	defer result.resp.Body.Close()
	if result.resp.StatusCode != 202 {
		t.Fatal(result.resp.StatusCode)
	}
	var created buildTaskView
	if err := json.NewDecoder(result.resp.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	ended := waitForTaskStatus(t, server, created.ID, buildStatusSucceeded)
	if ended.done != nil {
		<-ended.done
	}
	if st := state(); st.Replaceable || st.Retained != 1 || !st.Draining {
		t.Fatalf("during retention: %+v", st)
	}
	var view buildTaskView
	get("/v1/builds/"+created.ID, &view)
	if view.Status != buildStatusSucceeded {
		t.Fatal(view.Status)
	}
	logs, err := client.Get(api.URL + "/v1/builds/" + created.ID + "/logs")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(io.LimitReader(logs.Body, 4096))
	logs.Body.Close()
	if err != nil || logs.StatusCode != 200 || len(body) == 0 {
		t.Fatal("missing retained logs", err)
	}
	server.cleanupExpiredTasks(ended.FinishedAt.Add(server.cfg.KeepTTL))
	if st := state(); !st.Replaceable || st.Retained != 0 || st.Submitting != 0 {
		t.Fatalf("after expiry: %+v", st)
	}
	if err := os.Remove(filepath.Join(server.cfg.WorkDir, ".draining")); err != nil {
		t.Fatal(err)
	}
	if st := state(); st.Draining || st.Replaceable {
		t.Fatalf("after reopening: %+v", st)
	}
}
