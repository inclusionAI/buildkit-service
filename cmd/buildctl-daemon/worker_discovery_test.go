package main

import (
	"buildctl-batch/internal/durable"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func serveOwner(w http.ResponseWriter, r *http.Request) bool {
	switch r.URL.Path {
	case "/deployments/worker":
		fmt.Fprint(w, `{"metadata":{"name":"worker","uid":"deploy"}}`)
	case "/replicasets/worker-abc":
		fmt.Fprint(w, `{"metadata":{"name":"worker-abc","uid":"rs","ownerReferences":[{"controller":true,"kind":"Deployment","name":"worker","uid":"deploy"}]}}`)
	case "/replicasets/worker-daemon-abc":
		fmt.Fprint(w, `{"metadata":{"name":"worker-daemon-abc","uid":"rs","ownerReferences":[{"controller":true,"kind":"Deployment","name":"worker-daemon","uid":"other"}]}}`)
	default:
		return false
	}
	return true
}

func TestWorkerDiscoveryPages(t *testing.T) {
	const pod = `{"metadata":{"uid":"a","name":"worker-abc-123","ownerReferences":[{"controller":true,"kind":"ReplicaSet","uid":"rs","name":"worker-abc"}]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}],"podIP":"10.0.1.1","hostIP":"10.0.1.2"},"spec":{"nodeName":"node"}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if serveOwner(w, r) {
			return
		}
		if r.URL.Path == "/configmaps/live" && r.Header.Get("Authorization") == "Bearer test" {
			fmt.Fprintf(w, `{"data":{"limits.json":%q}}`, `{"poolConcurrency":100,"workerConcurrency":2,"nodeConcurrency":8,"executorConcurrency":12,"uploadConcurrency":4,"exportConcurrency":8,"publicationConcurrency":2,"shardConcurrency":4}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer test" || (r.URL.Query().Get("labelSelector") != "pool=a" && r.URL.Query().Get("labelSelector") != "bad") {
			http.Error(w, "bad request", 403)
			return
		}
		if r.URL.Query().Get("continue") == "" {
			evicted := strings.Replace(pod, `"uid":"a"`, `"uid":"old"`, 1)
			evicted = strings.Replace(evicted, `"phase":"Running"`, `"phase":"Failed","reason":"Evicted","containerStatuses":[{"name":"buildkitd","state":{"terminated":{"exitCode":137,"reason":"ContainerStatusUnknown"}}}]`, 1)
			paused := strings.Replace(pod, `"uid":"a"`, `"uid":"paused","labels":{"buildkit-service.io/drain":"true"}`, 1)
			fmt.Fprintf(w, `{"kind":"PodList","metadata":{"continue":"cursor","resourceVersion":"1"},"items":[%s,%s,%s,{"status":{"phase":"Pending"}}]}`, pod, paused, evicted)
		} else if r.URL.Query().Get("labelSelector") == "bad" {
			http.Error(w, "expired", 410)
		} else {
			fmt.Fprint(w, `{"kind":"PodList","metadata":{"resourceVersion":"1"},"items":[]}`)
		}
	}))
	defer srv.Close()
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	d := workerDiscovery{Selector: "pool=a", Prefix: "worker", Port: 9094, WorkerLimit: 4, NodeLimit: 16, Interval: 15 * time.Second, client: srv.Client(), endpoint: srv.URL + "/pods", tokenFile: token}
	workers, err := d.list(t.Context())
	if err != nil || len(workers.EvictedUIDs) != 1 || workers.EvictedUIDs[0] != "old" || len(workers.Ready) != 1 || workers.Ready[0].Addr != "tcp://10.0.1.1:9094" {
		t.Fatal(workers, err)
	}
	n, live, err := d.poolSnapshot(t.Context(), "live", 24)
	if err != nil || n != 100 || len(live.Ready) != 1 || live.Ready[0].WorkerLimit != 2 || live.Ready[0].NodeLimit != 8 {
		t.Fatal(n, live, err)
	}
	if _, _, err := d.poolSnapshot(t.Context(), "unknown", 24); err == nil {
		t.Fatal("failed read must not publish startup limits")
	}
	d.Selector = "bad"
	if ws, err := d.list(context.Background()); err == nil || len(ws.EvictedUIDs) != 0 || len(ws.Ready) != 0 {
		t.Fatal("partial list published")
	}
}
func TestWorkerDiscoveryEvictionEvidence(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	const format = `{"metadata":{"uid":"old","ownerReferences":[{"controller":true,"kind":"ReplicaSet","uid":"rs","name":"worker-abc"}]},"status":{"phase":"Failed","reason":"Evicted","containerStatuses":[{"name":"buildkitd","state":{"terminated":{"exitCode":137}}}]}}`
	for _, tc := range []struct{ from, to string }{
		{"Failed", "Running"}, {"Evicted", "NodeLost"}, {"terminated", "waiting"}, {"buildkitd", "cache-metrics"}, {"worker-abc", "worker-daemon-abc"}, {"worker-abc", "worker-gone"}, {`"old"`, `""`},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if serveOwner(w, r) {
				return
			}
			if r.URL.Path != "/pods" {
				http.NotFound(w, r)
				return
			}
			fmt.Fprintf(w, `{"kind":"PodList","metadata":{"resourceVersion":"1"},"items":[%s]}`, strings.Replace(format, tc.from, tc.to, 1))
		}))
		d := workerDiscovery{Prefix: "worker", client: srv.Client(), endpoint: srv.URL + "/pods", tokenFile: token}
		ws, err := d.list(t.Context())
		srv.Close()
		if err != nil || len(ws.EvictedUIDs) != 0 || len(ws.Ready) != 0 {
			t.Fatalf("%v: %+v %v", tc, ws, err)
		}
	}
}

func TestWorkerDiscoveryHotSwap(t *testing.T) {
	x := &buildExecutor{pool: newAddrPool(nil, 1)}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 5000 {
			for _, uid := range x.workerCandidates("key") {
				if uid == "" {
					t.Error("mixed snapshots")
				}
			}
		}
	}()
	for i := range 50 {
		x.installWorkers([]durable.ExecutorWorker{{UID: fmt.Sprint(i), Addr: fmt.Sprintf("tcp://10.0.0.%d:9094", i)}})
	}
	wg.Wait()
	x.installWorkers(nil)
	if len(x.workerCandidates("key")) != 0 {
		t.Fatal("stale workers")
	}
}

func TestWorkerDiscoveryFilters(t *testing.T) {
	const format = `{"kind":"PodList","metadata":{"resourceVersion":"1"},"items":[{"metadata":{"uid":"a","name":"worker-abc-123","deletionTimestamp":%s,"ownerReferences":[{"controller":true,"kind":"ReplicaSet","uid":"rs","name":"%s"}]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"%s"}],"podIP":"10.0.1.1","hostIP":"10.0.1.2"},"spec":{"nodeName":"node"}}]}`
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ deleted, owner, ready string }{{"null", "worker-daemon-abc", "True"}, {"null", "other", "True"}, {"null", "worker-abc", "False"}, {`"2026-01-01T00:00:00Z"`, "worker-abc", "True"}} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if serveOwner(w, r) {
				return
			}
			fmt.Fprintf(w, format, tc.deleted, tc.owner, tc.ready)
		}))
		d := workerDiscovery{Prefix: "worker", client: srv.Client(), endpoint: srv.URL + "/pods", tokenFile: token}
		ws, err := d.list(t.Context())
		srv.Close()
		if err != nil || len(ws.EvictedUIDs) != 0 || len(ws.Ready) != 0 {
			t.Fatal(tc, ws, err)
		}
	}
}

func TestWorkerDiscoveryStartupFailureAndRefresh(t *testing.T) {
	t.Setenv("BUILDKIT_LIMITS_CONFIGMAP", "")
	f := newDurableHTTPFixture(t)
	x := &buildExecutor{pool: newAddrPool(nil, 1)}
	x.cfg.Executor.pool = "startup"
	x.cfg.Executor.kube.tokenFile = filepath.Join(t.TempDir(), "missing")
	x.cfg.MaxConcurrency = 2
	// A failed first LIST must surface its reason before executor readiness.
	err := x.syncWorkers(t.Context(), f.store)
	if err == nil || !strings.Contains(err.Error(), "startup") || !errors.Is(err, os.ErrNotExist) || len(x.workerCandidates("key")) != 0 {
		t.Fatalf("unexpected initial inventory: %v", err)
	}
	w := durable.ExecutorWorker{UID: "w", Addr: "tcp://10.0.0.1:9094", Node: "n", NodeLimit: 1, WorkerLimit: 1}
	if err := f.store.DiscoverWorkers(t.Context(), "startup", 2, func(context.Context) ([]durable.ExecutorWorker, error) { return []durable.ExecutorWorker{w}, nil }); err != nil {
		t.Fatal(err)
	}
	// The same local error must not prevent use of a registered inventory.
	if err := x.syncWorkers(t.Context(), f.store); err != nil {
		t.Fatal(err)
	}
	if ids := x.workerCandidates("key"); len(ids) != 1 || ids[0] != "w" {
		t.Fatal(ids)
	}
}

func TestDeploymentUnion(t *testing.T) {
	const pod = `{"metadata":{"uid":"a","name":"worker-abc-123","ownerReferences":[{"controller":true,"kind":"ReplicaSet","uid":"rs","name":"worker-abc"}]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}],"podIP":"10.0.1.1","hostIP":"10.0.1.2"},"spec":{"nodeName":"node"}}`
	var stale, missing bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if serveOwner(w, r) {
			return
		}
		switch r.URL.Path {
		case "/deployments/large":
			if missing {
				http.NotFound(w, r)
				return
			}
			fmt.Fprint(w, `{"metadata":{"name":"large","uid":"large-id"}}`)
		case "/replicasets/large-abc":
			id := "large-id"
			if stale {
				id = "obsolete"
			}
			fmt.Fprintf(w, `{"metadata":{"name":"large-abc","uid":"rs2","ownerReferences":[{"controller":true,"kind":"Deployment","name":"large","uid":%q}]}}`, id)
		case "/pods":
			second := strings.NewReplacer("worker-", "large-", `"rs"`, `"rs2"`, `"a"`, `"b"`, "10.0.1.1", "10.0.1.3").Replace(pod)
			fmt.Fprintf(w, `{"kind":"PodList","metadata":{"resourceVersion":"1"},"items":[%s,%s]}`, pod, second)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	d := workerDiscovery{Prefix: "worker,large", Port: 9094, client: srv.Client(), endpoint: srv.URL + "/pods", tokenFile: token}
	for i, n := range []int{2, 1, 0} {
		stale = i == 1
		missing = i == 2
		got, err := d.list(t.Context())
		if (err != nil) != missing || len(got.Ready) != n {
			t.Fatalf("case %d: %v %v", i, got, err)
		}
	}
}

func TestMetricsOnlyReadiness(t *testing.T) {
	const base = `{"spec":{"containers":[{"name":"cache-metrics"},{"name":"buildkitd"}]},"status":{"conditions":[{"type":"Ready","status":"False","reason":"ContainersNotReady"}],"containerStatuses":[{"name":"cache-metrics","ready":false},{"name":"buildkitd","ready":true,"state":{"running":{}}}]}}`
	for _, tc := range []struct {
		from, to string
		want     bool
	}{
		{"", "", true},
		{`"ready":true`, `"ready":false`, false},
		{"running", "waiting", false},
		{"False", "Unknown", false},
		{"ContainersNotReady", "NodeNotReady", false},
		{`"containers":`, `"readinessGates":[{}],"containers":`, false},
		{`"conditions":[`, `"conditions":[{"type":"DisruptionTarget","status":"True"},`, false},
		{"cache-metrics", "other", false},
	} {
		var p discoveryPod
		if err := json.Unmarshal([]byte(strings.ReplaceAll(base, tc.from, tc.to)), &p); err != nil {
			t.Fatal(err)
		}
		if p.readyForBuild() != tc.want {
			t.Errorf("unexpected readiness for %s", tc.to)
		}
	}
}
