package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"buildctl-batch/internal/durable"
	"buildctl-batch/internal/livelimits"
)

const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount/"

type workerDiscovery struct {
	Selector, Prefix             string
	Port, WorkerLimit, NodeLimit int
	Interval                     time.Duration
	endpoint, tokenFile          string
	client                       *http.Client
}

func (d *workerDiscovery) init() error {
	if d.Port < 1 || d.Port > 65535 || d.WorkerLimit < 1 || d.NodeLimit < 1 || d.Interval < time.Second || strings.TrimSpace(d.Selector) == "" || d.Prefix == "" {
		return errors.New("invalid Kubernetes worker discovery settings")
	}
	return d.initAPI()
}

func (d *workerDiscovery) initAPI() error {
	ca, err := os.ReadFile(serviceAccountDir + "ca.crt")
	if err != nil {
		return err
	}
	ns, err := os.ReadFile(serviceAccountDir + "namespace")
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return errors.New("invalid Kubernetes CA")
	}
	d.client = &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, IdleConnTimeout: time.Minute}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	d.endpoint = "https://kubernetes.default.svc/api/v1/namespaces/" + url.PathEscape(strings.TrimSpace(string(ns))) + "/pods"
	d.tokenFile = serviceAccountDir + "token"
	return nil
}

type discoveryMeta struct {
	Labels            map[string]string
	Name, UID         string
	DeletionTimestamp *string
	OwnerReferences   []struct {
		Kind, Name, UID string
		Controller      bool
	}
}

// Resolve each controller once per snapshot. A failed GET aborts the entire
// refresh, so an API outage never publishes a partially validated inventory.
func (d workerDiscovery) controller(ctx context.Context, token, resource, name string) (discoveryMeta, error) {
	var obj struct{ Metadata discoveryMeta }
	base := strings.Replace(strings.TrimSuffix(d.endpoint, "/pods"), "/api/v1/namespaces/", "/apis/apps/v1/namespaces/", 1)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/"+resource+"/"+url.PathEscape(name), nil)
	if err != nil {
		return obj.Metadata, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := d.client.Do(req)
	if err != nil {
		return obj.Metadata, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return obj.Metadata, fmt.Errorf("Kubernetes %s/%s: %s", resource, name, resp.Status)
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&obj); err != nil {
		return obj.Metadata, err
	}
	if obj.Metadata.Name != name || obj.Metadata.UID == "" || obj.Metadata.DeletionTimestamp != nil {
		return obj.Metadata, fmt.Errorf("invalid or deleting %s/%s", resource, name)
	}
	return obj.Metadata, nil
}

type discoveryPod struct {
	Metadata discoveryMeta
	Spec     struct {
		NodeName       string
		ReadinessGates []json.RawMessage
		Containers     []struct{ Name string }
	}

	Status struct {
		Phase, Reason, PodIP, HostIP string
		ContainerStatuses            []struct {
			Name  string
			Ready bool
			State struct {
				Running    *struct{}
				Terminated *struct{ ExitCode *int }
			}
		}
		Conditions []struct{ Type, Status, Reason string }
	}
}

// Only bypass aggregate readiness for the known two-container layout.
// Unknown node state, readiness gates and disruptions still veto admission.
func (p discoveryPod) readyForBuild() bool {
	ready, containersNotReady := false, false
	for _, c := range p.Status.Conditions {
		switch c.Type {
		case "Ready":
			ready = c.Status == "True"
			containersNotReady = c.Status == "False" && c.Reason == "ContainersNotReady"
		case "DisruptionTarget":
			if c.Status == "True" {
				return false
			}
		case "PodScheduled", "Initialized", "PodReadyToStartContainers":
			if c.Status != "True" {
				return false
			}
		}
	}
	if ready {
		return true
	}
	if !containersNotReady || len(p.Spec.ReadinessGates) != 0 || len(p.Spec.Containers) != 2 || len(p.Status.ContainerStatuses) != 2 {
		return false
	}
	a, b := p.Spec.Containers[0].Name, p.Spec.Containers[1].Name
	if !(a == "buildkitd" && b == "cache-metrics" || a == "cache-metrics" && b == "buildkitd") {
		return false
	}
	buildReady, metricsDown := false, false
	for _, c := range p.Status.ContainerStatuses {
		switch c.Name {
		case "buildkitd":
			buildReady = c.Ready && c.State.Running != nil
		case "cache-metrics":
			metricsDown = !c.Ready
		}
	}
	return buildReady && metricsDown
}

// Kubelet can report ContainerStatusUnknown inside state.terminated
// after eviction. Require the terminal eviction verdict as well as the
// buildkitd termination, never an exit code or failed probe alone.
func (p discoveryPod) evicted() bool {
	if p.Metadata.UID == "" || p.Status.Phase != "Failed" || p.Status.Reason != "Evicted" {
		return false
	}
	for _, c := range p.Status.ContainerStatuses {
		if c.Name == "buildkitd" {
			return c.State.Terminated != nil && c.State.Terminated.ExitCode != nil
		}
	}
	return false
}

func (d workerDiscovery) list(ctx context.Context) (durable.WorkerSnapshot, error) {
	token, err := os.ReadFile(d.tokenFile)
	if err != nil {
		return durable.WorkerSnapshot{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	bearer := strings.TrimSpace(string(token))
	// Require a complete allowlist snapshot before publishing any pool changes.
	deployments := map[string]string{}
	for _, raw := range strings.Split(d.Prefix, ",") {
		name := strings.TrimSpace(raw)
		if name == "" || name == "." || name == ".." || strings.Contains(name, "/") || deployments[name] != "" {
			return durable.WorkerSnapshot{}, fmt.Errorf("invalid or duplicate worker deployment %q", name)
		}
		deployment, err := d.controller(ctx, bearer, "deployments", name)
		if err != nil {
			return durable.WorkerSnapshot{}, err
		}
		deployments[name] = deployment.UID
	}
	candidate := func(rs string) bool {
		for name := range deployments {
			if strings.HasPrefix(rs, name+"-") {
				return true
			}
		}
		return false
	}
	sets := make(map[string]discoveryMeta)
	q := url.Values{"labelSelector": {d.Selector}, "limit": {"250"}}
	var result durable.WorkerSnapshot
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.endpoint+"?"+q.Encode(), nil)
		if err != nil {
			return durable.WorkerSnapshot{}, err
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
		res, err := d.client.Do(req)
		if err != nil {
			return durable.WorkerSnapshot{}, err
		}
		if res.StatusCode != http.StatusOK {
			res.Body.Close()
			return durable.WorkerSnapshot{}, fmt.Errorf("Kubernetes pod list: %s", res.Status)
		}
		var page struct {
			Kind     string
			Metadata struct{ Continue, ResourceVersion string }
			Items    []discoveryPod
		}
		dec := json.NewDecoder(io.LimitReader(res.Body, 32<<20))
		err = dec.Decode(&page)
		res.Body.Close()
		if err != nil {
			return durable.WorkerSnapshot{}, err
		}
		if page.Kind != "PodList" || page.Items == nil || page.Metadata.ResourceVersion == "" {
			return durable.WorkerSnapshot{}, errors.New("incomplete Kubernetes PodList")
		}
		for _, p := range page.Items {
			m, st := p.Metadata, p.Status
			evicted := p.evicted()
			if !evicted && (m.Labels["buildkit-service.io/drain"] == "true" || m.DeletionTimestamp != nil || st.Phase != "Running") {
				continue
			}
			owned := false
			for _, o := range m.OwnerReferences {
				if !o.Controller || o.Kind != "ReplicaSet" || o.UID == "" || !candidate(o.Name) {
					continue
				}
				rs, seen := sets[o.Name]
				if !seen {
					rs, err = d.controller(ctx, bearer, "replicasets", o.Name)
					// Historical evictions may outlive their ReplicaSet. Without
					// proof of ownership skip only that retirement. A failed
					// lookup for a live candidate must still abort refresh.
					if err != nil && evicted {
						continue
					}
					if err != nil {
						return durable.WorkerSnapshot{}, err
					}
					sets[o.Name] = rs
				}
				if rs.UID != o.UID {
					continue
				}
				for _, owner := range rs.OwnerReferences {
					if owner.Controller && owner.Kind == "Deployment" && owner.UID != "" && owner.UID == deployments[owner.Name] {
						owned = true
						break
					}
				}
			}
			if owned && evicted {
				result.EvictedUIDs = append(result.EvictedUIDs, m.UID)
				continue
			}
			if !owned || !p.readyForBuild() {
				continue
			}
			if m.UID == "" || p.Spec.NodeName == "" || net.ParseIP(st.PodIP) == nil || net.ParseIP(st.HostIP) == nil {
				return durable.WorkerSnapshot{}, errors.New("incomplete Ready worker")
			}
			result.Ready = append(result.Ready, durable.ExecutorWorker{UID: m.UID, Node: p.Spec.NodeName, NodeIP: st.HostIP, Addr: "tcp://" + net.JoinHostPort(st.PodIP, strconv.Itoa(d.Port)), WorkerLimit: d.WorkerLimit, NodeLimit: d.NodeLimit})
		}
		if page.Metadata.Continue == "" {
			return result, nil
		}
		q.Set("continue", page.Metadata.Continue)
	}
}

// Replace both halves of the scheduling view together. Never mutate a map
// held by an in-flight claim, including when a pod IP gets reused.
func (x *buildExecutor) installWorkers(workers []durable.ExecutorWorker) {
	ids := make(map[string]string, len(workers))
	addrs := make([]*buildkitAddr, 0, len(workers))
	for _, w := range workers {
		ids[w.Addr] = w.UID
		addrs = append(addrs, &buildkitAddr{addr: w.Addr, nodeIP: w.NodeIP})
	}
	if maps.Equal(x.workerIDs, ids) {
		return
	} // only the discovery loop writes
	pool := newAddrPool(addrs, 1)
	x.inventoryMu.Lock()
	x.pool, x.workerIDs = pool, ids
	x.inventoryMu.Unlock()
	durableDiagnosticf("worker inventory updated owner=%s workers=%d\n", x.owner, len(ids))
}

// Use a consistent API read, not a kubelet projection which can lag on one node.
func (d workerDiscovery) poolSnapshot(ctx context.Context, name string, limit int) (int, durable.WorkerSnapshot, error) {
	if name != "" {
		token, err := os.ReadFile(d.tokenFile)
		if err != nil {
			return 0, durable.WorkerSnapshot{}, err
		}
		endpoint := strings.TrimSuffix(d.endpoint, "/pods") + "/configmaps/" + url.PathEscape(name)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return 0, durable.WorkerSnapshot{}, err
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
		res, err := d.client.Do(req)
		if err != nil {
			return 0, durable.WorkerSnapshot{}, err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return 0, durable.WorkerSnapshot{}, fmt.Errorf("read limits ConfigMap: %s", res.Status)
		}
		var cm struct{ Data map[string]string }
		if err := json.NewDecoder(io.LimitReader(res.Body, 2<<20)).Decode(&cm); err != nil {
			return 0, durable.WorkerSnapshot{}, err
		}
		cfg, err := livelimits.Parse([]byte(cm.Data["limits.json"]))
		if err != nil {
			return 0, durable.WorkerSnapshot{}, err
		}
		limit, d.WorkerLimit, d.NodeLimit = cfg.Pool, cfg.Worker, cfg.Node
	}
	workers, err := d.list(ctx)
	return limit, workers, err
}

func (x *buildExecutor) syncWorkers(ctx context.Context, s *durable.Store) error {
	e := x.cfg.Executor
	discoveryErr := s.DiscoverPool(ctx, e.pool, func(ctx context.Context) (int, durable.WorkerSnapshot, error) {
		return e.kube.poolSnapshot(ctx, os.Getenv("BUILDKIT_LIMITS_CONFIGMAP"), x.cfg.MaxConcurrency)
	})
	if discoveryErr != nil {
		durableDiagnosticf("worker discovery failed: %v\n", discoveryErr)
	}
	op, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	p, err := s.CurrentExecutorPool(op, e.pool)
	if err != nil {
		return err
	}
	if p.Limit == 0 {
		if discoveryErr != nil {
			return fmt.Errorf("no registered worker pool %q: %w", e.pool, discoveryErr)
		}
		return fmt.Errorf("no registered worker pool %q", e.pool)
	}
	x.installWorkers(p.Workers)
	return nil
}

func (x *buildExecutor) workerCandidates(key string) []string {
	x.inventoryMu.RLock()
	pool, ids := x.pool, x.workerIDs
	x.inventoryMu.RUnlock()
	order := orderedAddrSlots(pool.snapshot(), key)
	out := make([]string, 0, len(order))
	for _, s := range order {
		out = append(out, ids[s.addr.addr])
	}
	return out
}
