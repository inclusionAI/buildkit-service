package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"buildctl-batch/internal/nodepressure"
	"github.com/jackc/pgx/v5"
)

// Shadow polling stays below the 25s continuity limit without changing enforcement latency.
func pressureInterval(mode string) time.Duration {
	if mode == "shadow" {
		return 20 * time.Second
	}
	return 10 * time.Second
}

func runPressure(args []string) error {
	fs := flag.NewFlagSet("node-pressure", flag.ContinueOnError)
	mode := fs.String("mode", "shadow", "agent, shadow or enforce")
	only := fs.String("only-node", "", "restrict enforcement to one node")
	name := fs.String("agents", "", "sampler DaemonSet name")
	high := fs.Float64("stall-rate", 1000, "allocstall_normal events per second")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *mode == "agent" {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /sample", func(w http.ResponseWriter, r *http.Request) {
			x, err := nodepressure.Read("/proc")
			if err != nil {
				http.Error(w, "missing counters", 503)
				return
			}
			json.NewEncoder(w).Encode(x)
		})
		return (&http.Server{Addr: ":9127", Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second}).ListenAndServe()
	}
	if (*mode != "shadow" && *mode != "enforce") || *name == "" || !(*high > 0) {
		return errors.New("invalid node pressure settings")
	}
	var d workerDiscovery
	if err := d.initAPI(); err != nil {
		return err
	}
	var db *pgx.Conn
	if *mode == "enforce" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var err error
		db, err = pgx.Connect(ctx, os.Getenv("BUILDCTL_DURABLE_DATABASE_URL"))
		if err != nil {
			return err
		}
		defer db.Close(context.Background())
		var leader bool
		if err = db.QueryRow(ctx, "SELECT pg_try_advisory_lock(1204437221, 9020)").Scan(&leader); err != nil {
			return err
		}
		if !leader {
			return errors.New("another pressure controller is active")
		}
	}
	states := map[string]*nodepressure.State{}
	tick := time.NewTicker(pressureInterval(*mode))
	defer tick.Stop()
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
		err := d.pressureRound(ctx, *name, *only, states, *high, db)
		cancel()
		if err != nil {
			log.Printf("pressure refresh: %v", err)
		}
		if db != nil && db.IsClosed() {
			return errors.New("lost pressure writer connection")
		}
		<-tick.C
	}
}

var sampleHTTP = &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConns: 100, IdleConnTimeout: 30 * time.Second}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

type pressureResult struct {
	node, ip string
	sample   nodepressure.Sample
}

func readPressure(ctx context.Context, p discoveryPod) pressureResult {
	r := pressureResult{node: p.Spec.NodeName, ip: p.Status.HostIP}
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+net.JoinHostPort(p.Status.PodIP, "9127")+"/sample", nil)
	if err != nil {
		return r
	}
	resp, err := sampleHTTP.Do(req)
	if err != nil {
		return r
	}
	defer resp.Body.Close()
	var s nodepressure.Sample
	if resp.StatusCode == 200 && json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&s) == nil && s.Valid(time.Now()) {
		r.sample = s
	}
	return r
}

func (d workerDiscovery) pressureRound(ctx context.Context, name, only string, states map[string]*nodepressure.State, high float64, db *pgx.Conn) error {
	t, err := os.ReadFile(d.tokenFile)
	if err != nil {
		return err
	}
	token := strings.TrimSpace(string(t))
	ds, err := d.controller(ctx, token, "daemonsets", name)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "GET", d.endpoint+"?labelSelector="+url.QueryEscape("buildkit-service.io/sampler="+name), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("list samplers: %s", resp.Status)
	}
	var pods struct{ Items []discoveryPod }
	if err = json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&pods); err != nil {
		return err
	}
	ch := make(chan pressureResult, len(pods.Items))
	seen := map[string]bool{}
	for _, p := range pods.Items {
		if p.Metadata.DeletionTimestamp != nil || !p.readyForBuild() || p.Status.Phase != "Running" || net.ParseIP(p.Status.PodIP) == nil || net.ParseIP(p.Status.HostIP) == nil || seen[p.Spec.NodeName] {
			continue
		}
		for _, owner := range p.Metadata.OwnerReferences {
			if owner.Controller && owner.Kind == "DaemonSet" && owner.UID == ds.UID {
				seen[p.Spec.NodeName] = true
				go func() { ch <- readPressure(ctx, p) }()
				break
			}
		}
	}
	if len(seen) == 0 {
		return errors.New("no ready samplers")
	}
	var nodes []string
	results := map[string]pressureResult{}
	for range seen {
		r := <-ch
		if r.sample.At.IsZero() {
			log.Printf("pressure missing node=%s", r.node)
			continue
		}
		nodes = append(nodes, r.node)
		results[r.node] = r
	}
	if db == nil {
		log.Printf("pressure mode=shadow ready=%d sampled=%d", len(seen), len(nodes))
	}
	for k := range states {
		if !seen[k] {
			delete(states, k)
		}
	}
	// Retain existing holds first. A small pool may isolate one node, never its only node.
	slices.Sort(nodes)
	slices.SortStableFunc(nodes, func(a, b string) int {
		protecting := func(k string) int {
			if states[k] != nil && states[k].Protecting {
				return 1
			}
			return 0
		}
		return protecting(b) - protecting(a)
	})
	// A missed sample or a controller restart must not free a live hold.
	held := map[string]bool{}
	if db != nil {
		rows, err := db.Query(ctx, "SELECT node FROM executor_node_pressure WHERE cap >= 0 AND expires_at > now()")
		if err != nil {
			return err
		}
		active, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, n := range active {
			held[n] = true
		}
	}
	var batch pgx.Batch
	var healthy []string
	for _, n := range nodes {
		r := results[n]
		if states[n] == nil {
			states[n] = &nodepressure.State{}
		}
		cap, reason := states[n].Update(r.sample, high)
		if reason == "warmup" {
			continue
		}
		if only != "" && n != only {
			continue
		}
		if cap >= 0 {
			if !reservePressureSlot(len(seen), held, n) {
				cap = -1
				reason = "budget"
			}
		}
		if reason != "healthy" {
			log.Printf("pressure node=%s cap=%d reason=%s", n, cap, reason)
		}
		if db == nil {
			continue
		}
		if reason == "healthy" {
			healthy = append(healthy, n)
		} else {
			batch.Queue(`INSERT INTO executor_node_pressure AS g(node,node_ip,cap,expires_at)
    SELECT name,$2,$3,now()+interval '90 seconds' FROM executor_nodes WHERE name=$1
    ON CONFLICT(node) DO UPDATE SET node_ip=excluded.node_ip,cap=excluded.cap,expires_at=excluded.expires_at
    WHERE (g.node_ip,g.cap)<>(excluded.node_ip,excluded.cap) OR g.expires_at<now()+interval '60 seconds'`, n, r.ip, cap)
		}
	}
	if len(healthy) > 0 {
		batch.Queue("DELETE FROM executor_node_pressure WHERE node = ANY($1::text[])", healthy)
	}
	if batch.Len() > 0 {
		return db.SendBatch(ctx, &batch).Close()
	}
	return nil
}

// Do not spend a released slot until the next committed round.
func reservePressureSlot(ready int, held map[string]bool, node string) bool {
	limit := min(ready-1, max(1, ready/10))
	if limit <= 0 || (!held[node] && len(held) >= limit) {
		return false
	}
	held[node] = true
	return true
}
