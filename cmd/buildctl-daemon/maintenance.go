package main

import (
	"buildctl-batch/internal/livelimits"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
)

func maintenance(dir string) (bool, error) {
	_, err := os.Stat(filepath.Join(dir, ".maintenance"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (x *buildExecutor) drainStatus(w http.ResponseWriter, r *http.Request) {
	paused, err := maintenance(x.cfg.WorkDir)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	active := x.active.Load()
	logs := x.logs.streams.Used()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"applied": livelimits.Applied(), "owner": x.owner, "draining": paused, "active": active, "logs": logs, "replaceable": paused && active == 0 && logs == 0})
}

// Only reachable through local process execution (kubectl exec); no mutating HTTP route.
// Refuse a stale command targeting a replacement Pod with a recycled name.
func maintenanceCommand(args []string) error {
	if len(args) < 2 || args[0] == "" || args[0] != os.Getenv("BUILDKIT_OPS_UID") {
		return errors.New("missing or stale maintenance Pod UID")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entry := os.Getenv("BUILDCTL_DAEMON_TOKEN") != ""
	switch args[1] {
	case "worker", "shard", "pool":
		if len(args) != 3 {
			return errors.New("expected inventory key")
		}
		conn, err := pgx.Connect(ctx, os.Getenv("BUILDCTL_DURABLE_DATABASE_URL"))
		if err != nil {
			return errors.New("maintenance database unavailable")
		}
		defer conn.Close(ctx)
		result, err := inventoryStatus(ctx, conn, args[1], args[2])
		if err != nil {
			return fmt.Errorf("maintenance query: %w", err)
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	case "cordon", "drain", "resume", "status":
	default:
		return errors.New("unknown maintenance operation")
	}
	endpoint := "http://127.0.0.1:8081/drain-status"
	if entry {
		endpoint = "http://127.0.0.1:8080/v1/drain-status"
	}
	status := func() (map[string]any, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, err
		}
		if entry {
			req.Header.Set("Authorization", "Bearer "+os.Getenv("BUILDCTL_DAEMON_TOKEN"))
		}
		client := http.Client{Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("drain status unavailable: %s", res.Status)
		}
		var v map[string]any
		err = json.NewDecoder(res.Body).Decode(&v)
		return v, err
	}
	const marker = "/data/work/.maintenance"
	const cordon = "/data/work/.cordoned"
	switch args[1] {
	case "cordon", "drain":
		if _, err := status(); err != nil {
			return err
		}
		path := marker
		if args[1] == "cordon" {
			if !entry {
				return errors.New("cordon is only valid for entry")
			}
			path = cordon
		}
		if err := os.WriteFile(path, nil, 0600); err != nil {
			return err
		}
	case "resume":
		for _, path := range []string{marker, cordon} {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	v, err := status()
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(v)
}

// A single snapshot covers pool membership, unfinished attempts and unresolved
// remote work. Historical worker rows alone are never proof of membership.
func inventoryStatus(ctx context.Context, c *pgx.Conn, kind, key string) (map[string]int64, error) {
	var sql string
	switch kind {
	case "worker":
		sql = `SELECT json_build_object(
 'known',(SELECT count(*) FROM executor_workers WHERE uid=$1),
 'memberships',(SELECT count(*) FROM executor_pool_workers WHERE worker=$1),
 'active',(SELECT count(*) FROM execution_attempts WHERE worker=$1 AND finished_at IS NULL),
 'suspects',(SELECT count(*) FROM execution_suspects WHERE worker=$1),
 'solves',(SELECT count(*) FROM execution_solves s JOIN execution_attempts a USING(build_id,generation) WHERE a.worker=$1 AND s.finished_at IS NULL))`
	case "shard":
		sql = `SELECT json_build_object(
 'inputs',(SELECT count(*) FROM builds WHERE file_store_id=$1),
 'logs',(SELECT count(*) FROM build_log_chunks WHERE file_store_id=$1),
 'gc',(SELECT count(*) FROM durable_file_gc WHERE file_store_id=$1),
 'uploads',(SELECT count(*) FROM uploads WHERE file_store_id=$1))`
	case "pool":
		sql = `SELECT json_build_object('pool',p.capacity,'members',count(w.uid),
 'worker_min',coalesce(min(w.capacity),0),'worker_max',coalesce(max(w.capacity),0),
 'node_min',coalesce(min(n.capacity),0),'node_max',coalesce(max(n.capacity),0))
 FROM executor_pools p LEFT JOIN executor_pool_workers m ON m.pool=p.name
 LEFT JOIN executor_workers w ON w.uid=m.worker LEFT JOIN executor_nodes n ON n.name=w.node
 WHERE p.name=$1 GROUP BY p.capacity`
	default:
		return nil, errors.New("invalid inventory query")
	}
	var v map[string]int64
	err := c.QueryRow(ctx, sql, key).Scan(&v)
	return v, err
}
