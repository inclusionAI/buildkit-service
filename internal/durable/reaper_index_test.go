package durable

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

type reapPlanNode struct {
	NodeType     string         `json:"Node Type"`
	RelationName string         `json:"Relation Name"`
	IndexName    string         `json:"Index Name"`
	Plans        []reapPlanNode `json:"Plans"`
}

type reapPlan struct {
	Plan          reapPlanNode `json:"Plan"`
	ExecutionTime float64      `json:"Execution Time"`
}

func truncBytes(b []byte, n int) string {
	if len(b) > n {
		return string(b[:n]) + "..."
	}
	return string(b)
}

// Check each expiry predicate against a populated and analyzed table. Each query should use
// its partial index rather than scan retained jobs.
func TestReapCandidateArmsUsePartialIndexes(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, testDSN(t))
	if _, err := store.pool.Exec(ctx, `INSERT INTO uploads (build_id, state, file_store_id, object_key, reserved_bytes, reserved_at, expires_at)
		SELECT 'reap-bench-'||g, 'committed', 'bench', 'bench/'||g, 1, now(), now()+interval '1 hour' FROM generate_series(1,200000) g`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `INSERT INTO builds (id, upload_id, state, entry_scope, file_store_id, object_key, file_bytes, sha256, image, routed_target, mode, image_type, push, deadline_at, created_at,
			execution_owner, lease_until)
		SELECT 'reap-bench-'||g, 'reap-bench-'||g,
			CASE WHEN g BETWEEN 11 AND 15 THEN 'queued' ELSE 'running' END,
			'reap-bench', 'bench', 'bench/'||g, 1, 'sha', 'img', 'img', 'default_mode', 'nydus', false,
			CASE WHEN g BETWEEN 11 AND 15 THEN now()-interval '1 second' ELSE now()+interval '1 hour' END,
			now(),
			CASE WHEN g BETWEEN 11 AND 15 THEN NULL ELSE 'owner' END,
			CASE WHEN g BETWEEN 11 AND 15 THEN NULL WHEN g<=10 THEN now()-interval '1 second' ELSE now()+interval '1 hour' END
		FROM generate_series(1,200000) g`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, "ANALYZE builds"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, sql, index string
	}{
		{"lease arm", reapLeaseCandidatesSQL, "builds_reap_lease"},
		{"deadline arm", reapDeadlineCandidatesSQL, "builds_reap_deadline"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := store.pool.Query(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+tc.sql, "reap-bench", false, 1024, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			if !rows.Next() {
				t.Fatalf("no explain output: %v", rows.Err())
			}
			raw := rows.RawValues()[0]
			var plans []reapPlan
			if err := json.Unmarshal(raw, &plans); err != nil {
				t.Fatal(err)
			}
			if len(plans) != 1 {
				t.Fatalf("unexpected explain rows: %d", len(plans))
			}
			if plans[0].ExecutionTime > 100 {
				out, _ := json.MarshalIndent(plans[0], "", " ")
				t.Fatalf("candidate scan took %.1fms: %s", plans[0].ExecutionTime, truncBytes(out, 2400))
			}
			var seqOnBuilds, usedIndex bool
			var walk func(n reapPlanNode)
			walk = func(n reapPlanNode) {
				if n.NodeType == "Seq Scan" && n.RelationName == "builds" {
					seqOnBuilds = true
				}
				if n.IndexName == tc.index {
					usedIndex = true
				}
				for _, child := range n.Plans {
					walk(child)
				}
			}
			walk(plans[0].Plan)
			if seqOnBuilds {
				out, _ := json.MarshalIndent(plans[0], "", " ")
				t.Fatalf("%s still seq-scans builds: %s", tc.name, truncBytes(out, 2400))
			}
			if !usedIndex {
				t.Fatalf("%s did not use %s", tc.name, tc.index)
			}
		})
	}
}
