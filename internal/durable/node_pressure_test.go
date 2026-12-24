package durable

import (
	"errors"
	"testing"
	"time"
)

func TestPressureGate(t *testing.T) {
	ctx := t.Context()
	s := openTestStore(t, testDSN(t))
	a := ExecutorWorker{UID: "a", Addr: "tcp://10.0.0.1:9094", Node: "node", NodeIP: "10.0.1.1", WorkerLimit: 4, NodeLimit: 4}
	b := a
	b.UID = "b"
	b.Node = "other"
	b.NodeIP = "10.0.1.2"
	b.Addr = "tcp://10.0.0.2:9094"
	if err := s.RegisterExecutorPool(ctx, ExecutorPool{Name: "p", Limit: 8, Workers: []ExecutorWorker{a, b}}); err != nil {
		t.Fatal(err)
	}
	sql := func(q string) {
		t.Helper()
		if _, e := s.pool.Exec(ctx, q); e != nil {
			t.Fatal(e)
		}
	}
	claim := func(want string, order ...string) {
		t.Helper()
		id := executorBuild(t, s, "scope", "oci", false, 0)
		lease, err := s.ClaimExecution(ctx, "scope", id, "o", "p", order, time.Minute)
		if want == "" {
			if !errors.Is(err, ErrNoExecution) {
				t.Fatal(lease, err)
			}
			return
		}
		if err != nil || lease.Worker.UID != want {
			t.Fatal(lease, err)
		}
	}
	sql("INSERT INTO executor_node_pressure VALUES('node','10.0.1.1',-1,now()+interval '90 seconds')")
	claim("b", "a", "b")
	sql("DELETE FROM executor_node_pressure")
	claim("a", "a")
	sql("INSERT INTO executor_node_pressure VALUES('node','10.0.1.1',0,now()+interval '90 seconds')")
	claim("b", "a", "b")
	claim("", "a")
	sql("UPDATE executor_node_pressure SET cap=1")
	claim("", "a")
	sql("UPDATE executor_node_pressure SET cap=2")
	claim("a", "a", "b")
	sql("UPDATE executor_node_pressure SET cap=0,expires_at=now()-interval '1 second'")
	claim("a", "a")
	sql("UPDATE executor_node_pressure SET node_ip='10.0.0.3',expires_at=now()+interval '90 seconds'")
	claim("a", "a")
}

func TestUpgradeNodePressure(t *testing.T) {
	dsn := testDSN(t)
	s := openTestStore(t, dsn)
	ctx := t.Context()
	if _, err := s.pool.Exec(ctx, `DROP TABLE executor_node_pressure;
 DELETE FROM schema_migrations WHERE version=23;
 INSERT INTO executor_nodes(name,capacity) VALUES('old',160)`); err != nil {
		t.Fatal(err)
	}
	s.Close()
	for i := 0; i < 2; i++ {
		upgraded := openTestStore(t, dsn)
		var capacity int
		err := upgraded.pool.QueryRow(ctx, `SELECT n.capacity FROM executor_nodes n LEFT JOIN executor_node_pressure p ON p.node=n.name WHERE n.name='old' AND p.cap IS NULL`).Scan(&capacity)
		upgraded.Close()
		if err != nil || capacity != 160 {
			t.Fatal(err, capacity)
		}
	}
}
