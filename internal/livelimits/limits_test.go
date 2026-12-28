package livelimits

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestWatchWritersRejectsInvalidRetirements(t *testing.T) {
	for _, invalid := range []string{"null", "", "{}", "[true]"} {
		t.Setenv("BUILDCTL_DURABLE_RETIRED_SHARDS", invalid)
		if err := WatchWriters(t.Context(), nil); err == nil {
			t.Fatalf("accepted %q", invalid)
		}
	}
}

func TestDrainAndGrow(t *testing.T) {
	g := New(3)
	for range 3 {
		if !g.Try() {
			t.Fatal("start")
		}
	}
	g.Resize(1)
	if g.Used() != 3 || g.Try() {
		t.Fatal("shrink revoked work or admitted extra")
	}
	g.Release()
	g.Release()
	if !g.Full() || g.Try() {
		t.Fatal("must drain below target")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- g.Acquire(ctx) }()
	select {
	case <-done:
		t.Fatal("admitted too early")
	case <-time.After(20 * time.Millisecond):
	}
	g.Resize(2)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	cancel()
	if g.Acquire(ctx) == nil || g.Used() != 2 {
		t.Fatal("cancel leaked capacity")
	}
	g.Release()
	g.Release()
}
func TestContendedResize(t *testing.T) {
	g := New(3)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 300 {
				if err := g.Acquire(ctx); err != nil {
					t.Error(err)
					return
				}
				g.Release()
			}
		})
	}
	for i := range 800 {
		g.Resize(1 + i%5)
	}
	wg.Wait()
	if g.Used() != 0 {
		t.Fatal(g.Used())
	}
}
func TestProjectedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "limits")
	a := Config{12, 4, 6, 6, 2, 3, 6, 2}
	write := func(b []byte) {
		if err := os.WriteFile(path+".new", b, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".new", path); err != nil {
			t.Fatal(err)
		}
	}
	put := func(c Config) { b, _ := json.Marshal(c); write(b) }
	updates := make(chan Config, 10)
	apply := func(c Config) { updates <- c }
	if watch(t.Context(), path, time.Millisecond, apply) == nil {
		t.Fatal("missing initial file")
	}
	put(a)
	if err := watch(t.Context(), path, time.Millisecond, apply); err != nil {
		t.Fatal(err)
	}
	if <-updates != a {
		t.Fatal("initial")
	}
	bad := a
	bad.Export = 0
	put(bad)
	select {
	case <-updates:
		t.Fatal("bad update")
	case <-time.After(25 * time.Millisecond):
	}
	a.Upload = 123
	put(a)
	select {
	case got := <-updates:
		if got != a {
			t.Fatal(got)
		}
	case <-time.After(time.Second):
		t.Fatal("valid update after rejected file")
	}
}

func TestLiveDirectoryValidation(t *testing.T) {
	for _, bad := range []string{`{}`, `{"a":false}`, `{"a.b":true}`, `{"a":null,"b":true}`, `{"host:9000":true}`} {
		if _, err := ParseDirectory([]byte(bad)); err == nil {
			t.Fatal(bad)
		}
	}
	if v, err := ParseDirectory([]byte(`{"a":true,"b":false}`)); err != nil || len(v) != 2 || !v["a"] || v["b"] {
		t.Fatal(v, err)
	}
}
