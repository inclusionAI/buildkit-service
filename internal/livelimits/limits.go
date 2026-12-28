// Package livelimits adjusts admission without revoking work already admitted.
package livelimits

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"regexp"
	"sync"
	"sync/atomic"
	"time"
)

type Config struct {
	Pool        int `json:"poolConcurrency"`
	Upload      int `json:"uploadConcurrency"`
	Execution   int `json:"executorConcurrency"`
	Export      int `json:"exportConcurrency"`
	Publication int `json:"publicationConcurrency"`
	Worker      int `json:"workerConcurrency"`
	Node        int `json:"nodeConcurrency"`
	Shard       int `json:"shardConcurrency"`
}

func Parse(data []byte) (Config, error) {
	var c Config
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if !json.Valid(data) || dec.Decode(&c) != nil {
		return Config{}, errors.New("invalid concurrency configuration")
	}
	for _, v := range []int{c.Pool, c.Upload, c.Execution, c.Export, c.Publication, c.Worker, c.Node, c.Shard} {
		if v < 1 || v > 2147483647 {
			return Config{}, errors.New("concurrency must be a positive int32")
		}
	}
	return c, nil
}

// The projected directory is atomically replaced by kubelet. Reopen on each tick.
// One daemon per process. Publish only after a callback commits the change.
var appliedLimits atomic.Pointer[Config]
var appliedDirectory atomic.Pointer[map[string]bool]
var appliedRetired atomic.Pointer[[]string]

func Applied() map[string]any {
	return map[string]any{"limits": appliedLimits.Load(), "shards": appliedDirectory.Load(), "twoPhaseWrites": true, "retiredShards": appliedRetired.Load()}
}

func Watch(ctx context.Context, apply func(Config)) error {
	if os.Getenv("BUILDKIT_LIMITS_CONFIGMAP") == "" {
		return nil
	}
	return watch(ctx, "/etc/buildkit-limits/limits.json", 5*time.Second, apply)
}
func watch(ctx context.Context, path string, interval time.Duration, apply func(Config)) error {
	return watchFile(ctx, path, interval, func(b []byte) error {
		c, err := Parse(b)
		if err != nil {
			return err
		}
		apply(c)
		appliedLimits.Store(&c)
		log.Printf("applied concurrency limits %+v", c)
		return nil
	})
}

func WatchDirectory(ctx context.Context, apply func(map[string]bool) error) error {
	return watchDirectory(ctx, "shards.json", apply)
}

// Retirements require an entry rollout. Validate them against every routing
// revision so a stale tombstone can never silently exclude a new writer.
func WatchWriters(ctx context.Context, apply func(map[string]bool, ...string) error) error {
	var retired []string
	if raw, ok := os.LookupEnv("BUILDCTL_DURABLE_RETIRED_SHARDS"); ok {
		if json.Unmarshal([]byte(raw), &retired) != nil || retired == nil {
			return errors.New("invalid retired shard list")
		}
	}
	return watchDirectory(ctx, "writers.json", func(shards map[string]bool) error {
		if err := apply(shards, retired...); err != nil {
			return err
		}
		appliedRetired.Store(&retired)
		return nil
	})
}

func watchDirectory(ctx context.Context, name string, apply func(map[string]bool) error) error {
	return watchFile(ctx, "/etc/buildkit-limits/"+name, 5*time.Second, func(b []byte) error {
		v, err := ParseDirectory(b)
		if err != nil {
			return err
		}
		if err = apply(v); err != nil {
			return err
		}
		appliedDirectory.Store(&v)
		log.Printf("applied shard directory %s", b)
		return nil
	})
}

func ParseDirectory(b []byte) (map[string]bool, error) {
	var raw map[string]*bool
	if json.Unmarshal(b, &raw) != nil || len(raw) == 0 {
		return nil, errors.New("invalid shard directory")
	}
	writers := 0
	result := make(map[string]bool, len(raw))
	for id, w := range raw {
		if !idPattern.MatchString(id) || w == nil {
			return nil, errors.New("invalid shard id or writable flag")
		}
		result[id] = *w
		if *w {
			writers++
		}
	}
	if writers == 0 {
		return nil, errors.New("at least one writable shard is required")
	}
	return result, nil
}

var idPattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

func watchFile(ctx context.Context, path string, interval time.Duration, apply func([]byte) error) error {
	var last []byte
	read := func() error {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if last != nil && bytes.Equal(last, data) {
			return nil
		}
		if err = apply(data); err != nil {
			return err
		}
		last = data
		return nil
	}
	if err := read(); err != nil {
		return err
	}
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		failed := false
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				err := read()
				if err != nil && !failed {
					log.Printf("keeping last configuration for %s: %v", path, err)
				}
				failed = err != nil
			}
		}
	}()
	return nil
}

// Gate tracks active reservations across resizes. No allocation on the uncontended path.
type Gate struct {
	mu          sync.Mutex
	limit, used int
	changed     chan struct{}
}

func New(limit int) *Gate  { return &Gate{limit: limit} }
func (g *Gate) Used() int  { g.mu.Lock(); defer g.mu.Unlock(); return g.used }
func (g *Gate) Full() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.used >= g.limit }
func (g *Gate) Try() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.used >= g.limit {
		return false
	}
	g.used++
	return true
}
func (g *Gate) Acquire(ctx context.Context) error {
	for {
		g.mu.Lock()
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return err
		}
		if g.used < g.limit {
			g.used++
			g.mu.Unlock()
			return nil
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		ch := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}
func (g *Gate) wake() {
	if g.used < g.limit && g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
}
func (g *Gate) Resize(n int) { g.mu.Lock(); defer g.mu.Unlock(); g.limit = n; g.wake() }
func (g *Gate) Release()     { g.mu.Lock(); defer g.mu.Unlock(); g.used--; g.wake() }
