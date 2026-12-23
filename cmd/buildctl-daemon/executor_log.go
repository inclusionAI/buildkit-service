package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"buildctl-batch/internal/durable"
	"buildctl-batch/internal/livelimits"
	"golang.org/x/sync/semaphore"
)

const executorLogIO = 4
const logStreamSlack = 32 // Allow completed attempts to flush asynchronously.

const executorLogChunk = 64 << 10
const executorLogQueueBytes = 32 << 20

type executorLogStore interface {
	FinishExecutionLog(context.Context, *durable.ExecutionLease, bool) error
	ReserveExecutionLog(context.Context, *durable.ExecutionLease, int64) (string, error)
	AppendExecutionLog(context.Context, *durable.ExecutionLease, int64, durable.FileRef) error
}

// Queues and persistence belong to the executor lifetime, independently of a Solve
// context or worker lease. At most four log operations compete for DB/shard I/O.
type executorLogs struct {
	store   executorLogStore
	ctx     context.Context
	cancel  context.CancelFunc
	streams *livelimits.Gate
	ioSlots chan struct{}
	bytes   *semaphore.Weighted
	wg      sync.WaitGroup
}

func newExecutorLogs(concurrency int, store executorLogStore) *executorLogs {
	ctx, cancel := context.WithCancel(context.Background())
	return &executorLogs{store: store, ctx: ctx, cancel: cancel, streams: livelimits.New(concurrency + logStreamSlack),
		ioSlots: make(chan struct{}, executorLogIO), bytes: semaphore.NewWeighted(executorLogQueueBytes)}
}

// Called after the executor has stopped starting attempts.
func (p *executorLogs) shutdown() {
	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
	p.cancel()
	<-done
}

type logRecord struct {
	raw    []byte
	fields map[string]any
	charge int64
}

type executorLog struct {
	pool    *executorLogs
	records chan logRecord
	partial atomic.Bool
}

func (p *executorLogs) start(files executorFiles, lease *durable.ExecutionLease) *executorLog {
	w := &executorLog{pool: p}
	if !p.streams.Try() {
		return w // Unconfirmed logs are reported as partial by default.
	}
	w.records = make(chan logRecord, 128)
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer p.streams.Release()
		sink := logChunkWriter{stream: w, store: p.store, files: files, lease: lease}
		w.consume(&sink)
	}()
	return w
}

func (w *executorLog) enqueue(r logRecord) {
	select {
	case w.records <- r:
	default:
		w.partial.Store(true)
		w.pool.bytes.Release(r.charge)
	}
}

func (w *executorLog) reserve(size int) (int64, bool) {
	// Include the projected record, map and channel bookkeeping in the byte budget.
	n := int64(size) + 1024
	if w.records == nil || n > 1<<20 || !w.pool.bytes.TryAcquire(n) {
		w.partial.Store(true)
		return 0, false
	}
	return n, true
}

func (w *executorLog) record(fields map[string]any, size int) {
	if charge, ok := w.reserve(size); ok {
		w.enqueue(logRecord{fields: fields, charge: charge})
	}
}

func (w *executorLog) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		size := min(len(p), executorLogChunk)
		charge, ok := w.reserve(size)
		if !ok {
			break
		}
		w.enqueue(logRecord{raw: bytes.Clone(p[:size]), charge: charge})
		p = p[size:]
	}
	return n, nil
}

func (w *executorLog) close() {
	if w.records != nil {
		close(w.records)
	}
}

// JSON encoding, batching, retries and the final flush all run off the build path.
func (w *executorLog) consume(sink *logChunkWriter) {
	buf := bufio.NewWriterSize(sink, executorLogChunk)
	enc := json.NewEncoder(buf)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case r, ok := <-w.records:
			if !ok {
				_ = buf.Flush()
				_ = sink.background(func(ctx context.Context) error {
					return sink.store.FinishExecutionLog(ctx, sink.lease, !w.partial.Load())
				})
				return
			}
			if r.fields != nil {
				if err := enc.Encode(r.fields); err != nil {
					w.partial.Store(true)
				}
			} else {
				_, _ = buf.Write(r.raw)
			}
			w.pool.bytes.Release(r.charge)
		case <-ticker.C:
			_ = buf.Flush()
		}
	}
}

type logChunkWriter struct {
	stream *executorLog
	store  executorLogStore
	files  executorFiles
	lease  *durable.ExecutionLease
	seq    int64
}

func (s *logChunkWriter) background(write func(context.Context) error) error {
	p := s.stream.pool
	select {
	case p.ioSlots <- struct{}{}:
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
	defer func() { <-p.ioSlots }()
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if p.ctx.Err() != nil {
			return p.ctx.Err()
		}
		ctx, cancel := context.WithTimeout(p.ctx, 5*time.Second)
		err = write(ctx)
		cancel()
		if err == nil || errors.Is(err, durable.ErrLeaseLost) || errors.Is(err, durable.ErrKeyConflict) {
			break
		}
		if attempt < 2 && !waitRetryInterval(p.ctx, time.Duration(attempt+1)*100*time.Millisecond) {
			break
		}
	}
	return err
}

func (s *logChunkWriter) Write(data []byte) (int, error) {
	n := len(data)
	for len(data) > 0 {
		part := data[:min(len(data), executorLogChunk)]
		var key string
		var ref durable.FileRef
		var release func()
		files := s.files
		if f, ok := files.(*durable.RemoteFleet); ok {
			pinned, done := f.PinWriter()
			files, release = pinned, done
		}
		err := s.background(func(ctx context.Context) error {
			var err error
			if key == "" {
				key, err = s.store.ReserveExecutionLog(ctx, s.lease, s.seq)
				if err != nil {
					return err
				}
			}
			if ref.Key == "" {
				ref, err = files.PutLogChunk(ctx, key, bytes.NewReader(part), int64(len(part)))
				if err != nil {
					return err
				}
			}
			// Retry an ambiguous index commit with the same object and sequence.
			return s.store.AppendExecutionLog(ctx, s.lease, s.seq, ref)
		})
		if release != nil {
			release()
		}
		if err != nil {
			s.stream.partial.Store(true)
		}
		s.seq++
		data = data[len(part):]
	}
	return n, nil
}

// Process diagnostics are also best effort. A blocked stderr must not stall a
// Solve callback, a claim loop, or the removal of a completed input directory.
type durableDiagnostic struct {
	format string
	args   []any
}

var durableDiagnostics = sync.OnceValue(func() chan durableDiagnostic {
	queue := make(chan durableDiagnostic, 128)
	go func() {
		for message := range queue {
			fmt.Fprintf(os.Stderr, message.format, message.args...)
		}
	}()
	return queue
})

func durableDiagnosticf(format string, args ...any) {
	select {
	case durableDiagnostics() <- durableDiagnostic{format, args}:
	default:
	}
}
