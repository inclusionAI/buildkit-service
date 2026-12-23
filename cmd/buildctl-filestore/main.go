// Command buildctl-filestore runs a single internal file shard on its own persistent volume.
package main

import (
	"buildctl-batch/internal/livelimits"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"buildctl-batch/internal/durable"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "maintenance-status" {
		req, err := http.NewRequest(http.MethodGet, "http://127.0.0.1:9011/maintenance-status", nil)
		if err != nil {
			log.Fatal(err)
		}
		req.Header.Set("X-Buildkit-Shard", os.Getenv("BUILDKIT_LIVE_SHARD_ID"))
		req.Header.Set("Authorization", "Bearer "+os.Getenv("BUILDKIT_FILESTORE_TOKEN"))
		c := http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		resp, err := c.Do(req)
		if err != nil {
			log.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			log.Fatal(resp.Status)
		}
		if _, err = io.CopyN(os.Stdout, resp.Body, 1<<20); err != io.EOF {
			log.Fatal("invalid maintenance response")
		}
		return
	}
	listen := flag.String("listen", "127.0.0.1:9011", "private HTTP listen address")
	id := flag.String("id", "", "stable shard ID")
	dir := flag.String("dir", "", "exclusive persistent directory")
	budget := flag.Int64("inflight-bytes", 1<<30, "concurrent upload byte budget")
	minFree := flag.Int64("min-free-bytes", 64<<20, "minimum free space to preserve on this shard volume")
	maxBytes := flag.Int64("max-object-bytes", 512<<20, "maximum size per object")
	slots := flag.Int("max-concurrent", 16, "maximum concurrent object operations")
	timeout := flag.Duration("request-timeout", 30*time.Minute, "maximum request duration")
	cert := flag.String("tls-cert", "", "optional server certificate")
	key := flag.String("tls-key", "", "server certificate private key")
	flag.Parse()
	if *dir == "" || *id == "" || *budget <= 0 || *timeout <= 0 || (*cert == "") != (*key == "") {
		log.Fatal("provide -dir, -id, positive limits and matching TLS options")
	}
	shard, err := durable.NewShard(*id, *dir, durable.WithShardBudget(*budget), durable.WithShardMinFreeBytes(*minFree))
	if err != nil {
		log.Fatal(err)
	}
	gate := livelimits.New(*slots)
	if err := livelimits.Watch(context.Background(), func(c livelimits.Config) { gate.Resize(c.Shard) }); err != nil {
		log.Fatal(err)
	}
	var writable atomic.Bool
	writable.Store(true)
	if liveID := os.Getenv("BUILDKIT_LIVE_SHARD_ID"); liveID != "" {
		if liveID != *id {
			log.Fatal("live shard identity mismatch")
		}
		if err := livelimits.WatchDirectory(context.Background(), func(dir map[string]bool) error {
			writable.Store(dir[liveID])
			return nil
		}); err != nil {
			log.Fatal(err)
		}
	}
	handler, err := durable.NewShardHandlerWithWriteGate(shard, os.Getenv("BUILDKIT_FILESTORE_TOKEN"), *maxBytes, gate, writable.Load)
	if err != nil {
		log.Fatal(err)
	}
	owner, err := claimVolume(*dir, *id)
	if err != nil {
		log.Fatal(err)
	}
	defer owner.Close()
	server := &http.Server{
		Addr: *listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: *timeout, WriteTimeout: *timeout, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
	}
	fmt.Fprintf(os.Stderr, "serving shard %s on %s\n", *id, *listen)
	if *cert != "" {
		log.Fatal(server.ListenAndServeTLS(*cert, *key))
	}
	log.Fatal(server.ListenAndServe())
}
