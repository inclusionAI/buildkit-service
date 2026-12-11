// Command buildctl-filestore runs a single internal file shard on its own persistent volume.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/inclusionAI/buildkit-service/internal/durable"
)

func main() {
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
	handler, err := durable.NewShardHandler(shard, os.Getenv("BUILDKIT_FILESTORE_TOKEN"), *maxBytes, *slots)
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
