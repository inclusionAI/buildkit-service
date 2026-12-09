package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/inclusionAI/buildkit-service/internal/builddaemon"
	"github.com/inclusionAI/buildkit-service/pkg/telemetry"
	cli "github.com/urfave/cli/v2"
)

type daemonRunner func(context.Context, builddaemon.Config) error

func runCommand(args []string, stderr io.Writer, run daemonRunner) int {
	app := newDaemonApp(run)
	if err := app.Run(args); err != nil {
		fmt.Fprintf(stderr, "buildctl-daemon: %v\n", err)
		return 1
	}
	return 0
}

func newDaemonApp(run daemonRunner) *cli.App {
	defaults := builddaemon.DefaultConfig()
	return &cli.App{
		Name:  "buildctl-daemon",
		Usage: "HTTP API daemon for direct BuildKit image builds",
		Flags: append(builddaemon.ExecutorFlags(), []cli.Flag{

			&cli.BoolFlag{Name: "durable-entry", Usage: "serve the shared PostgreSQL-backed build intake without starting workers"},
			&cli.StringFlag{Name: "durable-scope", Value: "durable", Usage: "shared durable entry scope"},
			&cli.Int64Flag{Name: "durable-max-queued-builds", Value: 1000, Usage: "database-wide upper bound for nonterminal builds and upload reservations; set both queue limits to 0 to disable database-wide queue quotas"},
			&cli.Int64Flag{Name: "durable-max-queued-bytes", Value: 128 << 30, Usage: "database-wide upper bound for nonterminal build input bytes and upload reservations; set both queue limits to 0 to disable database-wide queue quotas"},
			&cli.DurationFlag{Name: "durable-sync-wait-ttl", Value: 30 * time.Second, Usage: "cancel an unfinished synchronous build if its waiting HTTP owner stops renewing"},
			&cli.DurationFlag{Name: "durable-max-build-time", Value: 24 * time.Hour, Usage: "maximum accepted build duration including queue, retries and Solve"},
			&cli.DurationFlag{Name: "durable-upload-timeout", Value: 15 * time.Minute, Usage: "maximum wall clock for receiving a durable multipart request body"},
			&cli.IntFlag{Name: "durable-min-sync-replicas", Usage: "minimum synchronously flushed PostgreSQL standbys required for durable intake"},
			&cli.IntFlag{Name: "durable-upload-concurrency", Value: 8, Usage: "maximum uploads being received by this durable entry"},
			&cli.IntFlag{Name: "db-max-conns", Usage: "maximum PostgreSQL pool connections per process; 0 keeps the library default"},
			&cli.Int64Flag{Name: "input-budget-bytes", Usage: "input disk budget in bytes"},
			&cli.StringFlag{Name: "listen", Value: defaults.Listen, Usage: "HTTP listen address"},
			&cli.StringFlag{Name: "buildkitd-addr", Value: defaults.BuildkitdAddrs, Usage: "comma-separated buildkitd addresses"},
			&cli.StringFlag{Name: "auth-token", Usage: "Bearer token required for /v1 APIs; empty disables auth"},
			&cli.StringFlag{Name: "auth-token-file", Usage: "read the Bearer token from a file; mutually exclusive with --auth-token"},
			&cli.StringFlag{Name: "work-dir", Value: defaults.WorkDir, Usage: "directory for uploaded archives, extracted contexts, and logs"},
			&cli.StringFlag{Name: "default-mode", Value: defaults.DefaultMode, Usage: "build mode used when requests omit the mode form field"},
			&cli.StringFlag{Name: "modes-json", Usage: "JSON object mapping build mode names to concurrency and routingEnabled settings; empty preserves legacy scheduling"},
			&cli.StringFlag{Name: "routing-targets-json", Usage: "JSON array of 2-32 registry prefixes available to routing-enabled build modes"},
			&cli.DurationFlag{Name: "keep-ttl", Value: defaults.KeepTTL, Usage: "duration to keep finished task status and logs before deleting them from memory and disk"},
			&cli.StringFlag{Name: "pprof-listen", Usage: "optional pprof listen address, for example 0.0.0.0:6060", EnvVars: []string{"BUILDCTL_DAEMON_PPROF_SERVER"}},
			&cli.Int64Flag{Name: "max-log-bytes", Value: defaults.MaxLogBytes, Usage: "maximum bytes stored per build log and returned by status APIs"},
			&cli.Int64Flag{Name: "max-request-bytes", Value: defaults.MaxRequestBytes, Usage: "maximum multipart build request size"},
			&cli.Int64Flag{Name: "max-extracted-bytes", Value: defaults.MaxExtractedBytes, Usage: "maximum total uncompressed size of an uploaded build context"},
			&cli.IntFlag{Name: "max-archive-files", Value: defaults.MaxArchiveFiles, Usage: "maximum number of entries in an uploaded build context"},
			&cli.IntFlag{Name: "max-retained-tasks", Value: defaults.MaxRetainedTasks, Usage: "maximum queued, running, and retained tasks"},
			&cli.Int64Flag{Name: "max-work-dir-bytes", Value: defaults.MaxWorkDirBytes, Usage: "maximum total bytes retained under work-dir"},
			&cli.DurationFlag{Name: "upload-read-timeout", Value: defaults.UploadReadTimeout, Usage: "deadline for reading a multipart build request body"},
			&cli.IntFlag{Name: "addr-concurrency", Value: defaults.AddrConcurrency, Usage: "maximum concurrent builds per buildkitd address"},
			&cli.IntFlag{Name: "max-concurrency", Usage: "maximum concurrent builds across all buildkitd addresses; extra tasks wait in queue; 0 disables the global limit"},
			&cli.Uint64Flag{Name: "rlimit-nofile", Usage: "raise RLIMIT_NOFILE to this value before serving; 0 keeps the runtime default"},
			&cli.DurationFlag{Name: "registry-check-timeout", Value: defaults.RegistryTimeout, Usage: "timeout for HEAD image existence checks"},
			&cli.StringFlag{Name: "registry-check-host-rules", Usage: "semicolon-separated registry=network-host|token-host rules; empty disables checks"},
			&cli.IntFlag{Name: "registry-check-concurrency", Value: defaults.RegistryChecks, Usage: "maximum concurrent HEAD image checks"},
			&cli.StringFlag{Name: "tlscacert", Usage: "CA certificate for buildkitd TLS"},
			&cli.StringFlag{Name: "tlscert", Usage: "client certificate for buildkitd TLS"},
			&cli.StringFlag{Name: "tlskey", Usage: "client key for buildkitd TLS"},
			&cli.StringFlag{Name: "tlsdir", Usage: "directory containing ca.pem, cert.pem, key.pem for buildkitd TLS"},
			&cli.StringFlag{Name: "tlsservername", Usage: "server name for buildkitd TLS verification"},
		}...),
		Action: func(c *cli.Context) error {
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			shutdown, err := telemetry.Start(ctx, "buildctl-daemon")
			if err != nil {
				return err
			}
			defer shutdown()
			return run(ctx, configFromCLI(c))
		},
	}
}

func configFromCLI(c *cli.Context) builddaemon.Config {
	checks := c.Int("registry-check-concurrency")
	if c.Bool("durable-entry") && !c.IsSet("registry-check-concurrency") {
		checks = 512
	}
	cfg := builddaemon.Config{
		Listen:             c.String("listen"),
		BuildkitdAddrs:     c.String("buildkitd-addr"),
		AuthToken:          c.String("auth-token"),
		AuthTokenFile:      c.String("auth-token-file"),
		WorkDir:            c.String("work-dir"),
		DefaultMode:        c.String("default-mode"),
		ModesJSON:          c.String("modes-json"),
		RoutingTargetsJSON: c.String("routing-targets-json"),
		KeepTTL:            c.Duration("keep-ttl"),
		PprofListen:        c.String("pprof-listen"),
		MaxLogBytes:        c.Int64("max-log-bytes"),
		MaxRequestBytes:    c.Int64("max-request-bytes"),
		MaxExtractedBytes:  c.Int64("max-extracted-bytes"),
		MaxArchiveFiles:    c.Int("max-archive-files"),
		MaxRetainedTasks:   c.Int("max-retained-tasks"),
		MaxWorkDirBytes:    c.Int64("max-work-dir-bytes"),
		UploadReadTimeout:  c.Duration("upload-read-timeout"),
		AddrConcurrency:    c.Int("addr-concurrency"),
		MaxConcurrency:     c.Int("max-concurrency"),
		RLimitNoFile:       c.Uint64("rlimit-nofile"),
		RegistryTimeout:    c.Duration("registry-check-timeout"),
		RegistryRules:      c.String("registry-check-host-rules"),
		RegistryChecks:     checks,
		TLS: builddaemon.TLSConfig{
			CACert:     c.String("tlscacert"),
			Cert:       c.String("tlscert"),
			Key:        c.String("tlskey"),
			Dir:        c.String("tlsdir"),
			ServerName: c.String("tlsservername"),
		},
	}
	if c.Bool("durable-entry") || c.Bool("durable-executor") {
		cfg.Executor = builddaemon.ExecutorConfigFromCLI(c)
		cfg.DurableSyncWaitTTL = c.Duration("durable-sync-wait-ttl")
		cfg.DurableMaxQueuedBuilds = c.Int64("durable-max-queued-builds")
		cfg.DurableMaxQueuedBytes = c.Int64("durable-max-queued-bytes")
		cfg.DurableUploadTimeout = c.Duration("durable-upload-timeout")
		cfg.DurableMaxBuildTime = c.Duration("durable-max-build-time")
		cfg.DurableMinSync = c.Int("durable-min-sync-replicas")
		cfg.DurableEntry = c.Bool("durable-entry")
		cfg.DurableScope = c.String("durable-scope")
		cfg.DurableUploads = c.Int("durable-upload-concurrency")
		cfg.InputBudget = c.Int64("input-budget-bytes")
	}
	// The pool cap applies to both durable roles; the base daemon ignores it.
	cfg.DurableDBMaxConns = c.Int("db-max-conns")
	return cfg
}
