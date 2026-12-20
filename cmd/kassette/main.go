// Command kassette is the Kassette web app and CLI.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"kassette/internal/api"
	"kassette/internal/config"
	"kassette/internal/jobs"
	"kassette/internal/metrics"
	"kassette/internal/secrets"
	"kassette/internal/store/sqlite"
	"kassette/internal/web"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `Kassette: record and replay Kafka topics.

Usage:
  kassette <command> [flags]

Commands:
  serve        Run the web app (default listen :8080)
  record       Record topics into a tape (CLI, no web UI needed)
  play         Replay a tape or mixtape into a cluster (CLI)
  export       Write a tape or mixtape to a Parquet file
  import       Create a tape from a Parquet file
  healthcheck  Exit 0 if the local server's /healthz answers (for Docker HEALTHCHECK)
  version      Print the version

Run "kassette <command> -h" for command flags.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = serve(os.Args[2:])
	case "record":
		err = record(os.Args[2:])
	case "play":
		err = play(os.Args[2:])
	case "export":
		err = export(os.Args[2:])
	case "import":
		err = importCmd(os.Args[2:])
	case "healthcheck":
		err = healthcheck(os.Args[2:])
	case "version", "--version", "-v":
		fmt.Println(version)
	case "help", "-h", "--help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// healthcheck lets distroless images (no curl/wget) probe the server.
func healthcheck(args []string) error {
	fs := flag.NewFlagSet("healthcheck", flag.ExitOnError)
	url := fs.String("url", "http://127.0.0.1:8080/healthz", "health endpoint")
	_ = fs.Parse(args)
	cl := &http.Client{Timeout: 3 * time.Second}
	res, err := cl.Get(*url)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %s", *url, res.Status)
	}
	return nil
}

func newLogger(level, format string) *slog.Logger {
	var lv slog.Level
	_ = lv.UnmarshalText([]byte(level))
	o := &slog.HandlerOptions{Level: lv}
	if strings.EqualFold(format, "json") {
		return slog.New(slog.NewJSONHandler(os.Stderr, o))
	}
	return slog.New(slog.NewTextHandler(os.Stderr, o))
}

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	cfgPath := fs.String("config", "", "path to YAML config file (or KASSETTE_CONFIG)")
	listen := fs.String("listen", "", "listen address (overrides config, e.g. :8080)")
	dataDir := fs.String("data", "", "data directory (overrides config)")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath, nil)
	if err != nil {
		return err
	}
	if *listen != "" {
		cfg.Listen = *listen
	}
	if *dataDir != "" {
		cfg.DataDir = *dataDir
		cfg.DBPath = cfg.DataDir + "/kassette.db"
	}
	log := newLogger(cfg.LogLevel, cfg.LogFormat)

	ciph, err := secrets.New(cfg.SecretKey)
	if err != nil {
		return err
	}
	if len(cfg.SecretKey) == 0 {
		log.Warn("KASSETTE_SECRET_KEY is not set: connections with passwords cannot be saved or used")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := sqlite.Open(ctx, cfg.DBPath, ciph)
	if err != nil {
		return fmt.Errorf("open database %s: %w", cfg.DBPath, err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			log.Error("close database", "err", err)
		}
		log.Info("database closed")
	}()

	runner := jobs.NewRunner(db, jobs.NewBus(), log)
	mets := metrics.New(version, db.Stats)
	runner.SetObserver(mets)
	if err := runner.Recover(ctx); err != nil {
		return err
	}

	tmpDir := filepath.Join(cfg.DataDir, "tmp")
	api.CleanTempDir(tmpDir)
	srv := api.New(api.Options{Store: db, Log: log, Static: web.Handler(), Runner: runner, Version: version, TempDir: tmpDir, Metrics: mets.Handler()})
	// Request contexts derive from baseCtx so long-lived SSE streams end on shutdown.
	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	hs := &http.Server{
		Addr: cfg.Listen, Handler: srv, ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return baseCtx },
	}

	errc := make(chan error, 1)
	go func() {
		log.Info("kassette listening", "addr", cfg.Listen, "db", cfg.DBPath, "version", version)
		errc <- hs.ListenAndServe()
	}()

	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		log.Info("shutting down: stopping jobs")
	}
	// Order: stop jobs (they flush their writes and record "interrupted"),
	// close SSE streams, drain HTTP, then the deferred db.Close runs.
	shCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := runner.Shutdown(shCtx); err != nil {
		log.Error("job shutdown", "err", err)
	}
	cancelBase()
	return hs.Shutdown(shCtx)
}
