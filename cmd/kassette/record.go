package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"kassette/internal/config"
	"kassette/internal/engine"
	"kassette/internal/secrets"
	"kassette/internal/store"
	"kassette/internal/store/sqlite"
)

const recordUsage = `Usage: kassette record [flags]

Record Kafka topics into a tape in the local Kassette database. Progress goes
to stderr; the final summary is printed to stdout as JSON.
Ctrl-C stops gracefully (the tape is kept as complete); a second Ctrl-C aborts.

Examples:
  kassette record --bootstrap localhost:9092 --topics gw.orders,gw.quotes --duration 30s --name smoke
  kassette record --connection staging --regex '^gw\.' --from earliest --until-end --name full-copy
  kassette record --connection staging --topics gw.orders --from 2026-01-02T10:00:00Z --to 2026-01-02T10:05:00Z --name morning

Flags:
`

// cliControl implements engine.Controller for the terminal.
type cliControl struct {
	stopping chan struct{}
	once     sync.Once
	quiet    bool
}

func (c *cliControl) Stopping() <-chan struct{} { return c.stopping }
func (c *cliControl) stop()                     { c.once.Do(func() { close(c.stopping) }) }
func (c *cliControl) SetTapeID(id int64)        { c.logf("tape id %d", id) }
func (c *cliControl) Logf(_ string, format string, args ...any) {
	c.logf(format, args...)
}
func (c *cliControl) logf(format string, args ...any) {
	if !c.quiet {
		fmt.Fprintf(os.Stderr, "\r\033[K"+format+"\n", args...)
	}
}
func (c *cliControl) Sample(_ time.Time, s any) {
	if c.quiet {
		return
	}
	if ts, ok := s.(engine.TransferSample); ok {
		pct := ""
		if ts.Total > 0 {
			pct = fmt.Sprintf(" (%.0f%%)", float64(ts.Rows)*100/float64(ts.Total))
		}
		fmt.Fprintf(os.Stderr, "\r\033[K%6.0fs  %d/%d rows%s  %s  %.0f rows/s",
			float64(ts.ElapsedMs)/1000, ts.Rows, ts.Total, pct, humanBytes(ts.Bytes), ts.Rate)
		return
	}
	if ps, ok := s.(engine.PlaySample); ok {
		loop := fmt.Sprintf("loop %d/%d", ps.Loop, ps.Loops)
		if ps.Loops == 0 {
			loop = fmt.Sprintf("loop %d", ps.Loop)
		}
		extra := ""
		switch {
		case ps.WaitMs >= 1000:
			extra = fmt.Sprintf("  next in %s", (time.Duration(ps.WaitMs) * time.Millisecond).Round(time.Second))
		case ps.BehindMs >= 1000:
			extra = fmt.Sprintf("  %s behind schedule", (time.Duration(ps.BehindMs) * time.Millisecond).Round(100*time.Millisecond))
		}
		fmt.Fprintf(os.Stderr, "\r\033[K%6.0fs  %s  %d/%d  %d acked  %d errors  %.0f msg/s  p99 %.1f ms%s",
			float64(ps.ElapsedMs)/1000, loop, ps.LoopSent, ps.LoopTotal, ps.Acked, ps.Errors, ps.Rate, ps.Latency.P99, extra)
		return
	}
	if rs, ok := s.(engine.RecordSample); ok {
		parts := fmt.Sprintf("%d/%d partitions done", rs.PartitionsDone, rs.PartitionsTotal)
		if !rs.Bounded {
			parts = fmt.Sprintf("%d partitions", rs.PartitionsTotal)
		}
		fmt.Fprintf(os.Stderr, "\r\033[K%6.0fs  %d msgs  %s  %.0f msg/s  %s",
			float64(rs.ElapsedMs)/1000, rs.Records, humanBytes(rs.Bytes), rs.Rate, parts)
	}
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(n)/float64(div), "KMGTPE"[exp])
}

func parseTime(s string) (int64, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02 15:04:05", "2006-01-02T15:04"} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t.UnixMilli(), nil
		}
	}
	return 0, fmt.Errorf("cannot parse time %q (use RFC3339, e.g. 2026-01-02T10:00:00Z)", s)
}

func record(args []string) error {
	fs := flag.NewFlagSet("record", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, recordUsage); fs.PrintDefaults() }
	var (
		cfgPath   = fs.String("config", "", "YAML config file")
		dataDir   = fs.String("data", "", "data directory (default from config, ./data)")
		connName  = fs.String("connection", "", "saved connection name (supports SASL/SSL)")
		bootstrap = fs.String("bootstrap", "", "ad-hoc PLAINTEXT bootstrap servers instead of --connection")
		topics    = fs.String("topics", "", "comma-separated topics")
		regex     = fs.String("regex", "", "topic regex instead of --topics")
		from      = fs.String("from", "latest", "start: latest | earliest | <time>")
		to        = fs.String("to", "", "stop at this record time (exclusive)")
		count     = fs.Int64("count", 0, "stop after this many messages")
		duration  = fs.Duration("duration", 0, "stop after this wall-clock duration (e.g. 30s, 5m)")
		untilEnd  = fs.Bool("until-end", false, "stop at the end offsets as of the start")
		name      = fs.String("name", "", "tape name (default: <connection>-<time>)")
		desc      = fs.String("description", "", "tape description")
		tags      = fs.String("tags", "", "comma-separated tags")
		quiet     = fs.Bool("quiet", false, "no progress output")
	)
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath, nil)
	if err != nil {
		return err
	}
	if *dataDir != "" {
		cfg.DataDir, cfg.DBPath = *dataDir, *dataDir+"/kassette.db"
	}
	if (*connName == "") == (*bootstrap == "") {
		return errors.New("give exactly one of --connection or --bootstrap")
	}

	p := engine.RecordParams{
		Name: *name, Description: *desc, TopicRegex: *regex,
		Stop: engine.RecordStop{AtEnd: *untilEnd, MaxMessages: *count, DurationMs: duration.Milliseconds()},
	}
	if *topics != "" {
		p.Topics = strings.Split(*topics, ",")
	}
	if *tags != "" {
		p.Tags = strings.Split(*tags, ",")
	}
	switch *from {
	case "latest", "earliest":
		p.Start = engine.StartMode(*from)
	default:
		if p.FromMs, err = parseTime(*from); err != nil {
			return err
		}
		p.Start = engine.StartTimestamp
	}
	if *to != "" {
		if p.Stop.ToMs, err = parseTime(*to); err != nil {
			return err
		}
	}

	ciph, err := secrets.New(cfg.SecretKey)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, err := sqlite.Open(ctx, cfg.DBPath, ciph)
	if err != nil {
		return fmt.Errorf("open database %s: %w", cfg.DBPath, err)
	}
	defer db.Close()

	var conn store.Connection
	if *connName != "" {
		cs, err := db.Connections().List(ctx)
		if err != nil {
			return err
		}
		for _, c := range cs {
			if c.Name == *connName {
				conn = c
			}
		}
		if conn.ID == 0 {
			return fmt.Errorf("no saved connection named %q", *connName)
		}
	} else {
		conn = store.Connection{Name: *bootstrap, Environment: store.EnvLocal, Security: store.SecPlaintext,
			BootstrapServers: strings.Split(*bootstrap, ",")}
		conn.Normalize()
		if err := conn.Validate(); err != nil {
			return err
		}
	}
	if p.Name == "" {
		p.Name = fmt.Sprintf("%s-%s", conn.Name, time.Now().Format("20060102-150405"))
	}

	ctl := &cliControl{stopping: make(chan struct{}), quiet: *quiet}
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigs)
	go func() {
		<-sigs
		ctl.logf("stopping… (Ctrl-C again to abort)")
		ctl.stop()
		<-sigs
		cancel()
	}()

	sum, runErr := (&engine.Recorder{Store: db}).Run(ctx, conn, p, ctl)
	if !*quiet {
		fmt.Fprintln(os.Stderr)
	}
	if sum.TapeID != 0 {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(sum)
	}
	return runErr
}
