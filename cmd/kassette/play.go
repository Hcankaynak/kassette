package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"kassette/internal/config"
	"kassette/internal/engine"
	"kassette/internal/secrets"
	"kassette/internal/store"
	"kassette/internal/store/sqlite"
)

const playUsage = `Usage: kassette play [flags]

Replay a tape or mixtape from the local Kassette database into a Kafka
cluster. Topics are merged by original timestamp. Progress goes to stderr;
the final summary is printed to stdout as JSON (or the dry-run records with
--dry-run). Ctrl-C stops after the records already handed to the producer
are delivered; a second Ctrl-C aborts.

Examples:
  kassette play --tape smoke --bootstrap localhost:9092
  kassette play --tape 12 --connection staging --map gw.orders=test.orders --speed 10
  kassette play --mixtape edge-cases --connection staging --speed max --loops forever --partitioning key
  kassette play --tape smoke --connection staging --timestamps shift --dry-run 5

Flags:
`

func play(args []string) error {
	fs := flag.NewFlagSet("play", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, playUsage); fs.PrintDefaults() }
	var (
		cfgPath     = fs.String("config", "", "YAML config file")
		dataDir     = fs.String("data", "", "data directory (default from config, ./data)")
		tapeArg     = fs.String("tape", "", "tape name or id")
		mixtapeArg  = fs.String("mixtape", "", "mixtape name or id")
		connName    = fs.String("connection", "", "saved target connection name (supports SASL/SSL)")
		bootstrap   = fs.String("bootstrap", "", "ad-hoc PLAINTEXT bootstrap servers instead of --connection")
		mapArg      = fs.String("map", "", "topic mapping: source=target,source2=target2 (unmapped topics keep their name)")
		speedArg    = fs.String("speed", "1", "1 = original timing, 10 = ten times faster, max = no waiting")
		loopsArg    = fs.String("loops", "1", "how many times to play, or forever")
		loopGap     = fs.Duration("loop-gap", 0, "pause between loops, in recorded time (e.g. 5s)")
		parting     = fs.String("partitioning", "keep", "keep (recorded partition) | key (hash the key)")
		timestamps  = fs.String("timestamps", "original", "original | shift (first message = now, gaps kept) | send_time")
		compression = fs.String("compression", "lz4", "none | gzip | snappy | lz4 | zstd")
		dryRun      = fs.Int("dry-run", 0, "print the first N records as they would be sent, and send nothing")
		quiet       = fs.Bool("quiet", false, "no progress output")
	)
	_ = fs.Parse(args)

	if (*tapeArg == "") == (*mixtapeArg == "") {
		return errors.New("give exactly one of --tape or --mixtape")
	}
	if (*connName == "") == (*bootstrap == "") {
		return errors.New("give exactly one of --connection or --bootstrap")
	}
	p := engine.PlayParams{
		LoopGapMs: loopGap.Milliseconds(), Partitioning: engine.Partitioning(*parting),
		Timestamps: engine.TimestampMode(*timestamps), Compression: *compression,
		TopicMap: map[string]string{},
	}
	if *speedArg == "max" {
		p.MaxSpeed = true
	} else {
		s, err := strconv.ParseFloat(strings.TrimSuffix(*speedArg, "x"), 64)
		if err != nil {
			return fmt.Errorf("--speed: %q is not a number or max", *speedArg)
		}
		p.Speed = s
	}
	if *loopsArg == "forever" {
		p.LoopForever = true
	} else {
		n, err := strconv.Atoi(*loopsArg)
		if err != nil {
			return fmt.Errorf("--loops: %q is not a number or forever", *loopsArg)
		}
		p.Loops = n
	}
	if *mapArg != "" {
		for _, pair := range strings.Split(*mapArg, ",") {
			from, to, ok := strings.Cut(pair, "=")
			if !ok {
				return fmt.Errorf("--map: %q is not source=target", pair)
			}
			p.TopicMap[strings.TrimSpace(from)] = strings.TrimSpace(to)
		}
	}

	cfg, err := config.Load(*cfgPath, nil)
	if err != nil {
		return err
	}
	if *dataDir != "" {
		cfg.DataDir, cfg.DBPath = *dataDir, *dataDir+"/kassette.db"
	}
	ciph, err := secrets.New(cfg.SecretKey)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	db, err := sqlite.Open(ctx, cfg.DBPath, ciph)
	if err != nil {
		return fmt.Errorf("open database %s: %w", cfg.DBPath, err)
	}
	defer db.Close()

	conn, err := cliConnection(ctx, db, *connName, *bootstrap)
	if err != nil {
		return err
	}
	p.ConnectionID = conn.ID // 0 for an ad-hoc --bootstrap connection
	if *tapeArg != "" {
		if p.Source.TapeID, err = findTape(ctx, db, *tapeArg); err != nil {
			return err
		}
	} else if p.Source.MixtapeID, err = findMixtape(ctx, db, *mixtapeArg); err != nil {
		return err
	}

	pl := &engine.Player{Store: db}
	if *dryRun > 0 {
		dr, err := pl.DryRun(ctx, conn, p, *dryRun)
		if err != nil {
			return err
		}
		for _, t := range dr.Preflight.Topics {
			state := fmt.Sprintf("%d partition(s)", t.TargetPartitions)
			if t.Problem != "" {
				state = "PROBLEM: " + t.Problem
			}
			fmt.Fprintf(os.Stderr, "%s → %s: %d message(s), %s\n", t.Source, t.Target, t.Messages, state)
		}
		for _, w := range dr.Preflight.Warnings {
			fmt.Fprintln(os.Stderr, "warning:", w)
		}
		enc := json.NewEncoder(os.Stdout)
		for _, m := range dr.Messages {
			_ = enc.Encode(cliDryRunRecord(m))
		}
		if err := dr.Preflight.Err(); err != nil {
			return err
		}
		return nil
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
		cancel(errors.New("aborted"))
	}()
	sum, runErr := pl.Run(ctx, conn, p, ctl)
	if !*quiet {
		fmt.Fprintln(os.Stderr)
	}
	if sum.Sent > 0 || sum.StoppedBy != "" {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(sum)
	}
	return runErr
}

// cliConnection loads a saved connection by name or builds an ad-hoc one.
func cliConnection(ctx context.Context, db store.Store, name, bootstrap string) (store.Connection, error) {
	if name != "" {
		cs, err := db.Connections().List(ctx)
		if err != nil {
			return store.Connection{}, err
		}
		for _, c := range cs {
			if c.Name == name {
				return db.Connections().Get(ctx, c.ID) // with decrypted secrets
			}
		}
		return store.Connection{}, fmt.Errorf("no saved connection named %q", name)
	}
	conn := store.Connection{Name: bootstrap, Environment: store.EnvLocal, Security: store.SecPlaintext,
		BootstrapServers: strings.Split(bootstrap, ",")}
	conn.Normalize()
	return conn, conn.Validate()
}

func findTape(ctx context.Context, db store.Store, arg string) (int64, error) {
	if id, err := strconv.ParseInt(arg, 10, 64); err == nil {
		t, err := db.Tapes().Get(ctx, id)
		return t.ID, err
	}
	ts, err := db.Tapes().List(ctx, store.TapeFilter{Query: arg})
	if err != nil {
		return 0, err
	}
	for _, t := range ts {
		if t.Name == arg {
			return t.ID, nil
		}
	}
	return 0, fmt.Errorf("no tape named %q", arg)
}

func findMixtape(ctx context.Context, db store.Store, arg string) (int64, error) {
	if id, err := strconv.ParseInt(arg, 10, 64); err == nil {
		m, err := db.Mixtapes().Get(ctx, id)
		return m.ID, err
	}
	ms, err := db.Mixtapes().List(ctx)
	if err != nil {
		return 0, err
	}
	for _, m := range ms {
		if m.Name == arg {
			return m.ID, nil
		}
	}
	return 0, fmt.Errorf("no mixtape named %q", arg)
}

// cliDryRunRecord prints payloads as text when they are valid UTF-8, else as base64.
func cliDryRunRecord(m engine.DryRunMessage) map[string]any {
	bytesOut := func(b []byte) any {
		if b == nil {
			return nil
		}
		if utf8.Valid(b) {
			return string(b)
		}
		return map[string]string{"base64": base64.StdEncoding.EncodeToString(b)}
	}
	hs := make([]map[string]any, len(m.Headers))
	for i, h := range m.Headers {
		hs[i] = map[string]any{"key": h.Key, "value": bytesOut(h.Value)}
	}
	return map[string]any{
		"loop": m.Loop, "send_offset_ms": m.SendOffsetMs, "topic": m.Topic, "partition": m.Partition,
		"timestamp": time.UnixMilli(m.TimestampMs).UTC().Format(time.RFC3339Nano),
		"key":       bytesOut(m.Key), "value": bytesOut(m.Value), "headers": hs,
		"from": fmt.Sprintf("tape %d seq %d (%s[%d])", m.TapeID, m.Seq, m.SourceTopic, m.SourcePartition),
	}
}
