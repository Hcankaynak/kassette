package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"kassette/internal/config"
	"kassette/internal/engine"
	"kassette/internal/secrets"
	"kassette/internal/store/sqlite"
)

const exportUsage = `Usage: kassette export (--tape NAME|ID | --mixtape NAME|ID) [-o FILE] [flags]

Write a tape or mixtape from the local Kassette database to a Parquet file
(readable with DuckDB). A mixtape is written in play order. The summary is
printed to stdout as JSON.

Examples:
  kassette export --tape smoke -o smoke.parquet
  kassette export --mixtape edge-cases

Flags:
`

const importUsage = `Usage: kassette import [flags] FILE.parquet

Create a tape from a Parquet file written by "kassette export" (or by any tool
that writes the columns topic, partition, timestamp, key, value; offset and
headers are optional). The summary is printed to stdout as JSON.

Examples:
  kassette import smoke.parquet
  kassette import --name smoke-from-staging --tags staging,baseline smoke.parquet

Flags:
`

// openLocalDB opens the database named by the config / --data flags.
func openLocalDB(ctx context.Context, cfgPath, dataDir string) (*sqlite.DB, error) {
	cfg, err := config.Load(cfgPath, nil)
	if err != nil {
		return nil, err
	}
	if dataDir != "" {
		cfg.DataDir, cfg.DBPath = dataDir, dataDir+"/kassette.db"
	}
	ciph, err := secrets.New(cfg.SecretKey)
	if err != nil {
		return nil, err
	}
	db, err := sqlite.Open(ctx, cfg.DBPath, ciph)
	if err != nil {
		return nil, fmt.Errorf("open database %s: %w", cfg.DBPath, err)
	}
	return db, nil
}

// interruptible stops ctl on the first Ctrl-C and cancels on the second.
func interruptible(ctl *cliControl, cancel context.CancelCauseFunc) func() {
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	go func() {
		if _, ok := <-sigs; !ok {
			return
		}
		ctl.logf("stopping… (Ctrl-C again to abort)")
		ctl.stop()
		if _, ok := <-sigs; ok {
			cancel(errors.New("aborted"))
		}
	}()
	return func() { signal.Stop(sigs); close(sigs) }
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func export(args []string) error {
	fs := flag.NewFlagSet("export", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, exportUsage); fs.PrintDefaults() }
	var (
		cfgPath    = fs.String("config", "", "YAML config file")
		dataDir    = fs.String("data", "", "data directory (default from config, ./data)")
		tapeArg    = fs.String("tape", "", "tape name or id")
		mixtapeArg = fs.String("mixtape", "", "mixtape name or id")
		outPath    = fs.String("o", "", "output file (default: <name>.parquet in the current directory)")
		quiet      = fs.Bool("quiet", false, "no progress output")
	)
	_ = fs.Parse(args)
	if (*tapeArg == "") == (*mixtapeArg == "") {
		return errors.New("give exactly one of --tape or --mixtape")
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	db, err := openLocalDB(ctx, *cfgPath, *dataDir)
	if err != nil {
		return err
	}
	defer db.Close()

	var ref engine.SourceRef
	if *tapeArg != "" {
		ref.TapeID, err = findTape(ctx, db, *tapeArg)
	} else {
		ref.MixtapeID, err = findMixtape(ctx, db, *mixtapeArg)
	}
	if err != nil {
		return err
	}
	src, err := engine.LoadSource(ctx, db, ref)
	if err != nil {
		return err
	}
	path := *outPath
	if path == "" {
		path = safeFileName(src.Name)
	}
	// Write next to the target and rename at the end: no half-written file
	// under the final name.
	tmp, err := os.CreateTemp(filepath.Dir(path), ".kassette-export-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())

	ctl := &cliControl{stopping: make(chan struct{}), quiet: *quiet}
	defer interruptible(ctl, cancel)()
	sum, err := (&engine.Transfer{Store: db, Version: version}).Export(ctx, ref, tmp, ctl)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if !*quiet {
		fmt.Fprintln(os.Stderr)
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	printJSON(map[string]any{"file": path, "summary": sum})
	return nil
}

func safeFileName(name string) string {
	s := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.' {
			return r
		}
		return '_'
	}, name)
	if s = strings.Trim(s, "._"); s == "" {
		s = "tape"
	}
	return s + ".parquet"
}

func importCmd(args []string) error {
	fs := flag.NewFlagSet("import", flag.ExitOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, importUsage); fs.PrintDefaults() }
	var (
		cfgPath = fs.String("config", "", "YAML config file")
		dataDir = fs.String("data", "", "data directory (default from config, ./data)")
		name    = fs.String("name", "", "tape name (default: the name stored in the file)")
		desc    = fs.String("description", "", "tape description (default: from the file)")
		tags    = fs.String("tags", "", "comma-separated tags (default: from the file)")
		quiet   = fs.Bool("quiet", false, "no progress output")
	)
	_ = fs.Parse(args)
	if fs.NArg() != 1 {
		fs.Usage()
		return errors.New("give one Parquet file")
	}
	path := fs.Arg(0)
	fh, err := os.Open(path)
	if err != nil {
		return err
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return err
	}
	f, err := engine.OpenImport(fh, st.Size())
	if err != nil {
		return err
	}
	p := engine.ImportParams{Name: *name, Description: *desc, FileName: filepath.Base(path)}
	if *tags != "" {
		for _, t := range strings.Split(*tags, ",") {
			if t = strings.TrimSpace(t); t != "" {
				p.Tags = append(p.Tags, t)
			}
		}
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	db, err := openLocalDB(ctx, *cfgPath, *dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	ctl := &cliControl{stopping: make(chan struct{}), quiet: *quiet}
	defer interruptible(ctl, cancel)()
	sum, err := (&engine.Transfer{Store: db, Version: version}).Import(ctx, f, p, ctl)
	if !*quiet {
		fmt.Fprintln(os.Stderr)
	}
	if sum.TapeID != 0 {
		printJSON(sum)
	}
	return err
}
