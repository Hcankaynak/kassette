package config

import (
	"os"
	"path/filepath"
	"testing"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestDefaultsAndEnvOverrideFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "c.yaml")
	os.WriteFile(p, []byte("listen: \":9000\"\nmemoryBudgetMB: 100\nproducerDefaults:\n  compression: zstd\n  producers: 2\n  maxInflight: 1\n"), 0o600)
	cfg, err := Load(p, env(map[string]string{
		"KASSETTE_MEMORY_BUDGET_MB": "512",
		"KASSETTE_SECRET_KEY":       "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"KASSETTE_DATA_DIR":         "/d",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != ":9000" || cfg.MemoryBudgetMB != 512 || cfg.ProducerDefaults.Compression != "zstd" {
		t.Fatalf("unexpected: %+v", cfg)
	}
	if cfg.DBPath != "/d/kassette.db" || len(cfg.SecretKey) != 32 {
		t.Fatalf("db path / key: %s %d", cfg.DBPath, len(cfg.SecretKey))
	}
}

func TestBadValues(t *testing.T) {
	if _, err := Load("", env(map[string]string{"KASSETTE_SECRET_KEY": "c2hvcnQ="})); err == nil {
		t.Fatal("short key accepted")
	}
	if _, err := Load("", env(map[string]string{"KASSETTE_MEMORY_BUDGET_MB": "x"})); err == nil {
		t.Fatal("bad int accepted")
	}
}
