// Package config loads Kassette configuration from an optional YAML file and
// environment variables. Environment variables win over the file.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"gopkg.in/yaml.v3"
)

// ProducerDefaults are default producer tuning values for play/perf jobs.
type ProducerDefaults struct {
	Compression   string `yaml:"compression"`
	LingerMs      int    `yaml:"lingerMs"`
	BatchMaxBytes int    `yaml:"batchMaxBytes"`
	MaxInflight   int    `yaml:"maxInflight"`
	Producers     int    `yaml:"producers"`
}

// Config is the full runtime configuration.
type Config struct {
	Listen           string           `yaml:"listen"`
	DataDir          string           `yaml:"dataDir"`
	DBPath           string           `yaml:"dbPath"`
	LogLevel         string           `yaml:"logLevel"`
	LogFormat        string           `yaml:"logFormat"`
	MemoryBudgetMB   int              `yaml:"memoryBudgetMB"`
	AllowProdPlay    bool             `yaml:"allowProdPlay"`
	ProducerDefaults ProducerDefaults `yaml:"producerDefaults"`

	// Secrets: environment only, never read from the YAML file.
	SecretKey         []byte `yaml:"-"`
	AdminUser         string `yaml:"-"`
	AdminPasswordHash string `yaml:"-"`
}

// Default returns the built-in defaults.
func Default() Config {
	return Config{
		Listen:         ":8080",
		DataDir:        "./data",
		LogLevel:       "info",
		LogFormat:      "text",
		MemoryBudgetMB: 2048,
		ProducerDefaults: ProducerDefaults{
			Compression:   "lz4",
			LingerMs:      5,
			BatchMaxBytes: 1 << 20,
			MaxInflight:   5,
			Producers:     4,
		},
	}
}

// Load builds the configuration: defaults, then the YAML file (if path is
// non-empty or KASSETTE_CONFIG is set), then environment variables.
func Load(path string, getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	cfg := Default()
	if path == "" {
		path = getenv("KASSETTE_CONFIG")
	}
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return cfg, fmt.Errorf("read config: %w", err)
		}
		if err := yaml.Unmarshal(b, &cfg); err != nil {
			return cfg, fmt.Errorf("parse config %s: %w", path, err)
		}
	}
	if err := applyEnv(&cfg, getenv); err != nil {
		return cfg, err
	}
	if cfg.DBPath == "" {
		cfg.DBPath = filepath.Join(cfg.DataDir, "kassette.db")
	}
	return cfg, cfg.Validate()
}

func applyEnv(cfg *Config, getenv func(string) string) error {
	str := func(name string, dst *string) {
		if v := getenv(name); v != "" {
			*dst = v
		}
	}
	str("KASSETTE_LISTEN", &cfg.Listen)
	str("KASSETTE_DATA_DIR", &cfg.DataDir)
	str("KASSETTE_DB_PATH", &cfg.DBPath)
	str("KASSETTE_LOG_LEVEL", &cfg.LogLevel)
	str("KASSETTE_LOG_FORMAT", &cfg.LogFormat)
	str("KASSETTE_ADMIN_USER", &cfg.AdminUser)
	str("KASSETTE_ADMIN_PASSWORD_HASH", &cfg.AdminPasswordHash)
	if v := getenv("KASSETTE_MEMORY_BUDGET_MB"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("KASSETTE_MEMORY_BUDGET_MB: %w", err)
		}
		cfg.MemoryBudgetMB = n
	}
	if v := getenv("KASSETTE_ALLOW_PROD_PLAY"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("KASSETTE_ALLOW_PROD_PLAY: %w", err)
		}
		cfg.AllowProdPlay = b
	}
	if v := getenv("KASSETTE_SECRET_KEY"); v != "" {
		k, err := ParseSecretKey(v)
		if err != nil {
			return err
		}
		cfg.SecretKey = k
	}
	return nil
}

// ParseSecretKey decodes a base64 (std or URL) 32-byte key.
func ParseSecretKey(v string) ([]byte, error) {
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if k, err := enc.DecodeString(v); err == nil {
			if len(k) != 32 {
				return nil, fmt.Errorf("KASSETTE_SECRET_KEY must decode to 32 bytes, got %d (generate with: openssl rand -base64 32)", len(k))
			}
			return k, nil
		}
	}
	return nil, errors.New("KASSETTE_SECRET_KEY is not valid base64 (generate with: openssl rand -base64 32)")
}

// Validate checks value ranges.
func (c Config) Validate() error {
	if c.MemoryBudgetMB <= 0 {
		return errors.New("memoryBudgetMB must be > 0")
	}
	switch c.ProducerDefaults.Compression {
	case "none", "gzip", "snappy", "lz4", "zstd":
	default:
		return fmt.Errorf("producerDefaults.compression: unknown codec %q", c.ProducerDefaults.Compression)
	}
	if c.ProducerDefaults.Producers <= 0 || c.ProducerDefaults.MaxInflight <= 0 {
		return errors.New("producerDefaults.producers and maxInflight must be > 0")
	}
	return nil
}
