// Package store defines Kassette's persistence interface and domain types.
// Implementations live in sub-packages (sqlite today, postgres later); the
// storetest package holds a conformance suite every implementation must pass.
package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Common errors. Implementations wrap or return these so callers can use errors.Is.
var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
)

// ValidationError reports invalid input for a specific field.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Message }

// InUseError reports that something cannot be deleted because others use it.
// It matches ErrConflict with errors.Is.
type InUseError struct {
	What string
	By   []string
}

func (e *InUseError) Error() string {
	return e.What + " is used by mixtape(s): " + strings.Join(e.By, ", ")
}

// Is makes errors.Is(err, ErrConflict) true.
func (e *InUseError) Is(target error) bool { return target == ErrConflict }

// Store is the root persistence interface. Repositories for tapes, jobs, etc.
// are added as the corresponding features are built.
type Store interface {
	Connections() ConnectionRepo
	Settings() SettingsRepo
	Tapes() TapeRepo
	Mixtapes() MixtapeRepo
	Jobs() JobRepo
	Stats(ctx context.Context) (StorageStats, error)
	Ping(ctx context.Context) error
	Close() error
}

// StorageStats describes database and data-volume usage.
type StorageStats struct {
	DBBytes        int64 `json:"db_bytes"`
	WALBytes       int64 `json:"wal_bytes"`
	DiskFreeBytes  int64 `json:"disk_free_bytes"`
	DiskTotalBytes int64 `json:"disk_total_bytes"`
}

// SettingsRepo stores small key/value settings.
type SettingsRepo interface {
	Get(ctx context.Context, key string) (string, bool, error)
	Set(ctx context.Context, key, value string) error
	All(ctx context.Context) (map[string]string, error)
}

// ---------------------------------------------------------------- connections

// Environment labels a Kafka cluster.
type Environment string

const (
	EnvLocal   Environment = "local"
	EnvTest    Environment = "test"
	EnvStaging Environment = "staging"
	EnvProd    Environment = "prod"
)

// Valid reports whether e is a known environment.
func (e Environment) Valid() bool {
	switch e {
	case EnvLocal, EnvTest, EnvStaging, EnvProd:
		return true
	}
	return false
}

// SecurityProtocol is the Kafka authentication/transport mode.
type SecurityProtocol string

const (
	SecPlaintext    SecurityProtocol = "PLAINTEXT"
	SecSSL          SecurityProtocol = "SSL"
	SecSASLPlain    SecurityProtocol = "SASL_PLAIN"
	SecSASLScram256 SecurityProtocol = "SASL_SCRAM_256"
	SecSASLScram512 SecurityProtocol = "SASL_SCRAM_512"
)

// Valid reports whether s is a known protocol.
func (s SecurityProtocol) Valid() bool {
	switch s {
	case SecPlaintext, SecSSL, SecSASLPlain, SecSASLScram256, SecSASLScram512:
		return true
	}
	return false
}

// IsSASL reports whether the protocol uses SASL authentication.
func (s SecurityProtocol) IsSASL() bool {
	return s == SecSASLPlain || s == SecSASLScram256 || s == SecSASLScram512
}

// ConnectionSecrets are encrypted at rest and never returned to the browser.
type ConnectionSecrets struct {
	SASLPassword           string `json:"sasl_password,omitempty"`
	SchemaRegistryUsername string `json:"sr_username,omitempty"`
	SchemaRegistryPassword string `json:"sr_password,omitempty"`
}

// IsZero reports whether no secret is set.
func (s ConnectionSecrets) IsZero() bool { return s == ConnectionSecrets{} }

// Connection is a Kafka cluster definition.
type Connection struct {
	ID                int64
	Name              string
	Environment       Environment
	BootstrapServers  []string
	Security          SecurityProtocol
	TLS               bool // TLS transport; always true for SSL, optional for SASL (SASL_SSL)
	TLSSkipVerify     bool
	CACert            string // PEM
	SASLUsername      string
	SchemaRegistryURL string
	Secrets           ConnectionSecrets
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// Normalize trims input and applies implied settings.
func (c *Connection) Normalize() {
	c.Name = strings.TrimSpace(c.Name)
	var bs []string
	for _, s := range c.BootstrapServers {
		for _, p := range strings.Split(s, ",") {
			if p = strings.TrimSpace(p); p != "" {
				bs = append(bs, p)
			}
		}
	}
	c.BootstrapServers = bs
	if c.Security == "" {
		c.Security = SecPlaintext
	}
	if c.Security == SecSSL {
		c.TLS = true
	}
	if c.Security == SecPlaintext {
		c.TLS = false
	}
	if !c.Security.IsSASL() {
		c.SASLUsername = ""
		c.Secrets.SASLPassword = ""
	}
	c.CACert = strings.TrimSpace(c.CACert)
	c.SchemaRegistryURL = strings.TrimSpace(c.SchemaRegistryURL)
}

// Validate checks required fields.
func (c *Connection) Validate() error {
	if c.Name == "" {
		return &ValidationError{"name", "is required"}
	}
	if len(c.Name) > 100 {
		return &ValidationError{"name", "must be at most 100 characters"}
	}
	if !c.Environment.Valid() {
		return &ValidationError{"environment", fmt.Sprintf("must be one of local, test, staging, prod (got %q)", c.Environment)}
	}
	if len(c.BootstrapServers) == 0 {
		return &ValidationError{"bootstrap_servers", "at least one host:port is required"}
	}
	for _, b := range c.BootstrapServers {
		if i := strings.LastIndex(b, ":"); i <= 0 || i == len(b)-1 {
			return &ValidationError{"bootstrap_servers", fmt.Sprintf("%q must be host:port", b)}
		}
	}
	if !c.Security.Valid() {
		return &ValidationError{"security", fmt.Sprintf("unknown protocol %q", c.Security)}
	}
	if c.Security.IsSASL() && c.SASLUsername == "" {
		return &ValidationError{"sasl_username", "is required for SASL"}
	}
	if c.CACert != "" && !strings.Contains(c.CACert, "-----BEGIN CERTIFICATE-----") {
		return &ValidationError{"ca_cert", "must be a PEM certificate"}
	}
	if c.SchemaRegistryURL != "" && !strings.HasPrefix(c.SchemaRegistryURL, "http://") && !strings.HasPrefix(c.SchemaRegistryURL, "https://") {
		return &ValidationError{"schema_registry_url", "must start with http:// or https://"}
	}
	return nil
}

// ConnectionRepo persists connections. Implementations encrypt Secrets at rest.
type ConnectionRepo interface {
	List(ctx context.Context) ([]Connection, error)
	Get(ctx context.Context, id int64) (Connection, error)
	Create(ctx context.Context, c Connection) (Connection, error)
	Update(ctx context.Context, c Connection) (Connection, error)
	Delete(ctx context.Context, id int64) error
}
