// Package kafkax builds franz-go clients from stored connections and wraps
// the admin calls the UI needs (connection test, topic and group listing).
package kafkax

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"kassette/internal/store"
)

// ClientOpts returns the base client options (brokers, TLS, SASL) for a connection.
// Callers append job-specific options (consume/produce settings).
func ClientOpts(c store.Connection) ([]kgo.Opt, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(c.BootstrapServers...),
		kgo.ClientID("kassette"),
		kgo.DialTimeout(10 * time.Second),
	}
	if c.TLS || c.Security == store.SecSSL {
		tc, err := TLSConfig(c)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.DialTLSConfig(tc))
	}
	switch c.Security {
	case store.SecSASLPlain:
		opts = append(opts, kgo.SASL(plain.Auth{User: c.SASLUsername, Pass: c.Secrets.SASLPassword}.AsMechanism()))
	case store.SecSASLScram256:
		opts = append(opts, kgo.SASL(scram.Auth{User: c.SASLUsername, Pass: c.Secrets.SASLPassword}.AsSha256Mechanism()))
	case store.SecSASLScram512:
		opts = append(opts, kgo.SASL(scram.Auth{User: c.SASLUsername, Pass: c.Secrets.SASLPassword}.AsSha512Mechanism()))
	}
	return opts, nil
}

// TLSConfig builds the TLS config, adding the optional CA certificate to the system pool.
func TLSConfig(c store.Connection) (*tls.Config, error) {
	tc := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: c.TLSSkipVerify} //nolint:gosec // user opt-in
	if c.CACert != "" {
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM([]byte(c.CACert)) {
			return nil, errors.New("ca_cert: no valid PEM certificate found")
		}
		tc.RootCAs = pool
	}
	return tc, nil
}

// NewClient creates a client for the connection with extra options.
func NewClient(c store.Connection, extra ...kgo.Opt) (*kgo.Client, error) {
	opts, err := ClientOpts(c)
	if err != nil {
		return nil, err
	}
	return kgo.NewClient(append(opts, extra...)...)
}

// BrokerInfo describes one broker.
type BrokerInfo struct {
	NodeID int32  `json:"node_id"`
	Host   string `json:"host"`
	Port   int32  `json:"port"`
	Rack   string `json:"rack,omitempty"`
}

// TestResult is the outcome of a successful connection test.
type TestResult struct {
	ClusterID    string       `json:"cluster_id"`
	ControllerID int32        `json:"controller_id"`
	Brokers      []BrokerInfo `json:"brokers"`
	BrokerCount  int          `json:"broker_count"`
	TopicCount   int          `json:"topic_count"`
	Topics       []string     `json:"topics"` // non-internal topic names, sorted
	LatencyMs    int64        `json:"latency_ms"`
}

// TopicInfo describes a topic.
type TopicInfo struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
	Replicas   int    `json:"replicas"`
	Internal   bool   `json:"internal"`
}

// Admin wraps a kadm client bound to one connection.
type Admin struct {
	cl  *kgo.Client
	adm *kadm.Client
}

// NewAdmin creates an admin client. Close it when done.
func NewAdmin(c store.Connection) (*Admin, error) {
	cl, err := NewClient(c, kgo.RequestRetries(2), kgo.RetryTimeout(10*time.Second))
	if err != nil {
		return nil, err
	}
	return &Admin{cl: cl, adm: kadm.NewClient(cl)}, nil
}

// Close releases the client.
func (a *Admin) Close() { a.cl.Close() }

// Client exposes the underlying kgo client.
func (a *Admin) Client() *kgo.Client { return a.cl }

// Kadm exposes the underlying kadm client.
func (a *Admin) Kadm() *kadm.Client { return a.adm }

// Test fetches cluster metadata and topic list.
func (a *Admin) Test(ctx context.Context) (TestResult, error) {
	start := time.Now()
	meta, err := a.adm.BrokerMetadata(ctx)
	if err != nil {
		return TestResult{}, FriendlyError(err)
	}
	res := TestResult{ClusterID: meta.Cluster, ControllerID: meta.Controller}
	for _, b := range meta.Brokers {
		bi := BrokerInfo{NodeID: b.NodeID, Host: b.Host, Port: b.Port}
		if b.Rack != nil {
			bi.Rack = *b.Rack
		}
		res.Brokers = append(res.Brokers, bi)
	}
	sort.Slice(res.Brokers, func(i, j int) bool { return res.Brokers[i].NodeID < res.Brokers[j].NodeID })
	res.BrokerCount = len(res.Brokers)
	topics, err := a.Topics(ctx, "", false)
	if err != nil {
		return res, err
	}
	res.Topics = make([]string, 0, len(topics))
	for _, t := range topics {
		res.Topics = append(res.Topics, t.Name)
	}
	res.TopicCount = len(res.Topics)
	res.LatencyMs = time.Since(start).Milliseconds()
	return res, nil
}

// Topics lists topics. filter is a case-insensitive substring, or a regular
// expression when isRegex is true. Internal topics (__*) are excluded unless
// the filter explicitly matches them.
func (a *Admin) Topics(ctx context.Context, filter string, isRegex bool) ([]TopicInfo, error) {
	match, err := TopicMatcher(filter, isRegex)
	if err != nil {
		return nil, err
	}
	td, err := a.adm.ListTopicsWithInternal(ctx)
	if err != nil {
		return nil, FriendlyError(err)
	}
	out := []TopicInfo{}
	for _, t := range td.Sorted() {
		if t.Err != nil {
			continue
		}
		internal := t.IsInternal || strings.HasPrefix(t.Topic, "__")
		if internal && filter == "" {
			continue
		}
		if !match(t.Topic) {
			continue
		}
		ti := TopicInfo{Name: t.Topic, Partitions: len(t.Partitions), Internal: internal}
		if p, ok := t.Partitions[0]; ok {
			ti.Replicas = len(p.Replicas)
		}
		out = append(out, ti)
	}
	return out, nil
}

// TopicMatcher returns a predicate for topic filtering.
func TopicMatcher(filter string, isRegex bool) (func(string) bool, error) {
	if filter == "" {
		return func(string) bool { return true }, nil
	}
	if isRegex {
		re, err := regexp.Compile(filter)
		if err != nil {
			return nil, fmt.Errorf("invalid regex: %w", err)
		}
		return re.MatchString, nil
	}
	f := strings.ToLower(filter)
	return func(s string) bool { return strings.Contains(strings.ToLower(s), f) }, nil
}

// GroupInfo describes a consumer group.
type GroupInfo struct {
	Group        string `json:"group"`
	State        string `json:"state"`
	ProtocolType string `json:"protocol_type"`
}

// Groups lists consumer groups.
func (a *Admin) Groups(ctx context.Context) ([]GroupInfo, error) {
	gs, err := a.adm.ListGroups(ctx)
	if err != nil {
		return nil, FriendlyError(err)
	}
	out := []GroupInfo{}
	for _, g := range gs.Sorted() {
		out = append(out, GroupInfo{Group: g.Group, State: g.State, ProtocolType: g.ProtocolType})
	}
	return out, nil
}

// FriendlyError rewrites common low-level failures into actionable messages.
func FriendlyError(err error) error {
	if err == nil {
		return nil
	}
	var nerr net.Error
	msg := err.Error()
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("timed out talking to the cluster (check bootstrap servers, network and TLS settings): %w", err)
	case strings.Contains(msg, "SASL") || strings.Contains(msg, "authentication"):
		return fmt.Errorf("authentication failed (check SASL mechanism, username and password): %w", err)
	case strings.Contains(msg, "x509") || strings.Contains(msg, "tls:"):
		return fmt.Errorf("TLS handshake failed (check CA certificate or TLS setting): %w", err)
	case errors.As(err, &nerr) || strings.Contains(msg, "connection refused") || strings.Contains(msg, "no such host"):
		return fmt.Errorf("cannot reach brokers: %w", err)
	}
	return err
}
