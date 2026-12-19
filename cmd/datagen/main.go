// Command datagen produces realistic sample "gateway output" traffic so there
// is something to record in local development. Not part of the product image.
//
// Topics (created if missing):
//
//	<prefix>.quotes  (3 partitions)  key = symbol    ~70% of traffic
//	<prefix>.orders  (6 partitions)  key = order id  ~20%
//	<prefix>.trades  (3 partitions)  key = order id  ~10%, references recent orders
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

var symbols = []string{"AAPL", "MSFT", "GOOG", "AMZN", "NVDA", "TSLA", "META", "ASML", "SAP", "THYAO"}

type quote struct {
	Symbol string  `json:"symbol"`
	Bid    float64 `json:"bid"`
	Ask    float64 `json:"ask"`
	BidQty int     `json:"bid_qty"`
	AskQty int     `json:"ask_qty"`
	Venue  string  `json:"venue"`
	Seq    int64   `json:"seq"`
	TS     string  `json:"ts"`
}

type order struct {
	OrderID string  `json:"order_id"`
	Account string  `json:"account"`
	Symbol  string  `json:"symbol"`
	Side    string  `json:"side"`
	Type    string  `json:"type"`
	Qty     int     `json:"qty"`
	Price   float64 `json:"price"`
	Status  string  `json:"status"`
	TS      string  `json:"ts"`
}

type trade struct {
	TradeID string  `json:"trade_id"`
	OrderID string  `json:"order_id"`
	Symbol  string  `json:"symbol"`
	Side    string  `json:"side"`
	Qty     int     `json:"qty"`
	Price   float64 `json:"price"`
	TS      string  `json:"ts"`
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func main() {
	brokers := flag.String("brokers", env("DATAGEN_BROKERS", "localhost:9092"), "bootstrap servers")
	prefix := flag.String("prefix", env("DATAGEN_PREFIX", "gw"), "topic prefix")
	rate := flag.Float64("rate", 200, "messages per second in total")
	flag.Parse()
	if v := os.Getenv("DATAGEN_RATE"); v != "" {
		fmt.Sscan(v, rate)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		log.Error("client", "err", err)
		os.Exit(1)
	}
	defer cl.Close()

	topics := map[string]int32{*prefix + ".quotes": 3, *prefix + ".orders": 6, *prefix + ".trades": 3}
	if err := ensureTopics(ctx, kadm.NewClient(cl), topics); err != nil {
		log.Error("create topics", "err", err)
		os.Exit(1)
	}
	log.Info("producing", "brokers", *brokers, "rate", *rate, "topics", fmt.Sprint(topics))

	g := newGen(*prefix)
	var sent, failed atomic.Int64
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				log.Info("progress", "sent", sent.Load(), "failed", failed.Load())
			}
		}
	}()

	const tick = 10 * time.Millisecond
	perTick := *rate * tick.Seconds()
	carry := 0.0
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			cl.Flush(context.Background())
			log.Info("stopped", "sent", sent.Load(), "failed", failed.Load())
			return
		case <-ticker.C:
		}
		carry += perTick
		n := int(carry)
		carry -= float64(n)
		for i := 0; i < n; i++ {
			cl.Produce(ctx, g.next(), func(_ *kgo.Record, err error) {
				if err != nil {
					failed.Add(1)
				} else {
					sent.Add(1)
				}
			})
		}
	}
}

func ensureTopics(ctx context.Context, adm *kadm.Client, topics map[string]int32) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	for {
		existing, err := adm.ListTopics(ctx)
		if err == nil {
			for t, p := range topics {
				if !existing.Has(t) {
					if _, err := adm.CreateTopic(ctx, p, 1, nil, t); err != nil {
						return fmt.Errorf("%s: %w", t, err)
					}
				}
			}
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		time.Sleep(time.Second) // broker still starting
	}
}

type gen struct {
	prefix  string
	mid     map[string]float64
	seq     int64
	orderN  int64
	tradeN  int64
	recent  []order
	session string
}

func newGen(prefix string) *gen {
	g := &gen{prefix: prefix, mid: map[string]float64{}, session: fmt.Sprintf("%08x", rand.Uint32())}
	for _, s := range symbols {
		g.mid[s] = 20 + rand.Float64()*480
	}
	return g
}

func round(v float64, d int) float64 {
	p := math.Pow10(d)
	return math.Round(v*p) / p
}

func (g *gen) headers(kind string) []kgo.RecordHeader {
	return []kgo.RecordHeader{
		{Key: "source", Value: []byte("gateway")},
		{Key: "schema", Value: []byte(kind + ".v1")},
		{Key: "trace-id", Value: []byte(fmt.Sprintf("%s-%016x", g.session, rand.Uint64()))},
	}
}

func (g *gen) next() *kgo.Record {
	now := time.Now().UTC()
	ts := now.Format(time.RFC3339Nano)
	g.seq++
	r := rand.Float64()
	switch {
	case r < 0.70:
		sym := symbols[rand.IntN(len(symbols))]
		m := g.mid[sym] * (1 + rand.NormFloat64()*0.0008)
		g.mid[sym] = m
		spread := m * 0.0004
		q := quote{Symbol: sym, Bid: round(m-spread/2, 2), Ask: round(m+spread/2, 2),
			BidQty: 100 * (1 + rand.IntN(50)), AskQty: 100 * (1 + rand.IntN(50)),
			Venue: []string{"XNAS", "XNYS", "XIST"}[rand.IntN(3)], Seq: g.seq, TS: ts}
		b, _ := json.Marshal(q)
		return &kgo.Record{Topic: g.prefix + ".quotes", Key: []byte(sym), Value: b, Headers: g.headers("quote")}
	case r < 0.90 || len(g.recent) == 0:
		g.orderN++
		sym := symbols[rand.IntN(len(symbols))]
		o := order{OrderID: fmt.Sprintf("O-%s-%07d", g.session[:4], g.orderN), Account: fmt.Sprintf("ACC%04d", rand.IntN(500)),
			Symbol: sym, Side: []string{"BUY", "SELL"}[rand.IntN(2)], Type: []string{"LIMIT", "LIMIT", "MARKET"}[rand.IntN(3)],
			Qty: 10 * (1 + rand.IntN(100)), Price: round(g.mid[sym], 2), Status: "NEW", TS: ts}
		g.recent = append(g.recent, o)
		if len(g.recent) > 200 {
			g.recent = g.recent[1:]
		}
		b, _ := json.Marshal(o)
		return &kgo.Record{Topic: g.prefix + ".orders", Key: []byte(o.OrderID), Value: b, Headers: g.headers("order")}
	default:
		g.tradeN++
		o := g.recent[rand.IntN(len(g.recent))]
		t := trade{TradeID: fmt.Sprintf("T-%s-%07d", g.session[:4], g.tradeN), OrderID: o.OrderID, Symbol: o.Symbol,
			Side: o.Side, Qty: o.Qty / (1 + rand.IntN(3)), Price: round(g.mid[o.Symbol], 2), TS: ts}
		b, _ := json.Marshal(t)
		return &kgo.Record{Topic: g.prefix + ".trades", Key: []byte(o.OrderID), Value: b, Headers: g.headers("trade")}
	}
}
