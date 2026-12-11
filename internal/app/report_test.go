package app

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Amadeus-22/tekel/internal/domain"
)

type published struct {
	asset  string
	quotes []PriceQuote
}

type fakePublisher struct {
	calls []published
	err   error
}

func (f *fakePublisher) Publish(_ context.Context, asset string, quotes []PriceQuote) error {
	f.calls = append(f.calls, published{asset, quotes})
	return f.err
}

type fakeReportMetrics struct{ ok, failed int }

func (f *fakeReportMetrics) PricePublished(_ string, ok bool) {
	if ok {
		f.ok++
	} else {
		f.failed++
	}
}

var reportNow = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

func trade(exchange, symbol, price string, age time.Duration, connected bool) StreamStatus {
	return StreamStatus{Exchange: exchange, Symbol: symbol, Kind: domain.StreamTrades, Connected: connected,
		LastPrice: price, LastExchangeTime: reportNow.Add(-age)}
}

func newTestReport(t *testing.T, streams []StreamStatus, pub *fakePublisher, m *fakeReportMetrics) *PriceReport {
	t.Helper()
	r, err := NewPriceReport(
		PriceReportConfig{Assets: []string{"BTC/USD", "ETH/USD"}, Interval: time.Minute, MaxAge: 30 * time.Second},
		PriceReportDeps{Streams: fakeLister(streams), Publisher: pub, Metrics: m,
			Logger: slog.New(slog.DiscardHandler), Now: func() time.Time { return reportNow }})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestPriceReportGroupsFreshStreamsByAsset(t *testing.T) {
	pub, m := &fakePublisher{}, &fakeReportMetrics{}
	newTestReport(t, []StreamStatus{
		trade("binance", "BTCUSDT", "91050.12", time.Second, true),
		trade("kraken", "BTC/USD", "91048", 2*time.Second, true),
		trade("coinbase", "BTC-USD", "91055.5", time.Second, true),
		trade("coinbase", "ETH-USD", "3100.1", time.Second, true),
	}, pub, m).Publish(context.Background())

	got := map[string]string{}
	for _, c := range pub.calls {
		var parts []string
		for _, q := range c.quotes {
			parts = append(parts, q.Source+"="+q.Price.String())
		}
		got[c.asset] = strings.Join(parts, ",")
	}
	want := map[string]string{
		"BTC/USD": "binance=91050.12,kraken=91048,coinbase=91055.5",
		"ETH/USD": "coinbase=3100.1",
	}
	if len(got) != len(want) || got["BTC/USD"] != want["BTC/USD"] || got["ETH/USD"] != want["ETH/USD"] {
		t.Fatalf("published %v, want %v", got, want)
	}
	if m.ok != 2 || m.failed != 0 {
		t.Errorf("metrics ok=%d failed=%d, want 2 and 0", m.ok, m.failed)
	}
	if q := pub.calls[0].quotes[1]; !q.Time.Equal(reportNow.Add(-2 * time.Second)) {
		t.Errorf("quote time %v, want the exchange time of the last trade", q.Time)
	}
}

func TestPriceReportLeavesOutUnusableStreams(t *testing.T) {
	block := StreamStatus{Exchange: "klever", Symbol: "testnet", Kind: domain.StreamBlocks, Connected: true,
		LastPrice: "1", LastExchangeTime: reportNow}
	pub := &fakePublisher{}
	newTestReport(t, []StreamStatus{
		trade("binance", "BTCUSDT", "91050", time.Minute, true), // stale
		trade("kraken", "BTC/USD", "91048", time.Second, false), // disconnected
		trade("coinbase", "BTC-USD", "", time.Second, true),     // no trade yet
		trade("coinbase", "SOL-USD", "140", time.Second, true),  // asset not configured
		trade("mercadobitcoin", "BTC-BRL", "500000", 0, true),   // BTC/BRL not configured
		block, // chain blocks are not prices
	}, pub, &fakeReportMetrics{}).Publish(context.Background())
	if len(pub.calls) != 0 {
		t.Fatalf("published %+v, want nothing", pub.calls)
	}
}

func TestPriceReportCountsFailuresAndKeepsGoing(t *testing.T) {
	pub, m := &fakePublisher{err: errors.New("node down")}, &fakeReportMetrics{}
	newTestReport(t, []StreamStatus{
		trade("binance", "BTCUSDT", "91050", time.Second, true),
		trade("binance", "ETHUSDT", "3100", time.Second, true),
	}, pub, m).Publish(context.Background())
	if len(pub.calls) != 2 || m.failed != 2 || m.ok != 0 {
		t.Fatalf("calls=%d failed=%d ok=%d, want both assets tried and counted as failed", len(pub.calls), m.failed, m.ok)
	}
}

func TestNewPriceReportValidates(t *testing.T) {
	deps := PriceReportDeps{Streams: fakeLister(nil), Publisher: &fakePublisher{}, Metrics: &fakeReportMetrics{},
		Logger: slog.New(slog.DiscardHandler)}
	for name, cfg := range map[string]PriceReportConfig{
		"no assets":   {Interval: time.Minute, MaxAge: time.Minute},
		"no interval": {Assets: []string{"BTC/USD"}, MaxAge: time.Minute},
		"no max age":  {Assets: []string{"BTC/USD"}, Interval: time.Minute},
	} {
		if _, err := NewPriceReport(cfg, deps); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, err := NewPriceReport(PriceReportConfig{Assets: []string{"BTC/USD"}, Interval: time.Minute, MaxAge: time.Minute},
		PriceReportDeps{}); err == nil {
		t.Error("missing deps: no error")
	}
}

type fakeBook struct {
	bid, ask string
	err      error
	asked    []string
}

func (f *fakeBook) BestBidAsk(_ context.Context, symbol string) (bid, ask domain.Decimal, err error) {
	f.asked = append(f.asked, symbol)
	if f.err != nil {
		return domain.Decimal{}, domain.Decimal{}, f.err
	}
	return domain.MustDecimal(f.bid), domain.MustDecimal(f.ask), nil
}

func newBookReport(t *testing.T, pub *fakePublisher, books map[string]BookReader, pairs ...domain.StreamKey) *PriceReport {
	t.Helper()
	r, err := NewPriceReport(
		PriceReportConfig{Assets: []string{"BTC/USD", "GNOT/USD"}, Interval: time.Minute, MaxAge: 30 * time.Second, Books: pairs},
		PriceReportDeps{Streams: fakeLister([]StreamStatus{trade("kraken", "BTC/USD", "90000", time.Second, true)}),
			Publisher: pub, Metrics: &fakeReportMetrics{}, Books: books,
			Logger: slog.New(slog.DiscardHandler), Now: func() time.Time { return reportNow }})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// A pair that trades rarely (GNOT) is quoted from the order book: the middle
// of the best bid and ask, read when the report publishes.
func TestPriceReportQuotesThinPairsFromTheBook(t *testing.T) {
	pub := &fakePublisher{}
	kucoin := &fakeBook{bid: "0.04451", ask: "0.04454"}
	kraken := &fakeBook{bid: "0.04456", ask: "0.04457"}
	newBookReport(t, pub, map[string]BookReader{"kucoin": kucoin, "kraken": kraken},
		domain.StreamKey{Exchange: "kucoin", Symbol: "GNOT-USDT"}, domain.StreamKey{Exchange: "kraken", Symbol: "GNOTUSD"}).Publish(context.Background())

	if len(pub.calls) != 2 || pub.calls[1].asset != "GNOT/USD" {
		t.Fatalf("published %+v, want BTC/USD then GNOT/USD", pub.calls)
	}
	got := pub.calls[1].quotes
	want := []PriceQuote{
		{Source: "kucoin", Price: domain.MustDecimal("0.044525"), Time: reportNow},
		{Source: "kraken", Price: domain.MustDecimal("0.044565"), Time: reportNow},
	}
	if len(got) != len(want) {
		t.Fatalf("GNOT/USD quotes = %+v", got)
	}
	for i := range want {
		if got[i].Source != want[i].Source || got[i].Price.String() != want[i].Price.String() || !got[i].Time.Equal(want[i].Time) {
			t.Errorf("quote %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if len(kucoin.asked) != 1 || kucoin.asked[0] != "GNOT-USDT" {
		t.Errorf("kucoin asked for %v", kucoin.asked)
	}
}

// A book that cannot be read, or is empty or crossed, is left out; the
// other quotes are still published.
func TestPriceReportLeavesOutUnusableBooks(t *testing.T) {
	for name, bad := range map[string]*fakeBook{
		"error":   {err: errors.New("timeout")},
		"zero":    {bid: "0", ask: "0.0445"},
		"crossed": {bid: "0.0450", ask: "0.0445"},
	} {
		pub := &fakePublisher{}
		newBookReport(t, pub, map[string]BookReader{"kucoin": bad, "kraken": &fakeBook{bid: "0.04456", ask: "0.04457"}},
			domain.StreamKey{Exchange: "kucoin", Symbol: "GNOT-USDT"}, domain.StreamKey{Exchange: "kraken", Symbol: "GNOTUSD"}).Publish(context.Background())
		if len(pub.calls) != 2 || len(pub.calls[1].quotes) != 1 || pub.calls[1].quotes[0].Source != "kraken" {
			t.Errorf("%s: published %+v, want only kraken for GNOT/USD", name, pub.calls)
		}
	}
}

func TestNewPriceReportValidatesBooks(t *testing.T) {
	books := map[string]BookReader{"kucoin": &fakeBook{}}
	deps := PriceReportDeps{Streams: fakeLister(nil), Publisher: &fakePublisher{}, Metrics: &fakeReportMetrics{},
		Logger: slog.New(slog.DiscardHandler), Books: books}
	for name, pair := range map[string]domain.StreamKey{
		"no reader":        {Exchange: "binance", Symbol: "GNOTUSDT"},
		"unknown pair":     {Exchange: "kucoin", Symbol: "GNOT"},
		"asset not wanted": {Exchange: "kucoin", Symbol: "SOL-USDT"},
	} {
		cfg := PriceReportConfig{Assets: []string{"GNOT/USD"}, Interval: time.Minute, MaxAge: time.Minute, Books: []domain.StreamKey{pair}}
		if _, err := NewPriceReport(cfg, deps); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
