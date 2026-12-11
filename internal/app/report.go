package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"slices"
	"time"

	"github.com/Amadeus-22/tekel/internal/domain"
	"github.com/Amadeus-22/tekel/internal/domain/reference"
)

// PriceQuote is one exchange's last trade price for an asset.
type PriceQuote struct {
	Source string // exchange name, e.g. "binance"
	Price  domain.Decimal
	Time   time.Time // exchange time of the trade
}

// PricePublisher sends the quotes of one asset ("BTC/USD") to a place where
// others can check them, such as an on-chain oracle. The Gno adapter
// implements it.
type PricePublisher interface {
	Publish(ctx context.Context, asset string, quotes []PriceQuote) error
}

// BookReader reads the best bid and ask of one pair from an exchange's public
// API. The report quotes pairs that trade too rarely for a fresh last trade
// (GNOT) from the middle of the book.
type BookReader interface {
	BestBidAsk(ctx context.Context, symbol string) (bid, ask domain.Decimal, err error)
}

// PriceReportMetrics counts publish attempts.
type PriceReportMetrics interface {
	PricePublished(asset string, ok bool)
}

// PriceReportConfig tunes the price report.
type PriceReportConfig struct {
	// Assets to publish, as "BASE/QUOTE" in reference spelling ("BTC/USD").
	// Each one costs a transaction per interval, so the list is explicit.
	Assets []string
	// Interval between publishes; FirstDelay before the first one.
	Interval, FirstDelay time.Duration
	// MaxAge leaves out a stream whose last trade is older than this.
	MaxAge time.Duration
	// Books are the order books read on each publish, in this order, after
	// the streams: the exchange (a key of PriceReportDeps.Books) and its own
	// symbol, e.g. {kucoin GNOT-USDT}.
	Books []domain.StreamKey
}

// PriceReportDeps are the price report's collaborators.
type PriceReportDeps struct {
	Streams   StreamLister
	Publisher PricePublisher
	Metrics   PriceReportMetrics
	Logger    *slog.Logger
	// Books reads order books by exchange name; needed for cfg.Books.
	Books map[string]BookReader
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// PriceReport publishes, on a timer, the last trade price of every connected
// and fresh exchange stream, grouped by asset. It sends what Tekel measured;
// judging the quotes (median, agreement) is the receiver's job.
type PriceReport struct {
	cfg PriceReportConfig
	d   PriceReportDeps
}

// NewPriceReport validates cfg and deps.
func NewPriceReport(cfg PriceReportConfig, d PriceReportDeps) (*PriceReport, error) {
	var errs []error
	if len(cfg.Assets) == 0 {
		errs = append(errs, errors.New("at least one asset is required"))
	}
	if cfg.Interval <= 0 || cfg.MaxAge <= 0 {
		errs = append(errs, errors.New("interval and max age must be positive"))
	}
	if d.Streams == nil || d.Publisher == nil || d.Metrics == nil || d.Logger == nil {
		errs = append(errs, errors.New("streams, publisher, metrics and logger are required"))
	}
	for _, b := range cfg.Books {
		asset, ok := reference.AssetFor(b.Symbol)
		switch {
		case d.Books[b.Exchange] == nil:
			errs = append(errs, fmt.Errorf("no order book reader for %s", b.Exchange))
		case !ok:
			errs = append(errs, fmt.Errorf("%s %q is not a pair", b.Exchange, b.Symbol))
		case !slices.Contains(cfg.Assets, asset.String()):
			errs = append(errs, fmt.Errorf("%s %s is %s, which is not in the assets", b.Exchange, b.Symbol, asset))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("new price report: %w", err)
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	return &PriceReport{cfg: cfg, d: d}, nil
}

// Run publishes once per interval until ctx ends. A failed publish is logged,
// counted and retried on the next tick; it never stops Tekel.
func (r *PriceReport) Run(ctx context.Context) error {
	return runEvery(ctx, r.cfg.FirstDelay, r.cfg.Interval, r.Publish)
}

// Publish sends one round: every configured asset that has quotes.
func (r *PriceReport) Publish(ctx context.Context) {
	byAsset := r.quotes()
	r.addBooks(ctx, byAsset)
	for _, asset := range r.cfg.Assets {
		quotes := byAsset[asset]
		if len(quotes) == 0 {
			r.d.Logger.Debug("price report: no fresh quotes", "asset", asset)
			continue
		}
		err := r.d.Publisher.Publish(ctx, asset, quotes)
		r.d.Metrics.PricePublished(asset, err == nil)
		if err != nil {
			r.d.Logger.Warn("price report: publish failed", "asset", asset, "error", err.Error())
		}
	}
}

// quotes groups the usable trade streams by reference asset.
func (r *PriceReport) quotes() map[string][]PriceQuote {
	now := r.d.Now()
	out := map[string][]PriceQuote{}
	for _, s := range r.d.Streams.Streams() {
		if s.Kind != domain.StreamTrades || !s.Connected || now.Sub(s.LastExchangeTime) > r.cfg.MaxAge {
			continue
		}
		asset, ok := reference.AssetFor(s.Symbol)
		if !ok || !slices.Contains(r.cfg.Assets, asset.String()) {
			continue
		}
		price, err := domain.ParseDecimal(s.LastPrice)
		if err != nil || price.IsZero() {
			continue
		}
		out[asset.String()] = append(out[asset.String()], PriceQuote{Source: s.Exchange, Price: price, Time: s.LastExchangeTime})
	}
	return out
}

// addBooks quotes each configured order book at the middle of its best bid
// and ask, stamped with the time it was read. A book that cannot be read, or
// is empty or crossed, is left out of this round.
func (r *PriceReport) addBooks(ctx context.Context, byAsset map[string][]PriceQuote) {
	for _, b := range r.cfg.Books {
		asset, _ := reference.AssetFor(b.Symbol)
		bid, ask, err := r.d.Books[b.Exchange].BestBidAsk(ctx, b.Symbol)
		if err == nil && (bid.IsZero() || ask.IsZero() || bid.Rat().Cmp(ask.Rat()) > 0) {
			err = fmt.Errorf("unusable book: bid %s, ask %s", bid, ask)
		}
		if err != nil {
			r.d.Logger.Warn("price report: order book left out", "exchange", b.Exchange, "symbol", b.Symbol, "error", err.Error())
			continue
		}
		mid := new(big.Rat).Add(bid.Rat(), ask.Rat())
		mid.Quo(mid, big.NewRat(2, 1))
		price := domain.MustDecimal(domain.FormatRat(mid))
		byAsset[asset.String()] = append(byAsset[asset.String()], PriceQuote{Source: b.Exchange, Price: price, Time: r.d.Now()})
	}
}
