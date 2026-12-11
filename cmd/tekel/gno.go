package main

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/Amadeus-22/tekel/internal/adapter/gno"
	"github.com/Amadeus-22/tekel/internal/adapter/kraken"
	"github.com/Amadeus-22/tekel/internal/adapter/kucoin"
	"github.com/Amadeus-22/tekel/internal/app"
	"github.com/Amadeus-22/tekel/internal/platform/config"
	"github.com/Amadeus-22/tekel/internal/platform/metrics"
)

// priceReport publishes the pipeline's prices to the Gno oracle realm when
// TEKEL_GNO_REALM is set; without it, it returns nil and runs nothing.
func priceReport(cfg config.Config, streams app.StreamLister, log *slog.Logger, m *metrics.Metrics) (*app.PriceReport, error) {
	g := cfg.Gno
	if !g.On() {
		return nil, nil
	}
	pub, err := gno.New(gno.Config{
		Gnokey: g.Gnokey, Home: g.Home, Key: g.Key, PasswordFile: g.PasswordFile,
		Remote: g.Remote, ChainID: g.ChainID, Realm: g.Realm,
		GasFee: g.GasFee, GasWanted: int64(g.GasWanted), Timeout: 30 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	return app.NewPriceReport(
		app.PriceReportConfig{Assets: g.Assets, Interval: g.Interval, FirstDelay: 15 * time.Second, MaxAge: g.MaxAge, Books: g.Books},
		app.PriceReportDeps{Streams: streams, Publisher: pub, Metrics: m, Logger: log, Books: bookReaders()},
	)
}

// bookReaders: the exchanges whose public order book TEKEL_GNO_BOOKS can name.
// Adding one: its BestBidAsk in internal/adapter/<exchange>, one entry here.
func bookReaders() map[string]app.BookReader {
	c := &http.Client{Timeout: 10 * time.Second}
	return map[string]app.BookReader{
		kucoin.Exchange: kucoin.Book{Client: c},
		kraken.Exchange: kraken.Book{Client: c},
	}
}
