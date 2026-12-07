package main

import (
	"log/slog"
	"time"

	"github.com/Amadeus-22/tekel/internal/adapter/gno"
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
		app.PriceReportConfig{Assets: g.Assets, Interval: g.Interval, FirstDelay: 15 * time.Second, MaxAge: g.MaxAge},
		app.PriceReportDeps{Streams: streams, Publisher: pub, Metrics: m, Logger: log},
	)
}
