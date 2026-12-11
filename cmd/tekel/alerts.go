package main

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/Amadeus-22/tekel/internal/adapter/notify"
	"github.com/Amadeus-22/tekel/internal/app"
	"github.com/Amadeus-22/tekel/internal/platform/config"
	"github.com/Amadeus-22/tekel/internal/platform/metrics"
)

// buildSenders returns the configured alert senders. Adding a sender: its
// type in internal/adapter/notify, its variables and validation in
// internal/platform/config, one "if" here.
func buildSenders(cfg config.Config, client *http.Client) []notify.Sender {
	var out []notify.Sender
	if cfg.WebhookURL != "" {
		out = append(out, notify.Webhook{URL: cfg.WebhookURL, Footer: cfg.AlertFooter, Client: client})
	}
	if cfg.TelegramBotToken != "" {
		out = append(out, notify.Telegram{Token: cfg.TelegramBotToken, ChatID: cfg.TelegramChatID, Footer: cfg.AlertFooter, Client: client})
	}
	return out
}

// alerting wraps the incident store with notifications when a sender is
// configured; with none it returns the store itself and makes no connection.
func alerting(cfg config.Config, store app.IncidentStore, log *slog.Logger, m *metrics.Metrics) (app.IncidentStore, *notify.Store, error) {
	ss := buildSenders(cfg, &http.Client{Timeout: 15 * time.Second})
	if len(ss) == 0 || len(cfg.AlertKinds) == 0 {
		return store, nil, nil
	}
	nc := notify.DefaultConfig()
	nc.Kinds, nc.Logger, nc.Count = cfg.AlertKinds, log, m.Alert
	n, err := notify.New(store, ss, nc)
	if err != nil {
		return nil, nil, err
	}
	return n, n, nil
}
