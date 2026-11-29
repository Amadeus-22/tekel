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

// alertSender is one place alerts can go. build returns nil when the sender
// is not configured. Adding a sender: its type in internal/adapter/notify,
// its variables and validation in internal/platform/config, one row here.
type alertSender struct {
	name  string
	build func(cfg config.Config, client *http.Client) notify.Sender
}

var alertSenders = []alertSender{
	{"webhook", func(cfg config.Config, client *http.Client) notify.Sender {
		if cfg.WebhookURL == "" {
			return nil
		}
		return notify.Webhook{URL: cfg.WebhookURL, Client: client}
	}},
	{"telegram", func(cfg config.Config, client *http.Client) notify.Sender {
		if cfg.TelegramBotToken == "" {
			return nil
		}
		return notify.Telegram{Token: cfg.TelegramBotToken, ChatID: cfg.TelegramChatID, Client: client}
	}},
}

// senders returns the configured alert senders, in table order.
func senders(cfg config.Config, client *http.Client) []notify.Sender {
	var out []notify.Sender
	for _, s := range alertSenders {
		if built := s.build(cfg, client); built != nil {
			out = append(out, built)
		}
	}
	return out
}

// alerting wraps the incident store with notifications when a sender is
// configured; with none it returns the store itself and makes no connection.
func alerting(cfg config.Config, store app.IncidentStore, log *slog.Logger, m *metrics.Metrics) (app.IncidentStore, *notify.Store, error) {
	ss := senders(cfg, &http.Client{Timeout: 15 * time.Second})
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
