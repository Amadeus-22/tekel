package main

import (
	"net/http"

	"github.com/Amadeus-22/tekel/internal/adapter/notify"
	"github.com/Amadeus-22/tekel/internal/platform/config"
)

// output is an optional destination for what the pipeline finds, beyond the
// incident store and the LEAN bars that every run writes. Each one is off
// unless its configuration is set. This table is the only place that lists
// them, the way sources.go lists the inputs; adding an output is a new
// package under internal/adapter plus one row here.
type output struct {
	name string
	// sender builds an alert sender, or returns nil when the output is off.
	sender func(cfg config.Config, client *http.Client) notify.Sender
}

var outputs = []output{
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

// alertSenders returns the senders of the outputs that are on, in table order.
func alertSenders(cfg config.Config, client *http.Client) []notify.Sender {
	var senders []notify.Sender
	for _, o := range outputs {
		if s := o.sender(cfg, client); s != nil {
			senders = append(senders, s)
		}
	}
	return senders
}
