package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Amadeus-22/tekel/internal/domain"
)

// Webhook posts to an incoming webhook. The body is picked by host: Slack
// takes {"text"}, Discord {"content"}, anything else gets {"text"} plus the
// incident as structured fields, for your own receiver.
type Webhook struct {
	URL string
	// Footer closes every message (TEKEL_ALERT_FOOTER); empty for none.
	Footer string
	Client *http.Client
}

// Name implements Sender.
func (w Webhook) Name() string { return "webhook" }

// Send implements Sender.
func (w Webhook) Send(ctx context.Context, inc domain.Incident) error {
	text := Message(inc, w.Footer)
	u, err := url.Parse(w.URL)
	if err != nil {
		return fmt.Errorf("webhook url: %w", err)
	}
	var body any
	switch host := strings.ToLower(u.Hostname()); {
	case host == "hooks.slack.com":
		body = map[string]string{"text": text}
	case host == "discord.com" || host == "discordapp.com":
		body = map[string]string{"content": text}
	default:
		body = genericPayload{Text: text, Incident: payloadIncident(inc)}
	}
	return postJSON(ctx, w.Client, w.URL, body, "webhook")
}

type genericPayload struct {
	Text     string          `json:"text"`
	Incident incidentPayload `json:"incident"`
}

type incidentPayload struct {
	Exchange   string    `json:"exchange"`
	Symbol     string    `json:"symbol"`
	Kind       string    `json:"kind"`
	DetectedAt time.Time `json:"detected_at"`
	Start      time.Time `json:"start,omitzero"`
	End        time.Time `json:"end,omitzero"`
	Detail     string    `json:"detail,omitempty"`
}

func payloadIncident(inc domain.Incident) incidentPayload {
	return incidentPayload{Exchange: inc.Exchange, Symbol: inc.Symbol, Kind: string(inc.Kind),
		DetectedAt: inc.DetectedAt.UTC(), Start: inc.Start.UTC(), End: inc.End.UTC(), Detail: inc.Detail}
}

// TelegramAPI is the Bot API base URL; tests point it at a local server.
const TelegramAPI = "https://api.telegram.org"

// Telegram sends with a bot to one chat.
type Telegram struct {
	Token  string
	ChatID string
	// Footer closes every caption (TEKEL_ALERT_FOOTER); empty for none.
	Footer string
	// API defaults to TelegramAPI.
	API    string
	Client *http.Client
}

// Name implements Sender.
func (t Telegram) Name() string { return "telegram" }

// Send implements Sender: the kind's card with the story as its caption.
func (t Telegram) Send(ctx context.Context, inc domain.Incident) error {
	api := t.API
	if api == "" {
		api = TelegramAPI
	}
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for _, f := range [][2]string{{"chat_id", t.ChatID}, {"parse_mode", "HTML"}, {"caption", caption(inc, t.Footer)}} {
		if err := mw.WriteField(f[0], f[1]); err != nil {
			return fmt.Errorf("telegram: encode: %w", err)
		}
	}
	photo, err := mw.CreateFormFile("photo", string(inc.Kind)+".png")
	if err == nil {
		_, err = photo.Write(card(inc.Kind))
	}
	if err == nil {
		err = mw.Close()
	}
	if err != nil {
		return fmt.Errorf("telegram: encode: %w", err)
	}
	// The token is part of the URL: post never puts the URL in an error.
	return post(ctx, t.Client, api+"/bot"+t.Token+"/sendPhoto", mw.FormDataContentType(), &body, "telegram")
}

// postJSON posts body as JSON; see post.
func postJSON(ctx context.Context, c *http.Client, target string, body any, name string) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("%s: encode: %w", name, err)
	}
	return post(ctx, c, target, "application/json", bytes.NewReader(raw), name)
}

// post sends body and fails on a non-2xx answer. Errors name the sender,
// never the URL, which may carry a secret.
func post(ctx context.Context, c *http.Client, target, contentType string, body io.Reader, name string) error {
	if c == nil {
		c = http.DefaultClient
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, body)
	if err != nil {
		return fmt.Errorf("%s: build request", name)
	}
	req.Header.Set("Content-Type", contentType)
	resp, err := c.Do(req)
	if err != nil {
		var uerr *url.Error
		if errors.As(err, &uerr) {
			err = uerr.Err // drop the URL
		}
		return fmt.Errorf("%s: post: %w", name, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return fmt.Errorf("%s: HTTP %d: %s", name, resp.StatusCode, bytes.TrimSpace(msg))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}
