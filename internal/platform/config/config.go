// Package config reads Tekel's configuration from environment variables,
// once, at startup. Every variable is documented in the README table.
package config

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Amadeus-22/tekel/internal/domain"
)

// Config is the validated process configuration. It holds plain values (and
// domain stream keys); cmd/tekel maps them onto the packages that use them.
type Config struct {
	HTTPAddr        string
	LogLevel        string
	DataDir         string
	DBPath          string
	ShutdownTimeout time.Duration

	// Feeds holds one entry per declared source, in the order given to Load;
	// an entry with no symbols is off.
	Feeds []Feed

	ClockSkew time.Duration
	// ClockSkewOverrides holds per-stream clock-skew thresholds.
	ClockSkewOverrides  map[domain.StreamKey]time.Duration
	OutOfOrderTolerance time.Duration
	StaleAfter          time.Duration
	// StaleAfterOverrides holds per-stream stale thresholds.
	StaleAfterOverrides map[domain.StreamKey]time.Duration
	DuplicateWindow     int
	SpikeWindow         int
	SpikeK              float64
	SpikeMinDeviation   float64

	Buffer   int
	BarGrace time.Duration

	// Alerts: incident kinds to notify, and where. Each sender is off unless
	// configured; with none, nothing leaves the process.
	AlertKinds       []domain.IncidentKind
	WebhookURL       string
	TelegramBotToken string
	TelegramChatID   string
	// AlertFooter closes every alert, e.g. a link or a contact; empty for none.
	AlertFooter string

	// Reference prices (CoinMarketCap): off unless CMCAPIKey is set.
	CMCAPIKey          string
	CMCURL             string
	ReferenceInterval  time.Duration
	ReferenceThreshold float64

	// Gno price oracle: off unless Gno.Realm is set.
	Gno Gno
}

// Gno says where the price report publishes and with which key
// (internal/adapter/gno). The defaults point at the onyx-1 testnet.
type Gno struct {
	Realm        string
	Remote       string
	ChainID      string
	Key          string
	Home         string
	PasswordFile string
	Gnokey       string
	GasFee       string
	GasWanted    int
	Assets       []string
	// Books: order books read on each publish, for pairs that trade too
	// rarely for a fresh last trade (TEKEL_GNO_BOOKS, e.g. kucoin:GNOT-USDT).
	Books    []domain.StreamKey
	Interval time.Duration
	MaxAge   time.Duration
}

// On reports whether the price report runs.
func (g Gno) On() bool { return g.Realm != "" }

// Source declares the environment variables of one feed. The list of sources
// lives with the wiring (cmd/tekel/sources.go), so adding an exchange or a
// chain does not touch this package.
type Source struct {
	// Name is the exchange or chain name used in metrics, logs and
	// TEKEL_STALE_AFTER_OVERRIDES, e.g. "binance".
	Name string
	// URLKey and URLDefault: the endpoint variable and its default (empty
	// means the adapter picks one).
	URLKey, URLDefault string
	// SymbolsKey and SymbolsDefault: the comma-separated subscription list and
	// its default (empty means off unless set).
	SymbolsKey, SymbolsDefault string
	// Single means at most one value, e.g. a chain's network name.
	Single bool
}

// Feed is one source's endpoint and what to subscribe to there. An empty
// Symbols list turns the source off.
type Feed struct {
	Name    string
	URL     string
	Symbols []string
}

// On reports whether the feed is configured to run.
func (f Feed) On() bool { return len(f.Symbols) > 0 }

// Feed returns the feed named name, or nil if no source has that name.
func (c *Config) Feed(name string) *Feed {
	for i := range c.Feeds {
		if c.Feeds[i].Name == name {
			return &c.Feeds[i]
		}
	}
	return nil
}

// Lookup is os.LookupEnv's signature, injectable for tests.
type Lookup func(key string) (string, bool)

// FromEnv loads the configuration from the process environment.
func FromEnv(sources []Source) (Config, error) { return Load(os.LookupEnv, sources) }

// Load reads every variable through lookup and reports all problems at once, so
// a misconfigured deployment fails with the full list rather than one at a time.
func Load(lookup Lookup, sources []Source) (Config, error) {
	p := parser{lookup: lookup}
	c := Config{
		HTTPAddr:        p.str("TEKEL_HTTP_ADDR", "127.0.0.1:8080"),
		LogLevel:        p.str("TEKEL_LOG_LEVEL", "info"),
		DataDir:         p.str("TEKEL_DATA_DIR", "./data"),
		DBPath:          p.str("TEKEL_DB_PATH", "./tekel.db"),
		ShutdownTimeout: p.duration("TEKEL_SHUTDOWN_TIMEOUT", 10*time.Second),

		ClockSkew:           p.duration("TEKEL_CLOCK_SKEW", 2*time.Second),
		ClockSkewOverrides:  p.overrides("TEKEL_CLOCK_SKEW_OVERRIDES"),
		OutOfOrderTolerance: p.duration("TEKEL_OUT_OF_ORDER_TOLERANCE", 0),
		StaleAfter:          p.duration("TEKEL_STALE_AFTER", 60*time.Second),
		StaleAfterOverrides: p.overrides("TEKEL_STALE_AFTER_OVERRIDES"),
		DuplicateWindow:     p.integer("TEKEL_DUPLICATE_WINDOW", 10_000),
		SpikeWindow:         p.integer("TEKEL_SPIKE_WINDOW", 101),
		SpikeK:              p.float("TEKEL_SPIKE_K", 10),
		SpikeMinDeviation:   p.float("TEKEL_SPIKE_MIN_DEVIATION", 0.005),

		Buffer:   p.integer("TEKEL_BUFFER", 4096),
		BarGrace: p.duration("TEKEL_BAR_GRACE", 2*time.Second),

		AlertKinds:       p.kinds("TEKEL_ALERT_KINDS", "sequence_gap,stale_stream"),
		WebhookURL:       p.str("TEKEL_WEBHOOK_URL", ""),
		TelegramBotToken: p.str("TEKEL_TELEGRAM_BOT_TOKEN", ""),
		TelegramChatID:   p.str("TEKEL_TELEGRAM_CHAT_ID", ""),
		AlertFooter:      p.str("TEKEL_ALERT_FOOTER", ""),

		CMCAPIKey:          p.str("TEKEL_CMC_API_KEY", ""),
		CMCURL:             p.str("TEKEL_CMC_URL", "https://pro-api.coinmarketcap.com"),
		ReferenceInterval:  p.duration("TEKEL_REFERENCE_INTERVAL", 60*time.Second),
		ReferenceThreshold: p.float("TEKEL_REFERENCE_THRESHOLD", 0.01),

		Gno: Gno{
			Realm:        p.str("TEKEL_GNO_REALM", ""),
			Remote:       p.str("TEKEL_GNO_REMOTE", "https://rpc.onyx.testnets.gno.land:443"),
			ChainID:      p.str("TEKEL_GNO_CHAIN_ID", "onyx-1"),
			Key:          p.str("TEKEL_GNO_KEY", "tekel-reporter"),
			Home:         p.str("TEKEL_GNO_HOME", ""),
			PasswordFile: p.str("TEKEL_GNO_PASSWORD_FILE", ""),
			Gnokey:       p.str("TEKEL_GNO_GNOKEY", "gnokey"),
			GasFee:       p.str("TEKEL_GNO_GAS_FEE", "15000ugnot"),
			GasWanted:    p.integer("TEKEL_GNO_GAS_WANTED", 15_000_000),
			Assets:       p.list("TEKEL_GNO_ASSETS", "BTC/USD,ETH/USD"),
			Books:        p.streams("TEKEL_GNO_BOOKS"),
			Interval:     p.duration("TEKEL_GNO_INTERVAL", 60*time.Second),
			MaxAge:       p.duration("TEKEL_GNO_MAX_AGE", 30*time.Second),
		},
	}
	p.check(c.HTTPAddr != "", "TEKEL_HTTP_ADDR must not be empty")
	p.check(c.DataDir != "", "TEKEL_DATA_DIR must not be empty")
	p.check(c.DBPath != "", "TEKEL_DB_PATH must not be empty")
	keys := make([]string, 0, len(sources))
	for _, src := range sources {
		f := p.feed(src)
		f.Name = src.Name
		c.Feeds = append(c.Feeds, f)
		keys = append(keys, src.SymbolsKey)
		p.check(!src.Single || len(f.Symbols) <= 1, src.SymbolsKey+" must name one value")
	}
	p.check(slices.ContainsFunc(c.Feeds, Feed.On),
		"at least one of "+strings.Join(keys, ", ")+" must be set")
	p.check((c.TelegramBotToken == "") == (c.TelegramChatID == ""),
		"TEKEL_TELEGRAM_BOT_TOKEN and TEKEL_TELEGRAM_CHAT_ID must be set together")
	p.check(c.WebhookURL == "" || strings.HasPrefix(c.WebhookURL, "https://") || strings.HasPrefix(c.WebhookURL, "http://"),
		"TEKEL_WEBHOOK_URL must be an http(s) URL")
	p.check(c.ReferenceInterval >= 10*time.Second,
		"TEKEL_REFERENCE_INTERVAL must be at least 10s (each run spends API credits)")
	p.check(c.ReferenceThreshold > 0 && c.ReferenceThreshold < 1,
		"TEKEL_REFERENCE_THRESHOLD must be between 0 and 1 (0.01 = 1%)")
	if c.Gno.On() {
		p.check(strings.HasPrefix(c.Gno.Realm, "gno.land/r/"), "TEKEL_GNO_REALM must be a realm path (gno.land/r/…)")
		p.check(c.Gno.PasswordFile != "", "TEKEL_GNO_PASSWORD_FILE must be set when TEKEL_GNO_REALM is")
		p.check(c.Gno.Interval >= 10*time.Second, "TEKEL_GNO_INTERVAL must be at least 10s (each publish is a paid transaction)")
		p.check(c.Gno.MaxAge > 0, "TEKEL_GNO_MAX_AGE must be positive")
		p.check(c.Gno.GasWanted > 0, "TEKEL_GNO_GAS_WANTED must be positive")
		p.check(len(c.Gno.Assets) > 0, "TEKEL_GNO_ASSETS must name at least one asset")
	}
	p.check(c.ShutdownTimeout > 0, "TEKEL_SHUTDOWN_TIMEOUT must be positive")
	p.check(c.Buffer > 0, "TEKEL_BUFFER must be positive")
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		p.fail("TEKEL_LOG_LEVEL must be debug, info, warn or error, got %q", c.LogLevel)
	}
	if err := errors.Join(p.errs...); err != nil {
		return Config{}, fmt.Errorf("invalid configuration:\n%w", err)
	}
	return c, nil
}

type parser struct {
	lookup Lookup
	errs   []error
}

func (p *parser) fail(format string, args ...any) {
	p.errs = append(p.errs, fmt.Errorf(format, args...))
}

func (p *parser) check(ok bool, msg string) {
	if !ok {
		p.errs = append(p.errs, errors.New(msg))
	}
}

func (p *parser) str(key, def string) string {
	if v, ok := p.lookup(key); ok {
		return strings.TrimSpace(v)
	}
	return def
}

// list splits a comma-separated value. Set but empty means "none", which is
// how one exchange is disabled; unset means the default.
func (p *parser) list(key, def string) []string {
	var out []string
	for _, s := range strings.Split(p.str(key, def), ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// kinds reads a list of incident kinds.
func (p *parser) kinds(key, def string) []domain.IncidentKind {
	var out []domain.IncidentKind
	for _, s := range p.list(key, def) {
		k, err := domain.ParseIncidentKind(s)
		if err != nil {
			p.fail("%s: %v", key, err)
			continue
		}
		out = append(out, k)
	}
	return out
}

// feed reads one source's URL and symbol list.
func (p *parser) feed(src Source) Feed {
	return Feed{URL: p.str(src.URLKey, src.URLDefault), Symbols: p.list(src.SymbolsKey, src.SymbolsDefault)}
}

func (p *parser) duration(key string, def time.Duration) time.Duration {
	v, ok := p.lookup(key)
	if !ok {
		return def
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil || d < 0 {
		p.fail("%s: want a non-negative duration such as 30s, got %q", key, v)
		return def
	}
	return d
}

func (p *parser) integer(key string, def int) int {
	v, ok := p.lookup(key)
	if !ok {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		p.fail("%s: want an integer, got %q", key, v)
		return def
	}
	return n
}

func (p *parser) float(key string, def float64) float64 {
	v, ok := p.lookup(key)
	if !ok {
		return def
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil {
		p.fail("%s: want a number, got %q", key, v)
		return def
	}
	return f
}

// overrides parses "binance:BTCUSDT=10s,kraken:ETH/USD=5m".
func (p *parser) overrides(key string) map[domain.StreamKey]time.Duration {
	out := map[domain.StreamKey]time.Duration{}
	v, ok := p.lookup(key)
	if !ok {
		return out
	}
	for _, item := range strings.Split(v, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		stream, dur, found := strings.Cut(item, "=")
		k, isKey := streamKey(stream)
		d, err := time.ParseDuration(dur)
		if !found || !isKey || err != nil || d <= 0 {
			p.fail("%s: want exchange:SYMBOL=duration, got %q", key, item)
			continue
		}
		out[k] = d
	}
	return out
}

// streams reads a list of exchange:SYMBOL.
func (p *parser) streams(key string) []domain.StreamKey {
	var out []domain.StreamKey
	for _, item := range p.list(key, "") {
		k, ok := streamKey(item)
		if !ok {
			p.fail("%s: want exchange:SYMBOL, got %q", key, item)
			continue
		}
		out = append(out, k)
	}
	return out
}

// streamKey parses "exchange:SYMBOL".
func streamKey(s string) (domain.StreamKey, bool) {
	exchange, symbol, ok := strings.Cut(s, ":")
	return domain.StreamKey{Exchange: exchange, Symbol: symbol}, ok && exchange != "" && symbol != ""
}
