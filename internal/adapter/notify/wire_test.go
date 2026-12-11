package notify

import (
	"bytes"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Amadeus-22/tekel/internal/domain"
)

// quiet is the stale-stream alert Kraken ETH/USD raised on 2026-12-10.
func quiet() domain.Incident {
	end := time.Date(2026, 12, 10, 8, 17, 3, 0, time.UTC)
	return domain.Incident{Exchange: "kraken", Symbol: "ETH/USD", Kind: domain.KindStaleStream,
		DetectedAt: end, Start: end.Add(-60913 * time.Millisecond), End: end,
		Detail: "no trade for 1m0.913s (threshold 1m0s)"}
}

func TestEveryKindHasAStoryAndACard(t *testing.T) {
	seen := map[string]domain.IncidentKind{}
	for _, k := range domain.IncidentKinds {
		s := newStory(domain.Incident{Exchange: "binance", Symbol: "BTCUSDT", Kind: k})
		if s.Headline == "" || s.Meaning == "" {
			t.Errorf("%s: headline %q, meaning %q", k, s.Headline, s.Meaning)
		}
		if other, dup := seen[s.Meaning]; dup {
			t.Errorf("%s and %s share their explanation", k, other)
		}
		seen[s.Meaning] = k
		if png := card(k); !bytes.HasPrefix(png, []byte("\x89PNG")) {
			t.Errorf("%s: no card; run scripts/alert-cards.sh", k)
		}
	}
}

func TestMessage(t *testing.T) {
	want := "Tekel Wire · Kraken ETH/USD went quiet for 61 seconds\n" +
		"No trade for 1m0.913s (threshold 1m0s).\n" +
		"Window 08:16:02 → 08:17:03 UTC · detected Thu 10 Dec 2026 08:17:03 UTC · check stale_stream\n" +
		"Why it matters: No trade arrived for longer than the limit. Quiet hours do this; " +
		"repeats on one stream point to a stuck feed."
	if got := Message(quiet(), ""); got != want {
		t.Fatalf("Message =\n%s\nwant\n%s", got, want)
	}
}

func TestCaption(t *testing.T) {
	want := "<b>📰 TEKEL WIRE</b> · Thu 10 Dec 2026, 08:17 UTC\n\n" +
		"<b>Kraken ETH/USD went quiet for 61 seconds</b>\n" +
		"<i>No trade for 1m0.913s (threshold 1m0s).</i>\n\n" +
		"<b>Exchange:</b> Kraken\n" +
		"<b>Pair:</b> ETH/USD\n" +
		"<b>Check:</b> <code>stale_stream</code>\n" +
		"<b>Window:</b> 08:16:02 → 08:17:03 UTC (61 seconds)\n" +
		"<b>Detected:</b> 08:17:03 UTC\n\n" +
		"<b>Why it matters</b>\n" +
		"No trade arrived for longer than the limit. Quiet hours do this; " +
		"repeats on one stream point to a stuck feed."
	if got := caption(quiet(), ""); got != want {
		t.Fatalf("caption =\n%s\nwant\n%s", got, want)
	}
}

// Exchange data reaches the caption: it must not be read as markup.
func TestCaptionEscapesHTML(t *testing.T) {
	inc := quiet()
	inc.Symbol, inc.Detail = "<b>X&Y</b>", "a < b"
	got := caption(inc, "")
	if strings.Contains(got, "<b>X") || !strings.Contains(got, "&lt;b&gt;X&amp;Y&lt;/b&gt;") || !strings.Contains(got, "A &lt; b.") {
		t.Fatalf("not escaped:\n%s", got)
	}
}

// Telegram refuses a photo caption over 1024 characters.
func TestCaptionFitsTelegramLimit(t *testing.T) {
	inc := quiet()
	inc.Detail = strings.Repeat("é", 3000)
	if n := utf8.RuneCountInString(caption(inc, strings.Repeat("f", 5000))); n > 1024 {
		t.Fatalf("caption is %d characters", n)
	}
}

func TestStoryWithoutWindow(t *testing.T) {
	inc := domain.Incident{Exchange: "mercadobitcoin", Symbol: "BTC-BRL", Kind: domain.KindDuplicate,
		DetectedAt: time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC), TradeID: 42, Detail: "trade 42 seen twice"}
	got := caption(inc, "")
	for _, want := range []string{"<b>Mercado Bitcoin BTC-BRL sent the same trade twice</b>", "<b>Trade:</b> 42"} {
		if !strings.Contains(got, want) {
			t.Errorf("caption lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "Window") {
		t.Errorf("point incident shows a window:\n%s", got)
	}
}

func TestDuration(t *testing.T) {
	for d, want := range map[time.Duration]string{
		300 * time.Millisecond:   "under a second",
		time.Second:              "1 second",
		60913 * time.Millisecond: "61 seconds",
		5 * time.Minute:          "5 minutes",
		3 * time.Hour:            "3 hours",
	} {
		if got := duration(d); got != want {
			t.Errorf("duration(%s) = %q, want %q", d, got, want)
		}
	}
}

// The footer (TEKEL_ALERT_FOOTER) closes the story in both renderings.
func TestFooterClosesTheStory(t *testing.T) {
	footer := "🛠 Market-data monitoring <for hire>"
	if got := caption(quiet(), footer); !strings.HasSuffix(got, "stuck feed.\n\n🛠 Market-data monitoring &lt;for hire&gt;") {
		t.Errorf("caption does not end with the escaped footer:\n%s", got)
	}
	if got := Message(quiet(), footer); !strings.HasSuffix(got, "stuck feed.\n"+footer) {
		t.Errorf("message does not end with the footer:\n%s", got)
	}
}
