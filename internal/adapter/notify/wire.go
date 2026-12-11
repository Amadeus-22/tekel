package notify

import (
	"embed"
	"fmt"
	"html"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Amadeus-22/tekel/internal/domain"
)

// The Tekel Wire: every alert reads like a short news item, a headline, a
// lede with the numbers, the facts and why it matters. newStory holds the
// words once; Message renders them as plain text (webhooks) and caption as
// Telegram HTML under the kind's card.

//go:embed cards/*.png
var cards embed.FS

// card is the picture for kind, drawn by scripts/alert-cards.sh.
func card(kind domain.IncidentKind) []byte {
	b, _ := cards.ReadFile("cards/" + string(kind) + ".png")
	return b
}

// newsroom: per kind, the headline after "<Exchange> <symbol> " and why it
// matters. %s in a headline takes the window's length.
var newsroom = map[domain.IncidentKind]struct{ headline, meaning string }{
	domain.KindSequenceGap: {"lost trades while connected",
		"Trade IDs jumped with the connection up: those trades never arrived, so volume and candles for the window come up short."},
	domain.KindDuplicate: {"sent the same trade twice",
		"The exchange repeated a trade ID. Tekel counts it once, but a consumer that does not dedupe double-counts the volume."},
	domain.KindOutOfOrder: {"delivered trades out of order",
		"A trade arrived after a newer one. Anything built in arrival order, such as candles, may close on the wrong price."},
	domain.KindDelayed: {"data arrived late",
		"The exchange or node delivered data late. Whatever acted on it in real time was looking at an older market."},
	domain.KindClockSkew: {"clock runs ahead of Tekel's",
		"The source stamps data ahead of Tekel's clock, so joining this feed with others by time can misalign them."},
	domain.KindPriceSpike: {"printed a price spike",
		"One trade landed far from its neighbours. Check it before it moves a stop, an index or a backtest."},
	domain.KindStaleStream: {"went quiet for %s",
		"No trade arrived for longer than the limit. Quiet hours do this; repeats on one stream point to a stuck feed."},
	domain.KindDisconnect: {"connection dropped for %s",
		"The connection was down for the whole window. Data from it is missing, and Tekel records the gap instead of hiding it."},
	domain.KindPriceDeviation: {"drifted from CoinMarketCap",
		"The last trade is far from the CoinMarketCap reference: either this venue is off-market or the reference lags."},
}

// exchangeNames spells the exchanges Tekel ships with; others keep their id.
var exchangeNames = map[string]string{
	"binance": "Binance", "kraken": "Kraken", "coinbase": "Coinbase",
	"mercadobitcoin": "Mercado Bitcoin", "klever": "KleverChain",
}

type story struct {
	Exchange, Headline, Lede, Meaning string
	inc                               domain.Incident
}

// maxLede and maxFooter keep the caption under Telegram's 1024 characters
// whatever the detail and the footer.
const (
	maxLede   = 300
	maxFooter = 200
)

func newStory(inc domain.Incident) story {
	ex := exchangeNames[inc.Exchange]
	if ex == "" {
		ex = inc.Exchange
	}
	n := newsroom[inc.Kind]
	h := n.headline
	if strings.Contains(h, "%s") {
		if hasWindow(inc) {
			h = fmt.Sprintf(h, duration(inc.End.Sub(inc.Start)))
		} else {
			h = strings.TrimSuffix(strings.TrimSuffix(h, "%s"), " for ")
		}
	}
	return story{Exchange: ex, Headline: ex + " " + inc.Symbol + " " + h,
		Lede: lede(inc.Detail), Meaning: n.meaning, inc: inc}
}

func hasWindow(inc domain.Incident) bool { return !inc.Start.IsZero() && !inc.End.IsZero() }

// cut shortens s to n characters, marking the cut.
func cut(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n-1]) + "…"
}

// lede: the detail as a sentence, cut to maxLede characters.
func lede(detail string) string {
	if detail == "" {
		return ""
	}
	detail = cut(detail, maxLede)
	r, size := utf8.DecodeRuneInString(detail)
	return string(unicode.ToUpper(r)) + detail[size:] + "."
}

// duration in words, rounded to the unit people would say.
func duration(d time.Duration) string {
	plural := func(n int64, unit string) string {
		if n == 1 {
			return "1 " + unit
		}
		return fmt.Sprintf("%d %ss", n, unit)
	}
	switch {
	case d < time.Second:
		return "under a second"
	case d < 2*time.Minute:
		return plural(int64(d.Round(time.Second)/time.Second), "second")
	case d < 2*time.Hour:
		return plural(int64(d.Round(time.Minute)/time.Minute), "minute")
	default:
		return plural(int64(d.Round(time.Hour)/time.Hour), "hour")
	}
}

const (
	clock = "15:04:05"
	day   = "Mon 2 Jan 2006"
)

func (s story) window() string {
	return s.inc.Start.UTC().Format(clock) + " → " + s.inc.End.UTC().Format(clock) + " UTC"
}

// Message is the plain-text alert webhooks post (Slack, Discord, your own).
// A non-empty footer (TEKEL_ALERT_FOOTER) closes it.
func Message(inc domain.Incident, footer string) string {
	s := newStory(inc)
	var b strings.Builder
	b.WriteString("Tekel Wire · " + s.Headline + "\n")
	if s.Lede != "" {
		b.WriteString(s.Lede + "\n")
	}
	if hasWindow(inc) {
		b.WriteString("Window " + s.window() + " · ")
	}
	fmt.Fprintf(&b, "detected %s UTC · check %s\n", inc.DetectedAt.UTC().Format(day+" "+clock), inc.Kind)
	b.WriteString("Why it matters: " + s.Meaning)
	if footer != "" {
		b.WriteString("\n" + cut(footer, maxFooter))
	}
	return b.String()
}

// caption is the Telegram HTML under the card, closed by footer if set.
func caption(inc domain.Incident, footer string) string {
	s := newStory(inc)
	e := html.EscapeString
	var b strings.Builder
	fmt.Fprintf(&b, "<b>📰 TEKEL WIRE</b> · %s UTC\n\n", inc.DetectedAt.UTC().Format(day+", 15:04"))
	b.WriteString("<b>" + e(s.Headline) + "</b>\n")
	if s.Lede != "" {
		b.WriteString("<i>" + e(s.Lede) + "</i>\n")
	}
	b.WriteString("\n")
	fact := func(k, v string) { b.WriteString("<b>" + k + ":</b> " + v + "\n") }
	fact("Exchange", e(s.Exchange))
	fact("Pair", e(inc.Symbol))
	fact("Check", "<code>"+e(string(inc.Kind))+"</code>")
	if hasWindow(inc) {
		fact("Window", s.window()+" ("+duration(inc.End.Sub(inc.Start))+")")
	}
	if inc.TradeID != 0 {
		fact("Trade", fmt.Sprint(inc.TradeID))
	}
	fact("Detected", inc.DetectedAt.UTC().Format(clock)+" UTC")
	b.WriteString("\n<b>Why it matters</b>\n" + e(s.Meaning))
	if footer != "" {
		b.WriteString("\n\n" + e(cut(footer, maxFooter)))
	}
	return b.String()
}
