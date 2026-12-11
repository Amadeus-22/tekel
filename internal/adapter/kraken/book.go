package kraken

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/Amadeus-22/tekel/internal/adapter/httpjson"
	"github.com/Amadeus-22/tekel/internal/domain"
)

// DefaultRESTURL is Kraken's public REST API, used for order books.
const DefaultRESTURL = "https://api.kraken.com"

// Book reads the best bid and ask of one pair over REST, with no API key
// (Get Ticker Information); the zero value uses DefaultRESTURL.
// https://docs.kraken.com/api/docs/rest-api/get-ticker-information
type Book struct {
	URL    string
	Client *http.Client
}

// BestBidAsk implements app.BookReader. symbol is Kraken's REST pair, e.g. "GNOTUSD".
func (b Book) BestBidAsk(ctx context.Context, symbol string) (bid, ask domain.Decimal, err error) {
	base := b.URL
	if base == "" {
		base = DefaultRESTURL
	}
	var body struct {
		Error  []string `json:"error"`
		Result map[string]struct {
			Ask []string `json:"a"` // price, whole lot volume, lot volume
			Bid []string `json:"b"`
		} `json:"result"`
	}
	code, err := httpjson.Get(ctx, b.Client, base+"/0/public/Ticker?pair="+url.QueryEscape(symbol), nil, &body)
	switch {
	case err != nil:
		return bid, ask, fmt.Errorf("kraken: %w", err)
	case code/100 != 2 || len(body.Error) > 0:
		return bid, ask, fmt.Errorf("kraken: HTTP %d: %s", code, strings.Join(body.Error, "; "))
	case len(body.Result) != 1:
		return bid, ask, fmt.Errorf("kraken: %d pairs in the answer for %s", len(body.Result), symbol)
	}
	for _, t := range body.Result { // the one pair, keyed by Kraken's own name
		if len(t.Bid) == 0 || len(t.Ask) == 0 {
			return bid, ask, fmt.Errorf("kraken: %s has no bid or ask", symbol)
		}
		if bid, err = domain.ParseDecimal(t.Bid[0]); err == nil {
			ask, err = domain.ParseDecimal(t.Ask[0])
		}
	}
	if err != nil {
		return bid, ask, fmt.Errorf("kraken: %s book: %w", symbol, err)
	}
	return bid, ask, nil
}
