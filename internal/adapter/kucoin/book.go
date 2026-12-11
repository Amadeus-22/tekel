// Package kucoin reads KuCoin's public spot order book over REST, with no API
// key: the best bid and ask of one pair (Get Ticker, level 1).
// https://www.kucoin.com/docs-new/rest/spot-trading/market-data/get-ticker
package kucoin

import (
	"context"
	"fmt"
	"net/http"
	"net/url"

	"github.com/Amadeus-22/tekel/internal/adapter/httpjson"
	"github.com/Amadeus-22/tekel/internal/domain"
)

// Exchange identifies KuCoin in quotes and logs.
const Exchange = "kucoin"

// DefaultURL is the public REST API.
const DefaultURL = "https://api.kucoin.com"

// Book reads the order book; the zero value uses DefaultURL.
type Book struct {
	URL    string
	Client *http.Client
}

// BestBidAsk implements app.BookReader. symbol is KuCoin's, e.g. "GNOT-USDT".
func (b Book) BestBidAsk(ctx context.Context, symbol string) (bid, ask domain.Decimal, err error) {
	base := b.URL
	if base == "" {
		base = DefaultURL
	}
	var body struct {
		Code string `json:"code"`
		Msg  string `json:"msg"`
		Data *struct {
			BestBid string `json:"bestBid"`
			BestAsk string `json:"bestAsk"`
		} `json:"data"`
	}
	code, err := httpjson.Get(ctx, b.Client, base+"/api/v1/market/orderbook/level1?symbol="+url.QueryEscape(symbol), nil, &body)
	switch {
	case err != nil:
		return bid, ask, fmt.Errorf("kucoin: %w", err)
	case code/100 != 2 || body.Code != "200000":
		return bid, ask, fmt.Errorf("kucoin: HTTP %d, code %s: %s", code, body.Code, body.Msg)
	case body.Data == nil:
		return bid, ask, fmt.Errorf("kucoin: no order book for %s", symbol)
	}
	if bid, err = domain.ParseDecimal(body.Data.BestBid); err == nil {
		ask, err = domain.ParseDecimal(body.Data.BestAsk)
	}
	if err != nil {
		return bid, ask, fmt.Errorf("kucoin: %s book: %w", symbol, err)
	}
	return bid, ask, nil
}
