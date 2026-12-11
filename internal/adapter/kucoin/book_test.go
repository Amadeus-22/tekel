package kucoin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// serve answers with a file recorded from the KuCoin public API.
func serve(t *testing.T, file string) (*httptest.Server, *string) {
	t.Helper()
	var query string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.Path + "?" + r.URL.RawQuery
		raw, err := os.ReadFile("testdata/" + file)
		if err != nil {
			t.Error(err)
		}
		_, _ = w.Write(raw)
	}))
	t.Cleanup(srv.Close)
	return srv, &query
}

func TestBestBidAsk(t *testing.T) {
	srv, query := serve(t, "level1_gnot_usdt.json")
	bid, ask, err := Book{URL: srv.URL}.BestBidAsk(context.Background(), "GNOT-USDT")
	if err != nil || bid.String() != "0.04451" || ask.String() != "0.04454" {
		t.Fatalf("BestBidAsk = %s, %s, %v; want 0.04451, 0.04454", bid, ask, err)
	}
	if *query != "/api/v1/market/orderbook/level1?symbol=GNOT-USDT" {
		t.Errorf("asked %s", *query)
	}
}

// KuCoin answers an unknown symbol with code 200000 and no data.
func TestBestBidAskUnknownSymbol(t *testing.T) {
	srv, _ := serve(t, "level1_unknown_symbol.json")
	_, _, err := Book{URL: srv.URL}.BestBidAsk(context.Background(), "NOPE-USDT")
	if err == nil || !strings.Contains(err.Error(), "no order book for NOPE-USDT") {
		t.Fatalf("err = %v", err)
	}
}
