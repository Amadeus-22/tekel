package kraken

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// serveREST answers with a file recorded from the Kraken public REST API.
func serveREST(t *testing.T, file string) (*httptest.Server, *string) {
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

func TestBookBestBidAsk(t *testing.T) {
	srv, query := serveREST(t, "ticker_gnotusd.json")
	bid, ask, err := Book{URL: srv.URL}.BestBidAsk(context.Background(), "GNOTUSD")
	if err != nil || bid.String() != "0.044560000" || ask.String() != "0.044570000" {
		t.Fatalf("BestBidAsk = %s, %s, %v; want 0.044560000, 0.044570000", bid, ask, err)
	}
	if *query != "/0/public/Ticker?pair=GNOTUSD" {
		t.Errorf("asked %s", *query)
	}
}

func TestBookUnknownPair(t *testing.T) {
	srv, _ := serveREST(t, "ticker_unknown_pair.json")
	_, _, err := Book{URL: srv.URL}.BestBidAsk(context.Background(), "NOPEUSD")
	if err == nil || !strings.Contains(err.Error(), "EQuery:Unknown asset pair") {
		t.Fatalf("err = %v", err)
	}
}
