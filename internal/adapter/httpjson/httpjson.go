// Package httpjson sends the GET requests the REST adapters share (the
// CoinMarketCap client, the KuCoin and Kraken order books): JSON in, a size
// cap on the body, and the status code left to the caller, since each API
// reports its own errors inside the body.
package httpjson

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// MaxBody caps how much of a response is read.
const MaxBody = 4 << 20

// Get requests url with headers and decodes the JSON body into out, whatever
// the status code, which it returns. A body that is not JSON is an error
// naming the status. A nil client means http.DefaultClient.
func Get(ctx context.Context, c *http.Client, url string, headers map[string]string, out any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if c == nil {
		c = http.DefaultClient
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(io.LimitReader(resp.Body, MaxBody)).Decode(out); err != nil {
		return resp.StatusCode, fmt.Errorf("HTTP %d: decode: %w", resp.StatusCode, err)
	}
	return resp.StatusCode, nil
}
