package gno

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Amadeus-22/tekel/internal/app"
	"github.com/Amadeus-22/tekel/internal/domain"
)

// The fixtures are gnokey's real output against gnodev running gno/r/oracle:
// a Submit by a reporter, a Submit by a non-reporter and a node that is down.

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type call struct {
	name  string
	args  []string
	stdin string
}

func newTestPublisher(t *testing.T, stdout, stderr []byte, runErr error) (*Publisher, *call) {
	t.Helper()
	pw := filepath.Join(t.TempDir(), "pass")
	if err := os.WriteFile(pw, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p, err := New(Config{Home: "/keys", Key: "tekel-reporter", PasswordFile: pw, Remote: "http://node:26657",
		ChainID: "onyx-1", Realm: "gno.land/r/g1x/oracle", GasFee: "1000000ugnot", GasWanted: 20000000, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	got := &call{}
	p.run = func(_ context.Context, name string, args []string, stdin string) ([]byte, []byte, error) {
		*got = call{name, args, stdin}
		return stdout, stderr, runErr
	}
	return p, got
}

var at = time.Unix(1733500000, 0)

var quotes = []app.PriceQuote{
	{Source: "binance", Price: domain.MustDecimal("91050.12"), Time: at},
	{Source: "kraken", Price: domain.MustDecimal("91048"), Time: at.Add(-2 * time.Second)},
}

func TestPublishSubmitsOneTransaction(t *testing.T) {
	p, got := newTestPublisher(t, fixture(t, "submit_ok.stdout"), []byte("Enter password.\n"), nil)
	if err := p.Publish(context.Background(), "BTC/USD", quotes); err != nil {
		t.Fatal(err)
	}
	want := []string{"maketx", "call", "-pkgpath", "gno.land/r/g1x/oracle", "-func", "Submit",
		"-args", "BTC/USD", "-args", "binance=9105012000000@1733500000,kraken=9104800000000@1733499998",
		"-gas-fee", "1000000ugnot", "-gas-wanted", "20000000", "-broadcast", "-chainid", "onyx-1",
		"-remote", "http://node:26657", "-insecure-password-stdin", "-home", "/keys", "tekel-reporter"}
	if got.name != "gnokey" || !slices.Equal(got.args, want) {
		t.Fatalf("ran %s %q\nwant gnokey %q", got.name, got.args, want)
	}
	if got.stdin != "s3cret\n" || slices.Contains(got.args, "s3cret") {
		t.Errorf("password must go on stdin only: stdin %q, args %q", got.stdin, got.args)
	}
}

func TestPublishReportsTheRealmsReason(t *testing.T) {
	p, _ := newTestPublisher(t, nil, fixture(t, "submit_denied.stderr"), errors.New("exit status 1"))
	err := p.Publish(context.Background(), "BTC/USD", quotes)
	if err == nil || err.Error() != "gno: submit BTC/USD: oracle: caller is not a reporter" {
		t.Fatalf("err = %v", err)
	}
}

func TestPublishReportsANodeThatIsDown(t *testing.T) {
	p, _ := newTestPublisher(t, nil, fixture(t, "node_down.stderr"), errors.New("exit status 1"))
	err := p.Publish(context.Background(), "BTC/USD", quotes)
	if err == nil || !strings.Contains(err.Error(), "connection refused") || strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("err = %v", err)
	}
}

func TestPublishNeedsOK(t *testing.T) {
	p, _ := newTestPublisher(t, []byte("GAS USED: 1\n"), nil, nil)
	if err := p.Publish(context.Background(), "BTC/USD", quotes); err == nil {
		t.Fatal("no OK! from gnokey must be an error")
	}
}

func TestEncodeQuotes(t *testing.T) {
	got, err := EncodeQuotes([]app.PriceQuote{
		{Source: "a", Price: domain.MustDecimal("0.000000019"), Time: at}, // truncated to 1
		{Source: "b", Price: domain.MustDecimal("3100.1"), Time: at},
	})
	if err != nil || got != "a=1@1733500000,b=310010000000@1733500000" {
		t.Fatalf("EncodeQuotes = %q, %v", got, err)
	}
	for _, price := range []string{"0.000000001", "100000000000"} { // rounds to 0; overflows int64
		if _, err := EncodeQuotes([]app.PriceQuote{{Source: "a", Price: domain.MustDecimal(price), Time: at}}); err == nil {
			t.Errorf("price %s: no error", price)
		}
	}
}

func TestNewChecksConfig(t *testing.T) {
	if _, err := New(Config{Key: "k", Remote: "r", ChainID: "c", Realm: "x", GasFee: "1ugnot", GasWanted: 1,
		Timeout: time.Second, PasswordFile: filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Error("missing password file: no error")
	}
	if _, err := New(Config{}); err == nil {
		t.Error("empty config: no error")
	}
}
