// Package gno publishes Tekel's prices to the oracle realm on gno.land
// (gno/r/oracle in this repository). It is the only package that knows Gno.
//
// It runs the gnokey binary instead of importing Gno's Go client: that
// client needs a newer Go than this module pins (ENGINEERING.md), and
// gnokey already signs, simulates and broadcasts. The key password goes in
// on stdin, never on the command line or in a log.
package gno

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/Amadeus-22/tekel/internal/app"
)

// Decimals of the prices the realm stores (oracle.Decimals).
const Decimals = 8

// Config says which realm to call, on which network, with which key.
type Config struct {
	Gnokey       string // gnokey binary; "" means "gnokey" on PATH
	Home         string // gnokey home holding the key; "" means gnokey's default
	Key          string // key name in that home
	PasswordFile string // file whose first line is the key password
	Remote       string // node RPC, e.g. https://rpc.onyx.testnets.gno.land:443
	ChainID      string // e.g. onyx-1
	Realm        string // e.g. gno.land/r/g1…/oracle
	GasFee       string // flat fee, e.g. 1000000ugnot
	GasWanted    int64
	Timeout      time.Duration // per transaction
}

// runFunc runs a command with stdin and returns stdout, stderr and the error.
// Tests replace it; production runs the real gnokey.
type runFunc func(ctx context.Context, name string, args []string, stdin string) (stdout, stderr []byte, err error)

// Publisher implements app.PricePublisher with gnokey.
type Publisher struct {
	cfg      Config
	password string
	run      runFunc
}

// New reads the password file and checks cfg. It does not contact the node.
func New(cfg Config) (*Publisher, error) {
	if cfg.Gnokey == "" {
		cfg.Gnokey = "gnokey"
	}
	if cfg.Key == "" || cfg.Remote == "" || cfg.ChainID == "" || cfg.Realm == "" || cfg.GasFee == "" ||
		cfg.GasWanted <= 0 || cfg.Timeout <= 0 {
		return nil, errors.New("gno: key, remote, chain ID, realm, gas fee, gas wanted and timeout are required")
	}
	raw, err := os.ReadFile(cfg.PasswordFile)
	if err != nil {
		return nil, fmt.Errorf("gno: read password file: %w", err)
	}
	password, _, _ := strings.Cut(string(raw), "\n")
	return &Publisher{cfg: cfg, password: strings.TrimSpace(password), run: execRun}, nil
}

// Publish calls Submit(asset, quotes) on the realm in one transaction.
func (p *Publisher) Publish(ctx context.Context, asset string, quotes []app.PriceQuote) error {
	encoded, err := EncodeQuotes(quotes)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, p.cfg.Timeout)
	defer cancel()
	stdout, stderr, err := p.run(ctx, p.cfg.Gnokey, p.args(asset, encoded), p.password+"\n")
	if err != nil || !bytes.Contains(stdout, []byte("\nOK!")) {
		return fmt.Errorf("gno: submit %s: %s", asset, reason(stderr, err))
	}
	return nil
}

func (p *Publisher) args(asset, quotes string) []string {
	args := []string{"maketx", "call",
		"-pkgpath", p.cfg.Realm, "-func", "Submit", "-args", asset, "-args", quotes,
		"-gas-fee", p.cfg.GasFee, "-gas-wanted", strconv.FormatInt(p.cfg.GasWanted, 10),
		"-broadcast", "-chainid", p.cfg.ChainID, "-remote", p.cfg.Remote,
		"-insecure-password-stdin"}
	if p.cfg.Home != "" {
		args = append(args, "-home", p.cfg.Home)
	}
	return append(args, p.cfg.Key)
}

// EncodeQuotes writes quotes the way the realm's Submit reads them:
// source=price@unixSeconds, price scaled by Decimals and truncated.
func EncodeQuotes(quotes []app.PriceQuote) (string, error) {
	scale := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(Decimals), nil))
	parts := make([]string, 0, len(quotes))
	for _, q := range quotes {
		scaled := new(big.Rat).Mul(q.Price.Rat(), scale)
		n := new(big.Int).Quo(scaled.Num(), scaled.Denom())
		if n.Sign() <= 0 || !n.IsInt64() {
			return "", fmt.Errorf("gno: price %s of %s does not fit %d decimals in int64", q.Price, q.Source, Decimals)
		}
		parts = append(parts, q.Source+"="+n.String()+"@"+strconv.FormatInt(q.Time.Unix(), 10))
	}
	return strings.Join(parts, ","), nil
}

// reason is the one line that explains a failed call: gnokey prints it as
// "Data: …" right after "--= Error =--".
func reason(stderr []byte, err error) string {
	for _, line := range strings.Split(string(stderr), "\n") {
		if msg, ok := strings.CutPrefix(line, "Data: "); ok {
			return msg
		}
	}
	if err != nil {
		return err.Error()
	}
	return "gnokey did not print OK"
}

func execRun(ctx context.Context, name string, args []string, stdin string) ([]byte, []byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdin = strings.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	return stdout.Bytes(), stderr.Bytes(), err
}
