<p align="center">
  <img src="docs/assets/logo.png" alt="Tekel logo" width="128">
</p>

<h1 align="center">Tekel</h1>

<p align="center">Tekel finds the trades your exchange feeds silently drop, and the block events your node subscription misses.</p>

<p align="center"><b><a href="https://tekel-io.duckdns.org">Live dashboard</a></b>: Binance, Kraken, Coinbase and KleverChain, checked against CoinMarketCap, running now.</p>

<p align="center">
  <a href="https://github.com/Amadeus-22/tekel/actions/workflows/ci.yml"><img src="https://github.com/Amadeus-22/tekel/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/Amadeus-22/tekel/releases"><img src="https://img.shields.io/github/v/release/Amadeus-22/tekel" alt="Release"></a>
  <a href="go.mod"><img src="https://img.shields.io/github/go-mod/go-version/Amadeus-22/tekel" alt="Go version"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/Amadeus-22/tekel" alt="License: MIT"></a>
  <a href="https://github.com/Amadeus-22/tekel/pkgs/container/tekel"><img src="https://img.shields.io/badge/image-ghcr.io%2Famadeus--22%2Ftekel-blue?logo=docker&logoColor=white" alt="Container image"></a>
</p>

## Why

Every trade on an exchange, and every block on a chain, carries a sequence number.
When your recorder loses some, you usually find out weeks later, when a backtest
disagrees with live trading. Tekel watches the numbers while they arrive and tells
two cases apart: a **known gap** (you were disconnected; the window is on record)
and a **silent gap** (the sequence jumped while connected: the feed itself lost data).

## Architecture

```mermaid
flowchart LR
  subgraph sources [Public feeds, no API key]
    B[Binance WS]
    K[Kraken WS]
    CB[Coinbase WS]
    MB[Mercado Bitcoin WS]
    KN[Klever node WS]
  end
  B & K & CB & MB --> P[app.Pipeline]
  KN -- blocks --> P
  P --> V[domain/quality checks]
  V --> I[(SQLite incidents)]
  V --> N[Alerts: Telegram, webhook]
  P -- trades only --> A[minute bars] --> L[LEAN zip files]
  CMC[CoinMarketCap API] --> R[app.ReferenceCheck]
  P -- last prices --> R
  R -- price_deviation --> I
  H[HTTP API + /metrics] --> I
  H --> P
  M[Prometheus] -. scrapes .-> H
  M --> G[Grafana dashboard]
```

Each feed is an adapter over one shared reconnect loop; a single consumer owns
all validation state, and a full buffer blocks feeds instead of dropping data
([ADR 0003](docs/adr/0003-backpressure-instead-of-dropping.md)). Every few minutes the
reference check compares each trade stream with CoinMarketCap
([docs/coinmarketcap.md](docs/coinmarketcap.md)). The layers are `domain` ← `app` ←
`adapter` ← `cmd`; packages, failure modes and every design decision:
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Try it in one minute

With Docker, no clone and no API key (every feed is public):

```sh
docker run --rm -p 127.0.0.1:8080:8080 \
  -e TEKEL_BINANCE_SYMBOLS=BTCUSDT,ETHUSDT \
  -e TEKEL_KRAKEN_SYMBOLS=BTC/USD \
  -v tekel-data:/var/lib/tekel \
  ghcr.io/amadeus-22/tekel:0.6.1
```

```sh
curl -s localhost:8080/v1/streams | jq      # live state of every stream
curl -s localhost:8080/v1/incidents | jq    # every incident so far, newest first
```

Before the tag, or to run from source:

```sh
docker compose -f deploy/docker-compose.yml up --build    # Docker
cp .env.example .env && make run                           # Go 1.24+
```

Release binaries for Linux and macOS (amd64, arm64) are on
[Releases](https://github.com/Amadeus-22/tekel/releases), with `checksums.txt`.

## What it checks

Every stream, live, with each hit stored as an incident in SQLite:

| Check | Raised when |
|---|---|
| `sequence_gap` | the trade ID or block nonce jumped while connected (silent gap) |
| `duplicate` | the ID was already seen recently; the event is dropped |
| `out_of_order` | exchange time went backwards beyond the tolerance |
| `delayed` | received more than the threshold after the exchange or block time (late delivery) |
| `clock_skew` | the exchange or block time is ahead of the receive time by more than the threshold |
| `price_spike` | price is far from the rolling median (k × MAD rule); trades only |
| `stale_stream` | a connected stream was silent for too long |
| `disconnect` | the connection was down; records the known-gap window |
| `price_deviation` | the last trade is too far from CoinMarketCap's price for the same asset (optional, needs an API key: see [docs/coinmarketcap.md](docs/coinmarketcap.md)) |

Trades also become one-minute bars in the exact layout QuantConnect LEAN reads
([ADR 0001](docs/adr/0001-lean-output-format.md)). Flagged trades stay in the bars;
only exact duplicates are removed. `tekel audit <path>` runs the same kind of checks
over LEAN data you already have, with an exit code for CI: see [docs/audit.md](docs/audit.md).

## Supported sources

| Source | Stream | Notes |
|---|---|---|
| Binance spot | `<symbol>@trade` | on by default (`BTCUSDT,ETHUSDT`) |
| Kraken | WebSocket v2 `trade` | on by default (`BTC/USD,ETH/USD`) |
| Coinbase | Exchange feed `matches` | on by default (`BTC-USD,ETH-USD`); Coinbase documents that matches can be dropped ([docs/coinbase.md](docs/coinbase.md)) |
| Mercado Bitcoin | WebSocket `trade` | Brazil, BRL markets; off by default; **endpoints answer 403 to automated clients since 2026-11** and LEAN needs a custom market: [docs/mercadobitcoin.md](docs/mercadobitcoin.md) |
| KleverChain | node `/subscribe` `blocks` | public mainnet or testnet node, or your own; block nonces instead of trade IDs: [docs/klever.md](docs/klever.md) |

## Dashboards (optional)

Prometheus and a provisioned Grafana dashboard run next to Tekel, never inside it:

```sh
docker compose -f deploy/docker-compose.yml --profile observability up --build
```

Grafana is at <http://localhost:3000> (anonymous read-only), Prometheus at
<http://localhost:9090>; both listen on 127.0.0.1 only. Without the profile, only
Tekel starts.

The dashboard is the public face of Tekel: uptime per feed, incidents by kind and
stream, and how far each stream is from CoinMarketCap's price, over the last 24
hours by default.

At the top is the **Trust Score**: one number from 0 to 100 per exchange over the
last 24 hours, so feeds can be ranked at a glance.

| Factor | Ratio from 0 to 1 |
|---|---|
| availability | share of time the connection was up |
| freshness | share of trades received within 2.5s of the exchange's timestamp |
| agreement | share of CoinMarketCap checks within 0.25% of the reference price (1 without an API key) |
| integrity | 0.99 for each sequence gap, duplicate or out-of-order incident |

`trust = 100 × availability × freshness × agreement × integrity`. Prometheus
computes it from Tekel's own metrics with recording rules
([deploy/prometheus/rules.yml](deploy/prometheus/rules.yml), tested in CI with
`promtool test rules`); the series is `tekel:trust_score:24h{exchange}`.

![Tekel Grafana dashboard: uptime per feed, incidents by kind, deviation from CoinMarketCap by stream, connection state, trades and blocks per second, receive lag](docs/assets/grafana.png)

## Configuration

Environment variables, read once at startup; every problem is reported at once.
Durations use Go syntax (`500ms`, `30s`, `5m`).

| Variable | Default | Meaning |
|---|---|---|
| `TEKEL_BINANCE_SYMBOLS` | `BTCUSDT,ETHUSDT` | Binance symbols; empty disables Binance |
| `TEKEL_KRAKEN_SYMBOLS` | `BTC/USD,ETH/USD` | Kraken symbols; empty disables Kraken |
| `TEKEL_COINBASE_SYMBOLS` | `BTC-USD,ETH-USD` | Coinbase product IDs; empty disables Coinbase |
| `TEKEL_MERCADOBITCOIN_SYMBOLS` | off | e.g. `BTC-BRL,USDT-BRL` |
| `TEKEL_KLEVER_NETWORK` | off | `mainnet` or `testnet`; `TEKEL_KLEVER_URL` overrides the public node |
| `TEKEL_STALE_AFTER` | `60s` | `stale_stream` threshold |
| `TEKEL_STALE_AFTER_OVERRIDES` | none | per stream, e.g. `kraken:ETH/USD=3m,klever:testnet=20s`; an override that matches no enabled stream stops startup |
| `TEKEL_CLOCK_SKEW` | `2s` | threshold for `delayed` and `clock_skew` |
| `TEKEL_CLOCK_SKEW_OVERRIDES` | none | per stream, e.g. `klever:mainnet=4s` ([why](docs/klever.md#clock-skew)); same rules as the stale overrides |
| `TEKEL_HTTP_ADDR` | `127.0.0.1:8080` | API and metrics address (the image sets `:8080`) |
| `TEKEL_DATA_DIR` | `./data` | LEAN data folder |
| `TEKEL_DB_PATH` | `./tekel.db` | SQLite incident database |
| `TEKEL_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `TEKEL_TELEGRAM_BOT_TOKEN`, `TEKEL_TELEGRAM_CHAT_ID` | off | send alerts to a Telegram chat through your bot (set both) |
| `TEKEL_WEBHOOK_URL` | off | send alerts to a Slack or Discord incoming webhook, or any URL (JSON with the incident) |
| `TEKEL_ALERT_FOOTER` | off | a line that closes every alert, e.g. a link or a contact (up to 200 characters) |
| `TEKEL_CMC_API_KEY` | off | compare every trade stream with CoinMarketCap's price ([docs/coinmarketcap.md](docs/coinmarketcap.md)) |
| `TEKEL_REFERENCE_INTERVAL` | `60s` | how often reference prices are fetched (minimum 10s; one request per quote currency) |
| `TEKEL_REFERENCE_THRESHOLD` | `0.01` | relative distance that raises `price_deviation` (0.01 = 1%) |
| `TEKEL_CMC_URL` | `https://pro-api.coinmarketcap.com` | CoinMarketCap API base URL |
| `TEKEL_ALERT_KINDS` | `sequence_gap,stale_stream` | which incident kinds are sent; every kind is always saved |
| `TEKEL_GNO_REALM` | off | publish prices to this Gno oracle realm (`gno.land/r/…/oracle`, code in [gno/](gno/)); needs the `gnokey` binary |
| `TEKEL_GNO_PASSWORD_FILE` | — | file with the reporter key's password (required with `TEKEL_GNO_REALM`; sent to gnokey on stdin) |
| `TEKEL_GNO_KEY`, `TEKEL_GNO_HOME` | `tekel-reporter`, gnokey's default | reporter key name and the gnokey home that holds it |
| `TEKEL_GNO_REMOTE`, `TEKEL_GNO_CHAIN_ID` | onyx-1 testnet | node RPC and chain ID |
| `TEKEL_GNO_ASSETS` | `BTC/USD,ETH/USD` | assets to publish; each costs one transaction per interval |
| `TEKEL_GNO_INTERVAL`, `TEKEL_GNO_MAX_AGE` | `60s`, `30s` | publish interval (minimum 10s); streams whose last trade is older are left out |
| `TEKEL_GNO_BOOKS` | off | order books read on each publish, as `exchange:SYMBOL` (KuCoin and Kraken public APIs, no key), e.g. `kucoin:GNOT-USDT,kraken:GNOTUSD`; the quote is the middle of the best bid and ask, for pairs that trade too rarely for a fresh last trade. Add the asset to `TEKEL_GNO_ASSETS` |
| `TEKEL_GNO_GAS_FEE`, `TEKEL_GNO_GAS_WANTED` | `15000ugnot`, `15000000` | flat fee per transaction and its gas limit; on onyx-1 (1 ugnot per 1000 gas) a 3-source `Submit` uses 8–10M gas with two reporters (per-source trust) |

Endpoint URLs, spike, duplicate-window, buffer and shutdown settings are in
[.env.example](.env.example).

## Alerts

Set a Telegram bot or a webhook and Tekel tells you the moment data goes
missing, instead of you finding out from a broken backtest. Each alert reads
like a short news item, the Tekel Wire: a headline, the numbers, the facts and
why it matters. Telegram gets it under a card for the incident kind
([cards](internal/adapter/notify/cards), drawn by `scripts/alert-cards.sh`):

<img src="internal/adapter/notify/cards/stale_stream.png" alt="Tekel Wire card: stream went quiet" width="480">

Webhooks get the same story as plain text:

```
Tekel Wire · Kraken ETH/USD went quiet for 61 seconds
No trade for 1m0.913s (threshold 1m0s).
Window 08:16:02 → 08:17:03 UTC · detected Thu 10 Dec 2026 08:17:03 UTC · check stale_stream
Why it matters: No trade arrived for longer than the limit. Quiet hours do this; repeats on one stream point to a stuck feed.
```

Alerts never slow the feeds down: the incident is saved first, notifications go
through a bounded queue, a full queue drops the notification (not the incident),
and each stream gets at most one message per kind per minute. Outcomes are counted
in `tekel_alerts_total{sender,outcome}`. With no sender configured, nothing leaves
the process.

## Gno price oracle

Tekel can also publish the prices it validates to an oracle on the gno.land
testnet (onyx-1). A Gno contract then gets a price that was checked twice:
off-chain by Tekel, and again on-chain by the oracle, which never hands out a
bare number. Code in [gno/](gno/).

- Live oracle: [r/g15ldec…/oracle/v2](https://onyx.testnets.gno.land/r/g15ldecwnsnkxr4c7y9zzmetnrqt008ckj8myphj/oracle/v2)
- A contract that uses it: [r/g15ldec…/demo/v3](https://onyx.testnets.gno.land/r/g15ldecwnsnkxr4c7y9zzmetnrqt008ckj8myphj/demo/v3)

BTC/USD and ETH/USD come from the live trade streams. GNOT/USD, gno.land's own
token, trades only a few times an hour, so a last trade is rarely fresh: Tekel
quotes it from the KuCoin and Kraken order books instead (`TEKEL_GNO_BOOKS`).

How the oracle judges a price ([gno/p/quality](gno/p/quality)):

- **Median** of the fresh quotes; a quote counts for 180 s.
- **OK** only with at least 2 fresh sources within 1% of each other.
  Otherwise the answer says why: `no fresh quotes`, `too few fresh sources`
  or `sources disagree`.
- **Confidence** (0–100): how many sources are fresh, times how closely they agree.
- **Trust per source.** Each new quote is compared with the median of the
  others. A source that misses three times in a row is left out until it
  agrees again, so one off-market feed cannot block the price and recovery
  needs no admin.
- **Roles.** The admin manages reporters and rules, and every change is an
  event. Reporters can only `Submit`. The page shows each reporter's last
  submit.

Use it from a realm:

```go
import "gno.land/r/g15ldecwnsnkxr4c7y9zzmetnrqt008ckj8myphj/oracle/v2"

price, at, confidence, ok := oracle.GetPrice("BTC/USD") // 8 decimals
if !ok || confidence < 80 {
	panic("no safe price") // oracle.Check("BTC/USD").Reason says why
}
```

[gno/r/demo](gno/r/demo) does exactly this and lists its accepted and refused
decisions on its page.

To run a reporter:

1. Set `TEKEL_GNO_REALM` and the key settings (see [Configuration](#configuration)).
2. The admin adds your address with `AddReporter`.

The public instance runs two reporters, each with its own key and exchange
connections. On the testnet a `Submit` costs about 0.015 GNOT;
[scripts/gno-balance.sh](scripts/gno-balance.sh) runs every 6 hours in CI and
fails before a reporter runs dry. `make gno-test` runs the Gno tests.

## HTTP API and metrics

| Endpoint | Returns |
|---|---|
| `GET /v1/streams` | per stream: `kind` (`trades`/`blocks`), `connected`, `trades`, `last_trade_id`, `last_price`, times, `lag_seconds`, incident counts |
| `GET /v1/incidents` | incidents, newest first; filters `exchange`, `symbol`, `kind`, `since` (RFC 3339), `limit` (1–1000) |
| `GET /healthz`, `GET /readyz` | process alive; incident database reachable |
| `GET /metrics` | Prometheus |

Errors are `{"error":{"code":"snake_case","message":"..."}}`. Metrics:
`tekel_trades_total` (exchange trades), `tekel_blocks_total` and `tekel_block_transactions_total`
(chain blocks and their transactions), `tekel_incidents_total{kind}`, `tekel_feed_lag_seconds`,
`tekel_connected`, `tekel_decode_errors_total`, `tekel_backpressure_seconds_total`,
`tekel_late_trades_total`, `tekel_sink_errors_total`, `tekel_alerts_total`, `tekel_price_publish_total{asset,outcome}` (Gno oracle), labelled by `exchange` and
`symbol` where they apply (full list in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#metrics)).

## KleverChain node dashboard

Running a klever-go validator or observer? [`deploy/klever-node`](deploy/klever-node) has a
Grafana dashboard and Prometheus alert rules built on the node's own `/node/metrics`, usable
without Tekel.

## Footprint and privacy

- Writes only `TEKEL_DATA_DIR` (`./data`) and `TEKEL_DB_PATH` (`./tekel.db`, plus
  SQLite's `-wal`/`-shm` files next to it).
- Connects only to the exchange and node endpoints you enable, and to the alert
  webhook or Telegram if you configure one. No telemetry, no update checks, no API
  keys. The Telegram token never appears in logs or errors.
- Listens on 127.0.0.1 by default.
- One static Go binary; the image is distroless (no shell) and runs as `nonroot`,
  about 25 MB.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Issues labelled
[good first issue](https://github.com/Amadeus-22/tekel/issues?q=is%3Aopen+label%3A%22good+first+issue%22)
are scoped to be finished without knowing the whole codebase. `make check` must pass;
tests never connect to a real exchange.

## Upgrading from tickguard

Tekel was called tickguard up to v0.1.0 ([ADR 0008](docs/adr/0008-rename-to-tekel.md)).

| Was | Is now |
|---|---|
| `TICKGUARD_*` env vars, `tickguard_*` metrics, `./tickguard.db`, `ghcr.io/amadeus-22/tickguard` | `TEKEL_*`, `tekel_*`, `./tekel.db`, `ghcr.io/amadeus-22/tekel` |

## License

[MIT](LICENSE) © 2026 Pedro Barbosa
