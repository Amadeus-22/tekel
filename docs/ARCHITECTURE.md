# Tekel — Architecture

## Problem

Crypto exchange feeds drop messages, reconnect silently, duplicate trades and
stamp them with drifting clocks. Quants find out weeks later, when a backtest
disagrees with live trading. Market-data vendors sell "clean data" precisely
because this is hard. Tekel collects public trade streams, **validates them
while they arrive**, records every quality incident with its cause, and writes
the clean result in the file format the QuantConnect LEAN engine reads.

The key distinction it makes: a **known gap** (we disconnected, we know the window)
versus a **silent gap** (the sequence jumped while connected). The first is an
operational event; the second is a data-quality defect.

## MVP scope

- Exchanges: Binance spot (`<symbol>@trade` stream, sequential trade IDs),
  Kraken WebSocket v2 (`trade` channel) and Mercado Bitcoin WebSocket (`trade`
  subscription per market, sequential `tid`; a custom market for LEAN, see
  [ADR 0006](adr/0006-mercado-bitcoin-adapter.md)). Symbols come from config.
- Chain: KleverChain blocks from a node's `/subscribe` WebSocket (`blocks`),
  sequential nonce, a block per 4 s slot. A block stream (`kind: blocks`) runs
  every check but `price_spike` over the nonce and writes no bars; see
  [ADR 0007](adr/0007-klever-block-feed.md).
- Normalised `Trade{Exchange, Symbol, TradeID, Price, Qty, Side, ExchangeTime, ReceivedTime}`.
  Price and Qty keep the exchange's decimal string and a parsed value.
- Validators (pure functions over per-stream state):
  | Check | Rule |
  |---|---|
  | `sequence_gap` | TradeID jumped while the connection was up (silent gap) |
  | `duplicate` | TradeID already seen in the recent window |
  | `out_of_order` | ExchangeTime earlier than the previous trade by more than tolerance |
  | `delayed` | ReceivedTime − ExchangeTime above threshold (late delivery) |
  | `clock_skew` | ExchangeTime − ReceivedTime above threshold (source clock ahead) |
  | `price_spike` | price deviates from the rolling median by more than max(k × 1.4826 × MAD, min_deviation × median) |
  | `stale_stream` | no trade for longer than the per-symbol threshold |
  | `disconnect` | connection lost; records the known-gap window |
  | `price_deviation` | abs(last trade − reference) / reference ≥ threshold, against CoinMarketCap (`domain/reference`, run by `app.ReferenceCheck` on a timer, not per trade); raised once until the stream is back under half the threshold |
- Sinks: LEAN-format minute trade bars (`data/crypto/<market>/minute/<symbol>/<yyyymmdd>_trade.zip`,
  CSV: ms-since-midnight, open, high, low, close, volume). Layout verified
  against LEAN's own readme and sample data: see [ADR 0001](adr/0001-lean-output-format.md).
  Quality incidents go to SQLite (`incidents` table).
- HTTP API: `GET /v1/streams` (state per exchange/symbol: connected, last trade,
  lag, incident counts), `GET /v1/incidents?exchange=&symbol=&kind=&since=`.

- `tekel audit <path>`: offline quality audit of existing LEAN trade data
  (crypto tick…daily, equity second/minute); see [ADR 0005](adr/0005-audit-lean-data.md).

Non-goals (MVP): order books, backfilling gaps through REST, storage beyond one
machine, a UI.

Observability stays outside the binary: `deploy/docker-compose.yml` has an
`observability` profile with Prometheus (`deploy/prometheus/`) and a provisioned
Grafana dashboard (`deploy/grafana/`) built only from the metrics below.

## Diagram

```mermaid
flowchart LR
  B[Binance WS] --> CB[adapter/binance]
  K[Kraken WS] --> CK[adapter/kraken]
  MB[Mercado Bitcoin WS] --> CM[adapter/mercadobitcoin]
  KN[Klever node WS] --> CKL[adapter/klever]
  CB --> P[app.Pipeline]
  CK --> P
  CM --> P
  CKL -- blocks --> P
  P --> V[domain/quality validators]
  V --> I[(SQLite incidents)]
  P -- trades only --> A[domain/bars aggregator]
  A --> L[adapter/leanfs LEAN zip writer]
  P --> M[/metrics/]
  H[adapter/httpapi] --> I
  H --> P
```

## Package map

| Package | Responsibility |
|---|---|
| `cmd/tekel` | wiring, signal handling, maps `platform/config` onto the packages below; `sources.go` is the one table of exchanges and chains (environment variables + how to build each adapter); `alerts.go` the alert senders and the notifier wiring; `gno.go` the price report (off unless `TEKEL_GNO_REALM`); `audit` subcommand (`audit.go`) |
| `internal/domain` | `Trade`, `Block` (chain block), `StreamKind`, `Incident`, `Bar`, exact `Decimal`, sentinel errors |
| `internal/domain/quality` | validators and per-stream state (`Stream`; `NewBlockStream` runs the same rules over block nonces, without the price check), `SpikeRule`/`SpikeWindow` shared with audit; pure |
| `internal/domain/audit` | LEAN path recognition, row parsers and audit checks (`Checker`, `CheckDays`); pure |
| `internal/domain/reference` | reference price check: `SplitPair`/`AssetFor` (exchange symbol → asset and currency, stablecoins as USD), `Monitor` (deviation with hysteresis, one incident per breach); pure |
| `internal/domain/bars` | minute bar aggregation (`Aggregator`) and `Merge`; pure |
| `internal/app` | `Pipeline`: fan-in of feeds, runs validators, routes trades to sinks (blocks only to incidents), serves stream status; ports `Feed` (declares its `StreamKind`), `IncidentStore`, `BarSink`, `Metrics`. `Audit`: runs the audit over a `LeanSource`, builds `AuditReport`. `ReferenceCheck`: on a timer, reads the pipeline's streams, fetches reference quotes (port `ReferenceSource`, one call per currency) and records `price_deviation` through `Pipeline.Record`. `PriceReport`: on a timer, groups connected, fresh trade streams by reference asset, adds the middle of each configured order book (port `BookReader`, for pairs that trade rarely) and hands them to a `PricePublisher` (the Gno oracle). `runEvery` is the timer loop both share |
| `internal/adapter/binance` | combined-stream `@trade` client, message decoding |
| `internal/adapter/kraken` | WS v2 client, `trade` subscribe, decoding, rejects bad symbols as permanent errors; `Book`: REST ticker best bid and ask (`app.BookReader`) |
| `internal/adapter/kucoin` | `Book`: public REST level-1 order book, best bid and ask (`app.BookReader`); no WebSocket feed |
| `internal/adapter/httpjson` | the GET + JSON decode the REST adapters share (CMC, KuCoin, Kraken books); the status code is left to each API's own error format |
| `internal/adapter/coinbase` | Exchange feed client, `matches` + `heartbeat` subscribe, decoding (maker side → taker side), rejects unknown products as permanent errors |
| `internal/adapter/mercadobitcoin` | WS client, one `trade` subscribe per market, `{"type":"ping"}` keepalive, decoding, server errors are permanent |
| `internal/adapter/klever` | KleverChain block feed: node `/subscribe` WebSocket, `blocks` subscription, decoding, chain ID check; node errors and a wrong chain are permanent |
| `internal/adapter/wsconn` | shared reconnect loop with jittered backoff (cap 30s), ping/pong or application ping, handshake header, read deadline; `Malformed` (counts every undecodable message, logs one sample per minute); adapter setup helpers `CheckSymbols`, `Config.CapReadTimeout`, `Config.Bind` |
| `internal/adapter/wsfeed` | what every websocket exchange feed shares: connection state as app events, malformed messages counted and skipped, permanent errors stop the feed; an adapter passes only its subscribe message and a `Handle` that turns one message into events |
| `internal/adapter/wsconn/wstest` | local WebSocket test server (test helper, like `httptest`) |
| `internal/adapter/feedtest` | feed test helpers: `FastConn` (millisecond backoff), `Collect` (run a feed until it emitted n events) |
| `internal/adapter/cmc` | CoinMarketCap Pro API client (`/v2/cryptocurrency/quotes/latest`), implements `app.ReferenceSource`; keeps the best-ranked coin per symbol; key only in a header |
| `internal/adapter/notify` | alerts: decorates `IncidentStore` (save first, then queue), bounded queue drained by one goroutine, per stream and kind rate limit; senders `Webhook` (Slack, Discord, generic JSON) and `Telegram` (the kind's card with an HTML caption); `wire.go` holds the alert wording once for both |
| `internal/adapter/gno` | `app.PricePublisher` over the `gnokey` binary: one `Submit` transaction per asset, quotes encoded `source=price@unix` at 8 decimals, password on stdin, the realm's reason (`Data:` line) as the error; the only package that knows Gno; fixtures recorded from gnodev in `testdata/` |
| `internal/adapter/sqlite` | `IncidentStore` + incident query, schema, readiness ping |
| `internal/adapter/leanfs` | `BarSink` writing LEAN zips atomically (temp file + rename), continues a day after restart; `Source` (read-only `LeanSource` over a folder or one zip) |
| `internal/adapter/auditreport` | renders an `AuditReport` as a table or JSON; golden fixtures trimmed from LEAN samples in `testdata/` |
| `internal/adapter/httpapi` | `/v1/streams`, `/v1/incidents`, `/healthz`, `/readyz`, `/metrics`; the dashboard is Grafana (`deploy/grafana`) |
| `gno/p/quality` | Gno pure package: `Evaluate` (median of usable quotes, spread, confidence = coverage × agreement, OK flag with reason), `Median`, source trust (`Reference`, `Agrees`, `Judge`, `MaxDoubt`); no state, no clock |
| `gno/r/oracle` | Gno realm on gno.land: admin (`ownable`) manages reporters and rules; reporters `Submit` quotes, each judged against the others (a source in doubt is left out until it agrees again); `GetPrice`/`Check` evaluate with `quality` at block time; events on every role or rule change; `Render` is the public page. Commit of the gno toolchain in `gno/VERSION`; `make gno-test` |
| `gno/r/demo` | Gno realm that consumes the oracle like a lending or trading contract: `Use(asset)` accepts a price only when `OK` and confidence ≥ 80%, emits `PriceAccepted`/`PriceRefused`, keeps the last 20 decisions for `Render` |
| `internal/platform/config` | environment variables → validated `Config`; knows no exchange by name: `Load` takes the declared `Source`s and returns one `Feed` per source in that order; stale overrides keyed by `domain.StreamKey` |
| `internal/platform/logging` | `slog` JSON logger |
| `internal/platform/metrics` | Prometheus registry; implements `app.Metrics` |

## Failure modes

| Failure | Behaviour |
|---|---|
| WS drops | `disconnect` incident with start/end (emitted on reconnect, or at shutdown if still down); reconnect with jittered backoff (cap 30s) and resubscribe |
| WS silent but open | read deadline (Binance 60s, pings every 20s; Kraken 15s, heartbeat every 1s; Mercado Bitcoin 15s, `{"type":"ping"}` every 5s; Klever 30s, server pings every 15s) closes it → treated as a drop |
| Exchange sends malformed message | counted in `tekel_decode_errors_total`, skipped, logged at most once per minute |
| Exchange rejects a subscription (Kraken, Mercado Bitcoin, Klever node) | permanent error: the process exits non-zero with the exchange's message |
| Klever node serves another chain than the configured network | permanent error naming both chain IDs; no block is recorded |
| Slow sink | bounded channel; if full, the pipeline blocks the feed and `tekel_backpressure_seconds_total` rises (no silent drops) |
| Sink write fails | logged, counted in `tekel_sink_errors_total`; validation continues |
| Alert endpoint slow, down or full | incident already saved; notification counted as `failed` or `dropped` in `tekel_alerts_total`; the pipeline never waits |
| Trade arrives after its bar was written | kept out of bars, counted in `tekel_late_trades_total` (still validated) |
| Clean shutdown | feeds stop, buffered events drain, partial bars are written, open disconnect windows recorded |
| Crash mid-day | bar files are written atomically; on restart the day file is loaded and continued, and a bar for an already-written minute is merged. Trades of the minute in progress at the crash are lost from that bar |

## Metrics

`tekel_trades_total{exchange,symbol}` (exchange trades only),
`tekel_blocks_total{chain,network}` and `tekel_block_transactions_total{chain,network}` (chain blocks and
the sum of their `txCount`; a block is never counted as a trade), `tekel_incidents_total{exchange,symbol,kind}`,
`tekel_feed_lag_seconds{exchange,symbol}` (histogram of received − source time; chains use the chain and
network as `exchange` and `symbol`),
`tekel_connected{exchange}`, `tekel_decode_errors_total{exchange}`,
`tekel_backpressure_seconds_total{exchange}`, `tekel_late_trades_total{exchange,symbol}`,
`tekel_sink_errors_total{sink}`, `tekel_alerts_total{sender,outcome}`, `tekel_price_publish_total{asset,outcome}`
(price reports sent to the Gno oracle), plus the Go runtime and process collectors.

## ADRs

[0001 LEAN output format (with source)](adr/0001-lean-output-format.md) ·
[0002 known vs silent gaps](adr/0002-known-vs-silent-gaps.md) ·
[0003 backpressure instead of dropping](adr/0003-backpressure-instead-of-dropping.md) ·
[0004 SQLite for incidents](adr/0004-sqlite-for-incidents.md) ·
[0005 audit of existing LEAN data](adr/0005-audit-lean-data.md) ·
[0006 Mercado Bitcoin adapter](adr/0006-mercado-bitcoin-adapter.md) ·
[0007 KleverChain block feed](adr/0007-klever-block-feed.md) ·
[0008 rename to Tekel](adr/0008-rename-to-tekel.md).

## Roadmap

Phase 2: Helm chart, one Deployment per exchange.
Phase 3: REST backfill of silent gaps (Mercado Bitcoin: `GET /{symbol}/trades?since=`, 1 request/s).
Phase 4: web UI.
