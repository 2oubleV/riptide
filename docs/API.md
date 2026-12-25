# Riptide gateway API

The contract the dashboard is built against. Implemented in `pipeline/gateway/`, response
models in `pipeline/gateway/models.py`. The examples below are real answers from the local
stack after `make demo` (replayed capture), shortened where marked `...`.

Base URL: `http://127.0.0.1:9280` locally, `https://<API_DOMAIN>` behind Caddy.

## Conventions

- Read only: every route is `GET`. Anything else answers 405.
- JSON, UTF-8. `GET /stream` is `text/event-stream`.
- Every time is an integer: milliseconds since the Unix epoch, UTC. A candle `time` is the
  start of its window, aligned to the interval.
- `exchange` is `binance` or `coinbase`. `symbol` is canonical `BASE-QUOTE` in upper case
  (`BTC-USDT`, `BTC-USD`). `base` is the asset alone (`BTC`).
- Prices and quantities are JSON numbers (IEEE 754 doubles, see "Floats" in
  `docs/DECISIONS.md`). Do not compare them for equality on the client.
- Time ranges are half open: `from` is included, `to` is excluded. When a range holds more
  rows than `limit`, the newest `limit` rows are returned. Lists that plot as a time series
  (candles, spread) are oldest first; feeds (trades, anomalies) are newest first.
- CORS: only the configured origin (`CORS_ORIGIN`, default `http://localhost:3102`, the port
  of the local dashboard) may call the API from a browser. Several origins can be given,
  separated by commas. Allowed request headers: `Accept`, `Cache-Control`, `Last-Event-ID`.

## Errors

| Status | When | Body |
|---|---|---|
| 422 | a parameter is missing, not whitelisted, malformed or out of range | FastAPI validation body, see below |
| 429 | more than 240 requests per minute from one address | `{"detail": "rate limit exceeded"}` with a `Retry-After` header in seconds |
| 429 | `GET /stream` while this address already holds 4 open streams | `{"detail": "too many streams for this client"}`, no `Retry-After` header: a slot frees when one of the client's streams closes, the gateway cannot say when |
| 503 | ClickHouse cannot be reached or refused the query | `{"detail": "storage unavailable"}` |
| 503 | `GET /stream` while 100 streams are open in total | `{"detail": "too many streams"}` |
| 405 | any method other than GET | `{"detail": "Method Not Allowed"}` |

```json
{"detail":[{"type":"literal_error","loc":["query","exchange"],"msg":"Input should be 'binance' or 'coinbase'","input":"kraken","ctx":{"expected":"'binance' or 'coinbase'"}}]}
```

`GET /health` is not rate limited. Every other route is, `GET /stream` included: opening a
stream counts as one request against the 240 per minute (the events it then carries do not),
so a client that reconnects in a loop is refused like any other. The limit is per client
address as the gateway sees it: behind local Docker every browser and script on the host
shares one address, and therefore one budget and one set of 4 streams.

## GET /health

```json
{"status": "ok", "clickhouse": true}
```

200 when ClickHouse answers, 503 with `{"status": "degraded", "clickhouse": false}` otherwise.

## GET /symbols

The markets that have at least one closed 1 min candle. No parameter. The list is therefore
empty (`[]`, status 200) after a start until Flink closes the first 1 min window: the rest of
the minute in progress, plus the watermark delay. 1 s candles and trades are served before
that, so a client that wants to show something at once asks for a market it already knows.

```json
[
  {"exchange": "binance", "symbol": "BNB-USDT", "base": "BNB", "quote": "USDT",
   "last_price": 469.1, "last_candle_time": 1798129860000, "trades": 1330},
  {"exchange": "coinbase", "symbol": "BTC-USD", "base": "BTC", "quote": "USD",
   "last_price": 49738.47, "last_candle_time": 1798129860000, "trades": 10692}
]
```

`last_price` is the close of the newest closed 1 min candle, `trades` the number of trades in
the stored 1 min candles. Sorted by exchange, then symbol. The collector follows 11 markets:
`BTC`, `ETH`, `SOL`, `XRP`, `BNB`, `DOGE` against `USDT` on Binance; `BTC`, `ETH`, `SOL`,
`XRP`, `USDT` against `USD` on Coinbase.

## GET /candles

| Parameter | Required | Values | Default |
|---|---|---|---|
| `exchange` | yes | `binance`, `coinbase` | |
| `symbol` | yes | `^[A-Z0-9]{2,10}-[A-Z0-9]{2,10}$` | |
| `interval` | no | `1s`, `1m` | `1m` |
| `from` | no | epoch ms, 0 to 4102444800000 | start of data |
| `to` | no | epoch ms, must be after `from` | now |
| `limit` | no | 1 to 1000 | 300 |

```
GET /candles?exchange=coinbase&symbol=BTC-USD&interval=1m&limit=2
```

```json
{
  "exchange": "coinbase",
  "symbol": "BTC-USD",
  "interval": "1m",
  "candles": [
    {"time": 1798129800000, "open": 49618.57, "high": 49778.0, "low": 49618.57,
     "close": 49743.23, "volume": 46.13526319000055, "quote_volume": 2292830.7899716077,
     "trade_count": 2523, "vwap": 49698.01040321279, "buy_volume": 36.47788645000028,
     "sell_volume": 9.657376739999972, "closed": true},
    {"time": 1798129860000, "open": 49745.31, "high": 49745.31, "low": 49733.28,
     "close": 49738.47, "volume": 0.3535471500000001, "quote_volume": 17584.900652596705,
     "trade_count": 66, "vwap": 49738.48792896987, "buy_volume": 0.09219819,
     "sell_volume": 0.26134896, "closed": true}
  ]
}
```

- `volume`, `buy_volume`, `sell_volume` are in base units; `quote_volume` is the sum of
  `price * qty`; `vwap = quote_volume / volume`. `buy_volume` is the volume whose taker bought.
- A window without any trade has no candle: there are gaps in quiet markets. The chart
  should not interpolate them.
- `closed: true` means Flink has emitted the window: it is final and will not change.
- With `interval=1m` and no `to`, the list ends with the minutes Flink has not closed yet
  (`closed: false`), assembled by the gateway from the 1 s candles already emitted. Such a
  candle changes on every call until it closes, then appears with `closed: true`. `limit`
  counts closed and open candles together.
- 1 s candles are kept 2 days, 1 min candles 1 year.

## GET /trades/recent

| Parameter | Required | Values | Default |
|---|---|---|---|
| `exchange` | yes | `binance`, `coinbase` | |
| `symbol` | yes | as above | |
| `limit` | no | 1 to 500 | 50 |

```json
{
  "exchange": "binance",
  "symbol": "ETH-USDT",
  "trades": [
    {"trade_id": "4616145162", "price": 1582.82, "qty": 0.3934, "side": "buy",
     "event_time": 1798129861307, "ingest_time": 1798129861601, "inserted_at": 1798131678433}
  ]
}
```

Newest first. `side` is the taker side. `event_time` is the exchange timestamp, `ingest_time`
the moment the collector received the frame, `inserted_at` the moment the row became
queryable in ClickHouse (in this example the capture was replayed half an hour after it was
recorded, hence the distance). `trade_id` is a string: it is the exchange's own id.

## GET /spread

| Parameter | Required | Values | Default |
|---|---|---|---|
| `base` | yes | `^[A-Z0-9]{2,10}$` | |
| `from`, `to` | no | as for candles | |
| `limit` | no | 1 to 3600 | 600 |

```json
{
  "base": "ETH",
  "includes_stablecoin_basis": true,
  "points": [
    {"time": 1798129861000, "exchange_a": "binance", "symbol_a": "ETH-USDT",
     "price_a": 1582.8199999999997, "exchange_b": "coinbase", "symbol_b": "ETH-USD",
     "price_b": 1581.2615719366229, "gap": -1.558428063376823, "gap_bps": -9.845895701197094}
  ]
}
```

- One point per second in which the asset traded on both exchanges. `price_a` and `price_b`
  are the 1 s VWAPs. `gap = price_b - price_a`, `gap_bps = (price_b / price_a - 1) * 10000`.
- `exchange_a` is always the alphabetically first exchange (`binance`), so the sign is stable.
- **This is not an arbitrage signal.** The two quotes differ (USDT against USD), so the gap
  contains the price of USDT in USD; `includes_stablecoin_basis` says so. `GET /candles` for
  `coinbase` / `USDT-USD` gives that basis, which the dashboard can show next to the gap.
- Bases available on both exchanges: `BTC`, `ETH`, `SOL`, `XRP`. Any other base returns an
  empty `points` list.

## GET /anomalies

| Parameter | Required | Values | Default |
|---|---|---|---|
| `limit` | no | 1 to 500 | 50 |

```json
{
  "formula": "r = ln(close / previous close) between consecutive non empty 1 s candles of a market; z = (r - mean) / stddev over the returns of the previous 5 min, r excluded, sample stddev; flagged when samples >= 30, |z| >= 4 and |r| >= 0.0002",
  "anomalies": [
    {"exchange": "binance", "symbol": "BNB-USDT", "time": 1798129550000, "close": 468.2,
     "return": -0.001493971038730193, "z_score": -8.042119079189959,
     "mean": 1.1851852256401948e-05, "stddev": 0.00018724205351337186, "samples": 54,
     "detected_at": 1798131690923}
  ]
}
```

Newest first, all markets together. `time` is the start of the flagged 1 s candle, `return`
its log return against the previous non empty candle of the same market, `mean`, `stddev` and
`samples` the statistics it was compared with. The formula string is generated from the same
constants as the Flink job. A flag means "unusual against the last five minutes of this
market", nothing more.

## GET /pipeline/metrics

No parameter. Computed at most once every 2 seconds and shared between callers. A real answer,
taken 2 min 30 s into a live run (which is why the 5 minute figures cover fewer trades than
5 minutes of market):

```json
{
  "generated_at": 1798132883092,
  "window_seconds": 300,
  "throughput": {"events_per_second": 140.15, "events_per_second_5m": 59.71, "trades_5m": 17912},
  "latency_ms": {
    "definition": "per trade, over the trades inserted during the window. end_to_end = inserted_at - event_time (exchange timestamp to queryable row in ClickHouse). It is the sum of exchange_to_collector = ingest_time - event_time (network, exchange side batching, and any offset between the exchange clock and this host) and collector_to_clickhouse = inserted_at - ingest_time (Redpanda, then the ClickHouse Kafka consumer flush).",
    "samples": 17912,
    "end_to_end": {"p50": 756.0, "p99": 7787.0},
    "exchange_to_collector": {"p50": 319.0, "p99": 7457.0},
    "collector_to_clickhouse": {"p50": 310.0, "p99": 1015.0}
  },
  "by_exchange": [
    {"exchange": "binance", "events_per_second": 117.92, "trades_5m": 14177, "end_to_end": {"p50": 824.0, "p99": 7801.0}, "exchange_to_collector": {"p50": 435.0, "p99": 7471.0}, "collector_to_clickhouse": {"p50": 309.0, "p99": 1016.0}, "last_event_time": 1798132881943},
    {"exchange": "coinbase", "events_per_second": 22.23, "trades_5m": 3735, "end_to_end": {"p50": 404.0, "p99": 1213.0}, "exchange_to_collector": {"p50": 70.0, "p99": 339.0}, "collector_to_clickhouse": {"p50": 329.0, "p99": 1000.0}, "last_event_time": 1798132882811}
  ],
  "consumer_lag": {"flink_pending_records": 0, "flink_committed_lag": 49, "clickhouse_lag": 0},
  "flink": {"job_state": "RUNNING", "job_id": "cc81c7bd8383166ceaea90f450bfecce", "uptime_ms": 148274, "watermark": 1798132879943, "watermark_delay_ms": 3525, "partition_watermarks": {"1": 1798132880811, "0": 1798132879943}, "source_pending_records": 0, "checkpoints_completed": 15, "checkpoints_failed": 0, "last_checkpoint_duration_ms": 19, "last_checkpoint_size_bytes": 208788},
  "collector": [
    {"exchange": "binance", "reported_at": 1798132878479, "connected": true, "frames_total": 14057, "trades_total": 14057, "reconnects_total": 0, "gaps_total": 0, "missed_trades_total": 0, "duplicates_total": 0, "parse_errors_total": 0, "produce_errors_total": 0},
    {"exchange": "coinbase", "reported_at": 1798132878479, "connected": true, "frames_total": 4391, "trades_total": 3711, "reconnects_total": 0, "gaps_total": 0, "missed_trades_total": 0, "duplicates_total": 0, "parse_errors_total": 0, "produce_errors_total": 0}
  ],
  "late_trades_5m": 0,
  "freshness_ms": 179
}
```

- `window_seconds` is always 300: every figure covers the trades inserted during the last
  5 minutes, except `throughput.events_per_second`, which covers the last 60 seconds.
- `latency_ms`: exact quantiles, not estimates. Read `definition`: the pipeline is only
  responsible for `collector_to_clickhouse`; `exchange_to_collector` is the network and the
  exchange. With no trade in the window the quantiles are `null` and `samples` is 0.
- `consumer_lag.flink_pending_records` is what Flink's Kafka source reports as not read yet.
  `flink_committed_lag` is the log end minus the offsets Flink committed, and Flink commits
  only at checkpoints (every 10 s): it is an upper bound, normally a few hundred records.
  `clickhouse_lag` is the same computation for the ClickHouse consumer of raw trades.
- The Flink figures are at most about 1.5 s old: Flink refreshes its metric store on demand,
  so the gateway asks twice (see "Gateway" in `docs/DECISIONS.md`).
- `flink.watermark_delay_ms` is the wall clock minus the event time watermark. Its floor is
  the 2 s out of orderness bound. `partition_watermarks` gives the watermark of each
  partition of `trades.raw.v1` (0: Binance, 1: Coinbase): the job watermark is the lowest of
  them, so a lagging exchange is visible here. In the answer above each one is exactly 2 s
  behind its exchange's `last_event_time`.
- `collector`: counters since the collector started, one entry per exchange; `reconnects_total`
  is the number of reconnections, `missed_trades_total` the trades skipped according to the
  exchange's sequential ids.
- Any field under `flink` and `consumer_lag` may be `null`: Flink or the broker is down, or
  Flink has not reported the metric yet (the first call after an idle period only wakes its
  metric fetcher up). `collector` is an empty list when the collector has not reported in
  the last 24 hours. The dashboard must render these cases instead of failing.
- `freshness_ms`: wall clock minus the newest insertion, `null` when the window is empty.

## GET /stream

Server sent events. One connection replaces polling for the live page.

| Parameter | Required | Values |
|---|---|---|
| `exchange` | no | `binance`, `coinbase` |
| `symbol` | no | as above |

Without a filter the stream carries every market. Events:

```
retry: 3000

event: hello
data: {"exchange":"binance","symbol":"BTC-USDT","poll_seconds":1.0}

event: trade
data: {"exchange":"binance","symbol":"BTC-USDT","trade_id":"7074607082","price":49840.02,"qty":0.00011,"side":"buy","event_time":1798131271512,"inserted_at":1798131272456}

event: candle
data: {"interval":"1s","closed":true,"exchange":"binance","symbol":"BTC-USDT","time":1798131263000,"open":49817.16,"high":49817.16,"low":49817.16,"close":49817.16,"volume":0.014440000000000003,"quote_volume":719.3597904000001,"trade_count":9,"vwap":49817.159999999996,"buy_volume":0.014440000000000003,"sell_volume":0.0}
```

- `hello`: once, echoes the filter.
- `candle`: every 1 s and 1 min candle Flink closes, `interval` says which. Always
  `closed: true`. A 1 s candle arrives a few seconds after its second ends (the watermark
  bound plus the slowest partition; measured figures in `docs/DECISIONS.md`).
- `trade`: a sample of the tape, at most the 5 newest trades per market per second. It is
  for display. For exact trades use `GET /trades/recent`. A stream trade carries
  `event_time` and `inserted_at` but no `ingest_time`: the delay through the pipeline alone
  (`inserted_at - ingest_time`) cannot be computed from the stream, only from
  `GET /trades/recent`, which returns the three times.
- A comment line (`: keep-alive`) is sent after 15 s of silence.
- The gateway polls ClickHouse once per second for all subscribers together, and reads rows
  that have been visible for at least 300 ms, so events trail the store by 0.3 to 1.3 s.
- Delivery is at most once: a client that reads too slowly loses its oldest queued events
  (queue of 500), and nothing is replayed after a reconnection (`Last-Event-ID` is ignored).
  On reconnect, refetch `GET /candles` and resume. To build the current minute live, call
  `GET /candles?interval=1m` (it ends with the open candle) and then apply incoming `1s`
  candles to it.
- Limits: 4 concurrent streams per client address, 100 in total. Beyond the first the answer
  is 429 `{"detail": "too many streams for this client"}` without a `Retry-After` header,
  beyond the second 503 `{"detail": "too many streams"}`. An `EventSource` does not retry
  after either (the answer is not an event stream): the client decides when to try again.
