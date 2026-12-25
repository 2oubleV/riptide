# Riptide: specification

Status: approved design, 2026-12-24. This file is the source of truth for what gets built. If something here turns out to be wrong or impossible, say so in your report and in `docs/DECISIONS.md`; do not silently build something else.

## 1. Purpose

Riptide is a real time streaming pipeline over public crypto market data. It is a portfolio project aimed at data engineer recruiters. It must show, with working code and measured numbers:

- a Kafka API broker (Redpanda) with a schema registry and Avro contracts
- Apache Flink doing event time stream processing (watermarks, windows, lateness, an interval join)
- ClickHouse as the real time analytical store
- a deterministic replay mode that makes a streaming system testable
- end to end latency measured and displayed, not claimed

Riptide only reads public market data. It never places orders, holds keys, or touches an account. No API key is needed anywhere.

## 2. What the visitor sees (built in wave 2, but it drives the data contract)

Candles that build live, the trade tape, the price gap between two exchanges for the same asset, anomaly flags, and a Pipeline page with throughput, end to end latency p50/p99, consumer lag and watermark delay.

## 3. Architecture

```
exchange WebSockets -> collector -> Redpanda (trades.raw.v1, Avro)
                                      -> Flink SQL -> candles.1s.v1, candles.1m.v1, spread.1s.v1, anomalies.v1
Redpanda topics -> ClickHouse (Kafka engine + materialized views) -> gateway (FastAPI, REST + SSE) -> dashboard
replayer (recorded capture) -> Redpanda   (tests, CI, offline demo)
```

### 3.1 Collector (Python, asyncio)

- Two public exchanges. Binance trade streams (`<symbol>@trade`) plus one of Coinbase Exchange (`matches`) or Kraken v2 (`trade`). Pick the second one that works reliably from this network without authentication, and say which and why.
- About 10 pairs in total, with at least BTC and ETH present on both exchanges so the cross exchange comparison works.
- One normaliser per exchange, mapping to a single canonical `Trade`:

| Field | Type | Note |
|---|---|---|
| `exchange` | string | `binance`, `coinbase` or `kraken` |
| `symbol` | string | canonical `BASE-QUOTE`, e.g. `BTC-USDT` |
| `base`, `quote` | string | |
| `trade_id` | string | exchange trade id |
| `price`, `qty` | double | document the float choice |
| `side` | enum | taker side, `buy` or `sell` |
| `event_time` | timestamp ms | exchange timestamp |
| `ingest_time` | timestamp ms | collector receive time |

- Reconnect with backoff, heartbeat or ping handling per exchange, gap detection where the exchange gives sequential ids, and counters (messages, reconnects, gaps).
- Produces to `trades.raw.v1`, key = `symbol`, Avro value registered in Redpanda's schema registry.
- A `capture` mode writes raw frames to a file for the replay fixture.

### 3.2 Stream processing (Flink SQL)

- Event time on `event_time`, watermarks with bounded out of orderness, idle source handling, a documented allowed lateness.
- `candles.1s.v1` and `candles.1m.v1`, tumbling windows per `(exchange, symbol)`: open, high, low, close, volume, quote volume, trade count, VWAP, buy volume, sell volume.
- `spread.1s.v1`: per base asset, the price gap between the two exchanges (interval join or join on aligned 1 s windows). If the quotes differ (USDT against USD), the gap includes the stablecoin basis: name the metric honestly and document it.
- `anomalies.v1`: a simple, explainable signal, for example the z score of 1 s returns over a sliding window above a threshold. State the formula.
- Checkpointing on. Pick the delivery guarantee deliberately (exactly once sink, or at least once with idempotent storage) and justify it in `docs/DECISIONS.md`.
- SQL lives in versioned `.sql` files submitted by a script, not typed by hand.

Known trap: with event time, the last window of a finite replay never closes unless the watermark moves past it. Handle it explicitly (for example a final sentinel event) and test it.

### 3.3 ClickHouse

- Kafka engine tables reading the topics (Avro through the schema registry), materialized views into MergeTree family tables: `trades`, `candles_1s`, `candles_1m`, `spread_1s`, `anomalies`.
- `ReplacingMergeTree` (or an equivalent) where a replayed message must not double count.
- An insertion timestamp column on `trades` so that end to end latency = insertion time minus `event_time` can be queried.
- TTL per table sized for a 40 GB VPS disk (for example raw trades 7 days, 1 s candles 2 days, 1 min candles 1 year). Make sure TTLs do not delete replayed historical data during tests (base them on insertion time or handle it in the replayer).
- A read only user for the gateway.

### 3.4 Gateway (FastAPI)

Read only. Endpoints (final shapes documented in `docs/API.md`, which the dashboard is built against):

- `GET /health`
- `GET /symbols`
- `GET /candles?exchange=&symbol=&interval=1s|1m&from=&to=&limit=`
- `GET /trades/recent?exchange=&symbol=&limit=`
- `GET /spread?base=&from=&to=`
- `GET /anomalies?limit=`
- `GET /pipeline/metrics`: events per second, latency p50 and p99 over the last 5 minutes, consumer lag, Flink watermark delay, collector reconnects
- `GET /stream` (SSE): live candle updates and a sampled trade tape

Parameterised queries only, whitelisted intervals, capped limits, CORS restricted to a configured origin, basic rate limiting.

### 3.5 Replay mode

- A real capture of a few minutes (both exchanges), committed if it is under 10 MB compressed.
- `make demo` replays it through the normalisers into Redpanda, lets Flink and ClickHouse process it, and checks the result.
- Replay must be deterministic enough that the integration test can compare ClickHouse candles with a reference computed in plain Python from the same capture.

### 3.6 Deployment files (written, not executed)

`deploy/`: a production compose file, a Caddyfile for TLS in front of the gateway, and `deploy/HARDENING.md` (firewall, only 80 and 443 open, broker and database not exposed, non root containers, read only DB user, how to rotate nothing because there are no secrets beyond the DB password).

## 4. Repository layout

```
pipeline/collector/   exchange clients, normalisers, producer, capture
pipeline/replay/      replayer
pipeline/flink/       SQL jobs, submit script
pipeline/clickhouse/  DDL
pipeline/gateway/     FastAPI app
pipeline/tests/       unit + integration
captures/             recorded sample
infra/                docker-compose.yml (local)
deploy/               production compose, Caddyfile, HARDENING.md
web/                  Next.js dashboard (wave 2, do not create in wave 1)
docs/                 SPEC.md, DECISIONS.md, API.md
.github/workflows/    ci.yml
Makefile, README.md, CLAUDE.md
```

## 5. Build waves

### Wave 1: pipeline (this is the current task unless told otherwise)

Everything in section 3, running locally.

**Acceptance** (run these yourself and paste the real output in your report):

1. `make setup` works from a clean clone (uv, Python 3.12 pinned).
2. `make lint` and `make test` pass. Unit tests cover each normaliser on recorded frames, gap detection, the reference candle computation, gateway parameter validation.
3. `make demo`: starts the stack, replays the capture, and the integration test shows 1 min candles in ClickHouse equal to the Python reference (same open, high, low, close, volume, count for every closed window, within a stated float tolerance). The last window case is covered.
4. `make live` runs the real collector for 5 minutes: trades from both exchanges land in ClickHouse; report events per second and latency p50/p99 as measured.
5. `docker stats` during `make live`: per container memory, and the total. Target: the whole stack fits a 4 GB VPS. Report the real numbers and the tuning applied; if it does not fit, say so plainly.
6. Late event test: an event older than the allowed lateness is dropped or routed as designed, and the test proves it.
7. `make down` stops and removes only this project's containers and volumes.

Also deliver `.github/workflows/ci.yml` (lint, unit tests, and the replay integration test using Docker Compose). Written, not run.

### Wave 2: dashboard

Next.js app in `web/`: Live market (lightweight-charts), Cross exchange gap, Pipeline, Architecture. Plus the final README. Separate task, separate brief.

## 6. Constraints

- Machine: macOS arm64, 18 GB RAM, 11 cores, Python via uv, Docker Desktop with 7.6 GB of which about 2.3 GB is used by the owner's other containers.
- Docker budget for this project: **3.5 GB total**, with `mem_limit` on every service. Starting point: Redpanda 600 MB (single core, developer mode flags), Flink JobManager 500 MB, TaskManager 1 GB, ClickHouse 800 MB with low memory settings, collector and gateway about 150 MB each.
- Host ports only in **9200 to 9299**. Port 8123 is taken by an unrelated ClickHouse container: do not use it, do not touch that container. Compose project name `riptide`.
- Never stop, restart or remove containers you did not start. Many unrelated containers are running.
- Work only inside this repository directory.
- No `git commit`, no push, no remote, no account creation, no secrets, no API keys.
- No global installs. `uv` 0.14 and `pnpm` are available.
- Check current documentation before pinning versions: Flink version and its Kafka and Avro registry connector jars must be a supported combination; verify the exchange WebSocket endpoints and message formats against their current docs and against real frames.
- If Avro through the registry blocks you for more than a reasonable effort on one of the three consumers (Flink, ClickHouse), fall back to JSON with a registered JSON schema for that link, and report it. Do not abandon the registry silently.
- No em dash character (U+2014) anywhere: code, comments, docs, UI.
- Code, comments and docs in English.

## 7. Out of scope

- Any trading, order placement, account, wallet or key.
- Real deployment to a VPS (the owner provisions it later).
- Prometheus and Grafana (the dashboard's Pipeline page covers observability within the memory budget).
