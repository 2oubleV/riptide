# Riptide

> **En bref (FR).** Riptide est un pipeline de streaming temps réel sur les trades publics de
> deux plateformes crypto (Binance et Coinbase) : un collecteur Python publie les trades en Avro
> dans Redpanda, Flink SQL calcule en event time des bougies 1 s et 1 min, l'écart de prix entre
> plateformes et des anomalies, ClickHouse stocke le tout et une API FastAPI en lecture seule
> l'expose (REST et SSE). Le projet ne lit que des données publiques : aucun ordre, aucune clé
> d'API, aucun compte. Tout se lance avec `make demo`, qui rejoue une capture réelle et vérifie
> que les bougies dans ClickHouse sont égales à une référence calculée en Python pur. Les
> chiffres ci-dessous sont mesurés, pas annoncés. Un tableau de bord Next.js (`web/`) montre les
> bougies qui se construisent en direct, l'écart entre plateformes et les mesures du pipeline ;
> quand le pipeline n'est pas joignable, il affiche une session enregistrée et le dit.
>
> Dépôt : https://github.com/2oubleV/riptide. Tableau de bord en ligne :
> https://riptide-streaming.vercel.app. Le site public est construit sans passerelle (aucun
> pipeline n'est hébergé) : il affiche uniquement la session enregistrée, et l'indique sur
> chaque page.

Real time streaming pipeline over public crypto market data: Redpanda, Flink SQL, ClickHouse,
a FastAPI gateway and a Next.js dashboard. It reads public trades only. It never places an
order and needs no API key, account or wallet. Nothing in it is a trading signal.

- Repository: https://github.com/2oubleV/riptide
- Dashboard online: https://riptide-streaming.vercel.app. The public site is built without a
  gateway (the pipeline is not hosted anywhere), so it shows a recorded session only and says
  so on every page. The live state in the picture below needs the pipeline running on your
  machine.

![Live market page: candles of BTC-USDT building from the stream](docs/screenshots/live-market.png)

## Architecture

```mermaid
flowchart LR
  BIN["Binance<br/>public WebSocket<br/>6 markets, USDT"] --> COL
  CB["Coinbase<br/>public WebSocket<br/>5 markets, USD"] --> COL
  COL["Collector<br/>Python, Avro producer<br/>gaps counted"] --> RAW
  COL --> STATUS
  REP["Replayer<br/>recorded capture"] -.-> RAW

  subgraph RP["Redpanda (schema registry, Avro)"]
    RAW["trades.raw.v1<br/>2 partitions, one per exchange"]
    STATUS["collector.status.v1"]
    OUT["candles.1s.v1, candles.1m.v1<br/>spread.1s.v1, anomalies.v1<br/>trades.late.v1"]
  end

  RAW --> FLINK["Flink SQL, one job<br/>event time, 2 s watermark<br/>windows, join, z score<br/>late trades routed"]
  FLINK --> OUT
  RP --> CH["ClickHouse<br/>Kafka engine, materialized views<br/>ReplacingMergeTree"]
  CH --> GW["Gateway<br/>FastAPI, read only<br/>REST and SSE"]
  FLINK -. job metrics .-> GW
  GW --> WEB["Dashboard<br/>Next.js"]
```

The replayer writes a recorded capture to the same topic as the collector: it is what makes
the stream testable (tests, CI) and what feeds the dashboard offline.

## What it shows

- **Event time done properly.** Watermarks per partition, a stated allowed lateness (2 s),
  late trades routed to their own topic instead of silently dropped, idle sources handled,
  and the classic trap of the last window of a finite replay handled and tested.
- **A streaming system that is testable.** `make demo` replays a real 7 minute capture
  (79 194 trades, both exchanges) through the same code as the live collector and compares
  every 1 min and 1 s candle in ClickHouse with a reference computed in plain Python: open,
  high, low, close and count exactly, sums within 1e-9 (measured worst case 7.0e-14).
- **A partition layout chosen from data.** One partition per exchange: with the usual hash
  of the key, a recorded Binance lag would have had 9 826 trades (12.7%) declared late.
  The simulation is a unit test.
- **Contracts.** Avro schemas in the repository, registered in the schema registry, used by
  the Python producer, Flink and ClickHouse.
- **Numbers that are measured.** Latency is recorded per trade and split into the part the
  pipeline owns and the part it does not.
- **A dashboard that says where each number comes from.** Every figure carries its source
  (table and request), and the site states whether it is live, stale or a recording.

## The dashboard

`web/` is a Next.js app (App Router, TypeScript strict, Tailwind CSS) that talks to the
gateway and to nothing else: no account, no analytics, no third party script.

What serves it at run time, on a development machine: two processes. A Next.js server
(`next start`, Node) that only hands out files: the four pages are static HTML prerendered at
build time (none is rendered on demand, the server reads no data and calls nothing), next to
the JSON files of the recorded session. And the gateway (FastAPI, in Docker), which the
browser calls directly for every figure, over REST and one server sent events connection.

The public site (https://riptide-streaming.vercel.app) is the same code, built by Vercel from
this repository with `NEXT_PUBLIC_API_BASE_URL=none`. No gateway is hosted: every figure there
comes from the recorded session, and the page says so.

| Page | What it shows |
|---|---|
| Live market (`/`) | Candlesticks of one of the 11 markets, 1 s or 1 min, building from the stream as Flink closes each candle. The open minute is marked as not final, a window without a trade has no candle. Volume split by the side of the taker, the trade tape, and the anomaly flags with the rule the gateway states. |
| Cross exchange gap (`/spread`) | For BTC, ETH, SOL and XRP, the per second gap between Coinbase (USD) and Binance (USDT) in basis points, next to the USDT-USD basis that explains most of it. The page says in plain words why this is not an arbitrage signal. |
| Pipeline (`/pipeline`) | Trades per second in total and per exchange, latency p50 and p99 with the gateway's definition and the part the pipeline owns, consumer lag, watermark delay per partition, checkpoints, late trades, collector reconnections and gaps, data freshness. A value the gateway returns as null is shown as unknown, not as zero. |
| Architecture (`/architecture`) | The diagram, the main decisions with their reasons, the measured numbers, the limits, what is online and what never ran. |

Under the navigation, a provenance strip follows the pipeline (exchanges, collector,
Redpanda, Flink, ClickHouse, gateway) with one real figure per stage and the state of the
data.

| | |
|---|---|
| ![Cross exchange gap](docs/screenshots/live-spread.png) | ![Pipeline](docs/screenshots/live-pipeline.png) |
| ![1 minute candles of BTC-USDT](docs/screenshots/live-market-1m.png) | ![Architecture page, recorded state](docs/screenshots/recorded-architecture.png) |

### Three states, never confused

The state is detected in the browser and named in the strip and on the page.

- **Live**: the gateway answers and its newest row is less than 15 s old. Candles arrive
  through one server sent events connection shared by the whole site.
- **Stale**: the gateway answers but nothing arrived recently (the collector is stopped or
  the replay has ended). The last data is shown with its age.
- **Recorded**: the gateway cannot be reached, or the site was published without one. The
  site shows a recorded session: real answers of the gateway saved during a replay, under
  `web/public/recorded/`, with their date. It says so in the strip and on every page, with
  the reason, and nothing pretends to update.
  ([screenshot](docs/screenshots/recorded-market.png))

### Run it against a replay

Requirements on top of the pipeline's: Node 24 and pnpm 9.

```sh
make up          # the pipeline, gateway on http://127.0.0.1:9280 (about one minute)
make web-setup   # pnpm install
make web-build && make web-start    # or: make web-dev
make replay      # in another terminal: 7 minutes of real trades at recorded speed, dated now
```

Open http://localhost:3102. During the replay the site is live; when it ends it turns stale;
after `make down` it shows the recorded session. `make live` feeds it with the real feeds
instead. The gateway only accepts the dashboard's origin (`CORS_ORIGIN`, default
`http://localhost:3102`). Every variable the site reads is documented in
[web/.env.example](web/.env.example).

```sh
make web-check                         # lint, typecheck, unit tests, production build
make web-record                        # next to "make replay": record a new session
cd web && pnpm screenshots             # every page, two widths, light and dark, headless Chromium
cd web && pnpm verify numbers          # figures on screen against the gateway or the recording
cd web && pnpm verify live             # one stream, new candles on the chart, no 429 (needs a replay)
cd web && pnpm verify layout           # no sideways scroll from 320 to 1920 px, one centred column, no third party request
cd web && pnpm verify focus            # Tab through every page: a whole focus ring on every stop
cd web && pnpm verify spacing          # 8 px at least between neighbouring labels, at nine widths
cd web && pnpm verify chart            # the candle chart fits its data, also when the window changes size at once; no uncaught exception
cd web && pnpm verify hosts            # under a host name that is not local, the site calls nothing but itself
```

The last eight drive the running site (`make web-start`) with headless Chromium; install it
once with `cd web && pnpm exec playwright install chromium`.

### Deploying the dashboard

This is how the public site, https://riptide-streaming.vercel.app, is set up: a Vercel project
(Hobby plan) whose root is `web`, Node 24.x, built from GitHub on every push to `main`, with
`NEXT_PUBLIC_API_BASE_URL=none` and the optional link variables of `web/.env.example`. With
`none` the site shows the recorded session only, and its notice reads "Recorded session, not a
live feed. This site is published without a gateway." A deployment with a gateway has not
been done (see Limits). What any deployment has to set:

- `NEXT_PUBLIC_API_BASE_URL` is compiled into the pages, so it is chosen at build time: the
  `https` URL of a gateway the visitors' browsers can reach, or `none` for a site that only
  shows its recorded session.
- On the gateway, `CORS_ORIGIN` must be the origin of the site (several origins separated by
  commas). Nothing else changes: the gateway stays read only and needs no key.
- The default, `http://127.0.0.1:9280`, is only meant for a development machine. A page that
  is not served from `localhost`, `127.0.0.1`, `[::1]` or a name ending in `.localhost` never
  calls a loopback or private address: a site deployed with the default behaves like `none`,
  shows the recorded session and says that no gateway is configured. It sends nothing to the
  visitor's own machine (`pnpm verify hosts` checks it).

## Measured, 2026-12-24

Four live runs of 5 minutes (`make live`) on the development machine (macOS arm64, Docker
Desktop, a home network link), real feeds:

| | |
|---|---|
| Throughput | 94 to 191 trades per second (11 markets), bursts up to 3 472 in one second |
| Collector to queryable row in ClickHouse | p50 0.30 to 0.34 s, p99 1.0 s, in every run |
| End to end from the exchange timestamp | p50 0.6 to 0.8 s; p99 3.8 to 13.6 s, dominated by Binance delivery delays on this network |
| 1 s candle available after its window ends | p50 3.3 to 3.6 s (2 s of it is the watermark bound) |
| Late trades | 0 in all four runs |
| Memory, whole stack | 1 200 to 1 340 MiB used, limits add up to 3 200 MiB: fits a 4 GB VPS |

One run contains a real incident: the Binance stream went silent, the collector reconnected by
itself and counted 5 168 missed trades, Coinbase candles kept flowing. The full table, the
definition of each number and the caveats are in [docs/DECISIONS.md](docs/DECISIONS.md).

## Decisions

Each one is argued, with the test that backs it, in [docs/DECISIONS.md](docs/DECISIONS.md).

- **One partition per exchange.** Flink takes the lowest watermark of the partitions. A
  partition that mixes exchanges declares the trades of a lagging exchange late: 9 826 of
  77 500 on a recorded capture, against 0 with one exchange per partition. Two partitions
  per exchange were tried and delayed every candle, because a partition of quiet markets
  holds the watermark back.
- **Event time, watermark 2 s behind, idle timeout 10 s.** 2 s is 14 times the worst
  disorder observed inside one exchange. The idle timeout keeps one silent exchange from
  freezing the candles of the other.
- **Late trades are routed, not dropped.** They go to `trades.late.v1` and `trades_late`
  with the watermark they were compared to, stay out of every aggregate, and are counted.
- **Avro and the schema registry.** One reviewed `.avsc` per topic is the contract for the
  Python producer, Flink and ClickHouse.
- **At least once, with idempotent storage.** An exactly once sink would show candles only
  at checkpoint boundaries (up to 10 s late). Rows have natural keys, tables are
  `ReplacingMergeTree`, the gateway reads with `FINAL`: a duplicate replaces itself.
- **A replay mode.** A recorded capture goes through the same normalisers as the live
  collector, and a sentinel record per partition closes the last window of the finite
  stream. It is the test fixture, the CI input and the offline demo.
- **A read only gateway.** Constant queries with bound parameters, capped limits, a
  ClickHouse account that cannot write, a rate limit per client address.
- **One stream for the dashboard.** The browser opens a single SSE connection for the whole
  site; the open 1 min candle is assembled from the 1 s candles already emitted, so the
  chart moves during the minute without Flink emitting early.

## At 100 times the volume

Today 11 markets produce 100 to 200 trades per second. Nothing below was measured: no load
test was done. This is what would have to change at 10 000 to 20 000 trades per second, in
the order it would break.

1. **Storage.** A trade row costs 7 to 8 bytes compressed: about 1 GB for the 7 days kept
   today, about 100 GB at 100 times the volume. Raw trades would need a shorter retention
   or cheaper storage, and Redpanda's 4 GiB cap on the raw topic would cover a hundredth of
   the time it covers today. Candles do not grow: their number depends on markets and
   seconds, not on trades.
2. **Reads over raw trades.** `GET /pipeline/metrics` computes exact quantiles over every
   trade of the last 5 minutes with `FINAL`: a few hundred thousand rows today, several
   million then. Latency would move to a per second aggregate maintained by a materialized
   view, with approximate quantiles.
3. **Partitions and watermarks.** One partition per exchange caps the parallelism of the
   Flink source at 2. The next step is several partitions per exchange plus a heartbeat
   record per partition carrying the exchange's newest event time, so that a partition of
   quiet markets does not hold every candle back. The filter for such records already
   exists (the replay sentinel).
4. **The collector.** One Python process and one connection per exchange decode and encode
   every message on one core. It would be split into several processes by group of markets,
   each writing to its own partitions.
5. **Flink.** Parallelism 1 and a heap state backend with 64 MB of managed memory are sized
   for this demo. More slots and RocksDB state come before any change to the SQL.
6. **Single node everywhere.** Replication factor 1 and one machine of 4 GB stop being
   acceptable: three brokers, replicated ClickHouse, separate hosts.

What would not change: the Avro contracts, event time with routed late trades, idempotent
storage, and the replay test that compares every candle with the Python reference, which is
the safety net for all of the above. The dashboard would not change either: its load
follows the number of markets (one candle per market per second, a tape sampled at 5 trades
per market per second), not the number of trades.

## Run the pipeline

Requirements: Docker with Compose, [uv](https://docs.astral.sh/uv/), `make`. About 3.2 GB of
memory for Docker. Host ports 9201, 9223, 9280, 9281 and 9292, bound to 127.0.0.1.

```sh
make setup   # Python 3.12 and dependencies, through uv
make test    # 190 unit tests, no Docker
make demo    # fresh stack, replay the capture, compare ClickHouse with the reference (1 to 2 min)
make live    # real collector for 5 minutes, then a measured report (throughput, latency, memory)
make down    # stop and remove this project's containers, network and volumes, nothing else
```

After `make demo` or `make live` the stack is still up:

```sh
curl 'http://127.0.0.1:9280/candles?exchange=coinbase&symbol=BTC-USD&interval=1m&limit=3'
curl 'http://127.0.0.1:9280/pipeline/metrics'
curl -N 'http://127.0.0.1:9280/stream?exchange=binance&symbol=BTC-USDT'   # live, during make live
make replay   # replays the capture at recorded speed, dated now: an offline live demo
```

The Flink UI is on http://127.0.0.1:9201.

## Limits

- Failure recovery is implemented and was exercised once by hand, not by an automated test.
- No soak test (the longest run is 5 minutes) and no load test beyond what the market
  produced.
- Single node everywhere, replication factor 1. Missed trades are counted, not backfilled.
- The exchange to collector latency includes the clock offset between the exchange and the
  host.
- `deploy/` has never run on a server: no VPS exists, and the gateway has never run on a
  public host.
- The CI workflow has run twice on GitHub, both on 2026-12-25, and that is its whole history.
  The first run failed before any step: the `lint` and `unit` jobs could not resolve
  `astral-sh/setup-uv@v10`, a floating tag that action does not publish. With the action
  pinned to the commit of v10.4.2, the second run passed, all four jobs: lint 9 s, unit 13 s,
  web 38 s (`make web-check`), replay-integration 105 s (`make demo` with Docker on
  `ubuntu-latest`: the stack, the replay of the capture and the comparison with the Python
  reference, then `make down`).
- The dashboard is online at https://riptide-streaming.vercel.app, built without a gateway: it
  shows the recorded session only. Checked on that host on 2026-12-25: the four pages answer
  200; 16 loads in headless Chromium (4 pages, 375 and 1440 px, light and dark) with no
  horizontal overflow and no console message; the home page looked at in a real browser; 119
  requests counted over the four pages by a script outside the repository, all of them to the
  site's own host, none failed. Not checked on that host: Firefox, Safari, a touch device.
- The live and stale states of the dashboard have only run on the development machine. They
  were checked against replays of the capture, with headless Chromium, not against a long
  live session, and never on a public host or over https.
- When a gateway is configured but down, the browser itself writes one failed request in its
  console when the site loads, and one more every 30 s while the tab stays open (the probe
  that brings the site back to live). No script can silence a line the browser logs. A site
  built with `none`, or deployed without a gateway, sends no request and logs nothing.

## Layout

```
pipeline/core/        canonical Trade, Avro schemas, topics, producer, the Python reference
pipeline/collector/   exchange clients, normalisers, gap detection, backoff, capture mode
pipeline/replay/      deterministic replayer
pipeline/flink/       SQL files, submit script, image with the connector jars
pipeline/clickhouse/  schema (Kafka engine, materialized views), server and user settings
pipeline/gateway/     FastAPI: REST and SSE, read only
pipeline/tools/       readiness check, live report
pipeline/tests/       unit tests, and integration tests against the running stack
captures/             recorded frames from both exchanges
infra/                local Docker Compose stack
deploy/               production compose file, Caddyfile, hardening checklist (never run on a server)
web/                  the dashboard: Next.js app, recorded session, screenshot and check scripts
docs/                 SPEC.md, DECISIONS.md, API.md, DESIGN.md, screenshots
```

## Documents

- [docs/DECISIONS.md](docs/DECISIONS.md): every design choice with its reason, the measured
  numbers, the deviations from the spec and the known limits.
- [docs/API.md](docs/API.md): the gateway contract the dashboard is built against.
- [docs/SPEC.md](docs/SPEC.md): the approved design.
- [docs/DESIGN.md](docs/DESIGN.md): the design system of the dashboard.
- [deploy/HARDENING.md](deploy/HARDENING.md): what to check before putting it on a server.
- [captures/README.md](captures/README.md): what the recorded fixtures contain.

## Status

Wave 1 (the pipeline) and wave 2 (the dashboard) are complete. As of 2026-12-25 the
repository is public, the CI has run twice (once green) and the dashboard is online with its
recorded session. Not done: hosting the pipeline (the files in `deploy/` are written but have
never run on a server, so the public site has no gateway and no live state), no soak test and
no automated failure injection. See "Known limits" in the decisions document.
