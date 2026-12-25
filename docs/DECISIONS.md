# Riptide: decisions and measured numbers

What was chosen, why, what it cost, and what was measured. Everything dated 2026-12-24 was
measured that day on the development machine (macOS arm64, Docker Desktop, a home network
link shared with other downloads). Where a number comes from a single run it says so. What
is dated 2026-12-25 was observed on GitHub and on the public site, see
[Publication and CI](#publication-and-ci).

Contents: [Versions](#versions) · [Exchanges](#exchanges) · [Data contract](#data-contract) ·
[Partitions](#partitions) · [Watermarks and lateness](#watermarks-and-lateness) ·
[Windows](#windows) · [Spread](#spread) · [Anomalies](#anomalies) ·
[Last window](#last-window-of-a-replay) · [Delivery guarantee](#delivery-guarantee) ·
[ClickHouse](#clickhouse) · [Gateway](#gateway) · [Memory](#memory) ·
[Measured numbers](#measured-numbers) · [Dashboard](#dashboard) ·
[Publication and CI](#publication-and-ci) ·
[Deviations from the spec](#deviations-from-the-spec) · [Known limits](#known-limits)

## Versions

| Component | Pinned | Why this one, what was checked |
|---|---|---|
| Flink | 2.3.1, image `flink:2.3.1-scala_2.12-java17` | Newest Flink with both an official Docker image and a released Kafka connector. 2.4.0 exists on Maven Central but had neither on the day. |
| Flink Kafka connector | `flink-sql-connector-kafka` 5.1.0-2.3 | The `-2.3` suffix is the Flink line it is built for (Maven Central metadata). |
| Flink Avro registry format | `flink-sql-avro-confluent-registry` 2.3.1 | Versioned with Flink itself. Both jars are downloaded in `pipeline/flink/Dockerfile` and checked against their SHA-1. |
| Redpanda | v26.3.2 | Current release; built in schema registry with the Confluent API. |
| ClickHouse | 26.8.74.6-alpine | A current LTS line. A 24.8 image was already cached on the machine but that line has been out of support for over a year. |
| Python | 3.12 (`.python-version`), resolved 3.12.10 | Required by the project rules. Dependencies are locked in `uv.lock`. |
| Main libraries | websockets 17.4, confluent-kafka 2.16.2, fastavro 1.14.0, fastapi 0.168.4, uvicorn 0.58.0, clickhouse-connect 1.14.0 | Resolved by `uv lock` on the day, ranges in `pyproject.toml`. |
| Caddy (deploy only) | 2.11.9-alpine | Latest release on the day. Not run. |

Verified in the documentation before writing code: the Flink 2.3 Kafka SQL connector options
(per partition watermarks, `scan.startup.mode`, sink delivery guarantees), the
`avro-confluent` format and its `schema` option, `table.exec.source.idle-timeout`; the
ClickHouse Kafka engine settings, the `AvroConfluent` format with
`format_avro_schema_registry_url` in the table settings, and the Avro type mapping
(`timestamp-millis` to `DateTime64(3)`, enum to `Enum8` or `String`); Redpanda's
`--mode dev-container` (it bundles no fsync, no CPU pinning and automatic topic creation);
the Binance and Coinbase WebSocket documentation, each compared with real frames.

## Exchanges

**Binance plus Coinbase Exchange.** Coinbase was preferred to Kraken v2 after probing both
from this network without authentication:

- volume: about 15 matches per second on BTC and ETH on Coinbase, about 1 per second on Kraken
  in the same minute, which matters for 1 s candles and for the cross exchange gap;
- prices and sizes arrive as decimal strings (Kraken v2 sends JSON floats);
- sequential `trade_id` per product, so gap detection works, and a `heartbeat` channel that
  makes a dead connection obvious within seconds.

**11 markets**: BTC, ETH, SOL, XRP, BNB, DOGE against USDT on Binance; BTC, ETH, SOL, XRP,
USDT against USD on Coinbase. Four bases exist on both sides. `USDT-USD` is there on purpose:
it is the stablecoin basis that the cross exchange gap contains.

**Binance endpoint: `stream.binance.com:9443`**, not the market data mirror
`data-stream.binance.vision`. In a simultaneous comparison the mirror was 30 to 48 s behind
while the primary endpoint stayed within 2.6 s, and the mirror dropped the connection twice in
14 minutes. This is weak evidence: the network link was busy with image downloads at the
time, and later runs showed the primary endpoint stalling too (see run 3 below). Both serve
the same public streams and neither takes a key.

**Connection handling.** One connection per exchange. Binance: no client pings (its keepalive
is server driven and the library answers), a watchdog reconnects after 15 s without any frame.
Coinbase: client pings every 20 s, watchdog at 15 s, the `heartbeat` channel keeps the
connection chatty. Reconnection uses exponential backoff from 1 s to 60 s with 25% jitter,
reset after 60 s of healthy connection. Gaps are detected from the sequential trade ids and
counted as gaps and as missed trades; the counters are published every 5 s on
`collector.status.v1` and end up on `GET /pipeline/metrics`.

Missed trades are not backfilled. Backfilling needs the REST API, a second code path and rate
limit handling; for a dashboard the honest answer is to count them and show the count.

## Data contract

- One canonical `Trade` (`pipeline/core/model.py`), one Avro schema per topic in
  `pipeline/core/schemas/*.avsc`, registered in Redpanda's schema registry under
  `<topic>-value`. The reviewed `.avsc` file is the contract everywhere: the Python producer
  registers it, Flink is given the same text through the `avro-confluent.schema` option
  (instead of a schema derived from its DDL), ClickHouse resolves it by id through the
  registry. A unit test compares the Flink DDL columns with the `.avsc` files.
- Avro through the registry works on all three links (producer, Flink, ClickHouse). The JSON
  fallback allowed by the spec was not needed.
- `side` is an Avro enum on `trades.raw.v1`, as the spec asks. Flink reads an enum as a string
  but cannot write one, so on the topics Flink writes (`trades.late.v1`) it is a string.
- **Floats.** `price` and `qty` are doubles, as the spec's table says. The exchanges send
  decimal strings with at most 8 decimals; a double carries 15 to 17 significant digits, so
  every individual price and quantity round trips exactly. What is not exact is a sum:
  `volume` and `quote_volume` depend on the order of addition. That is why the acceptance
  test compares OHLC and counts exactly and sums with a relative tolerance. Decimals would
  make the sums exact and were rejected: Flink's `DECIMAL` arithmetic and ClickHouse's
  `Decimal` need a fixed scale chosen per market, and the dashboard plots floats anyway. This
  is an analytics pipeline, not a ledger.

## Partitions

`trades.raw.v1` has **2 partitions, one per exchange**. The key is the symbol, as the spec
asks, but the partition is chosen explicitly (`trade_partition()` in `pipeline/core/topics.py`)
instead of by the default hash of the key. This is the decision that most affects correctness,
and it came from the data.

Flink computes the event time watermark per partition and takes the minimum. With the usual
hash of the symbol, a partition mixes exchanges, and an exchange whose feed lags has its trades
declared late against the other exchange's clock. The recorded captures contain exactly that
situation (Binance up to 27.6 s and 32.3 s behind Coinbase). Simulating Flink's rule on the
captures, with the 2 s bound (`simulate_late` in `pipeline/core/reference.py`, unit tested):

| Layout | Late trades, `incident_reconnect` capture (77 500 trades) |
|---|---|
| one shared partition | 9 826 (12.7%) |
| hash of the symbol over 4 partitions, 12 random layouts | from 0 to more than 9 000 depending on which symbols share a partition |
| one exchange per partition | 0 |

With one exchange per partition a lagging exchange holds the watermark back: candles come
later, but they are complete. Inside one exchange the feeds are in order (maximum disorder
0 ms on Binance, 142 ms on Coinbase in the captures), far inside the bound.

**Why not several partitions per exchange.** The first version had two per exchange. A
partition only advances its watermark when one of its own markets trades, so a partition
holding quiet markets delays every candle of every market. A live run showed it directly:
the partition with BNB and DOGE was 2.2 s behind the one with BTC and ETH in
`GET /pipeline/metrics`. On the captures, the median delay a layout adds on top of the bound
(`watermark_holdback_ms`, unit tested) is 401 ms with one partition per exchange against
928 ms with two (sample capture), 262 ms against 593 ms (incident capture). One partition per
exchange always contains a busy market. At 100 to 200 trades per second there is no
throughput argument for more partitions.

If the volume ever required it, the next step would be several partitions per exchange plus a
per partition heartbeat record carrying the exchange's newest event time (the filter for such
records already exists, see the sentinel below).

## Watermarks and lateness

- Event time is the exchange timestamp. Watermark: `event_time - 2 s` per partition
  (bounded out of orderness), minimum across partitions.
- **Allowed lateness is that bound: 2 s.** Flink SQL window table functions have no separate
  allowed lateness; a record is late when its event time is at or before the current
  watermark. 2 s is 14 times the worst disorder observed inside one exchange (142 ms).
- **Late trades are routed, not dropped**: the same predicate, negated, sends them to
  `trades.late.v1` and to the ClickHouse table `trades_late`, with the watermark they were
  compared to. They are excluded from every aggregate. `GET /pipeline/metrics` reports their
  count. In four live runs the count was 0.
- **Idle partitions**: `table.exec.source.idle-timeout = 10 s`. A partition silent for 10 s
  stops holding the watermark back, otherwise one disconnected exchange would freeze every
  candle of the other. The cost is deliberate: if an exchange stalls for more than 10 s and
  then delivers the trades it was holding, those trades are late and go to `trades.late.v1`.
  Not observed in the live runs: after the one stall that happened (run 3 below) the feed
  resumed with fresh trades, and the gap detector counted the missing ones instead.
- Proved by the integration test `test_trade_older_than_the_allowed_lateness_is_routed_not_aggregated`:
  a trade 500 ms above the watermark lands in its candle; a trade 500 ms below it, and one
  from the middle of the capture, land in `trades_late` and change no candle.

## Windows

`candles.1s.v1` and `candles.1m.v1` are tumbling window table functions per
`(exchange, symbol)`, emitted once when the watermark passes the end of the window. Both are
computed from trades directly; the 1 min candle is not a rollup of 1 s candles, and an
integration test checks that the two agree.

**Open and close without ordering state.** Flink SQL has no `FIRST_VALUE` ordered by event
time inside a window aggregate that is also deterministic under ties. The job builds a sortable
key per trade, `yyyyMMddHHmmssSSS` of the event time followed by the trade id left padded to
20 digits (37 characters), concatenates the price, and takes `MIN` and `MAX` of that string:
`open = price of MIN(key || price)`, `close = price of MAX(key || price)`. Two trades in the
same millisecond are ordered by trade id, exactly like the Python reference, and the result
does not depend on arrival order.

All four outputs and the late routing are one `EXECUTE STATEMENT SET`, so one job reads the
source once: one consumer group, one watermark, one checkpoint.

## Spread

`spread.1s.v1`: an interval join of the 1 s candle stream with itself on the same base asset,
the same window (`a.window_time = b.window_time`) and `a.exchange < b.exchange`. Prices are
the 1 s VWAPs. `gap = price_b - price_a`, `gap_bps = (price_b / price_a - 1) * 10000`.

Joining aligned 1 s windows was preferred to joining raw trades within a time interval: one
row per second per base instead of a product of trades, and a value that can be recomputed
from the candle tables.

**It is a cross quote premium, not an arbitrage spread.** Binance quotes in USDT, Coinbase in
USD, so the gap contains the price of USDT in USD (about 9 basis points during the captures,
with USDT around 0.9991 USD). The schema, the API (`includes_stablecoin_basis`) and this file
name it that way, and the collector records `USDT-USD` so the dashboard can show the basis
next to the gap. Seconds in which only one exchange traded produce no point.

## Anomalies

Explainable on purpose:

```
r(t)   = ln(close(t) / close(previous non empty 1 s candle of the same market))
mean, stddev = sample statistics of r over the previous 5 minutes, r(t) itself excluded
z(t)   = (r(t) - mean) / stddev
flag   when samples >= 30 and |z| >= 4 and |r| >= 0.0002
```

- The current return is excluded from its own baseline, otherwise a large move dampens its
  own score.
- `samples >= 30`: no flag for a market that has barely traded. `|r| >= 2 bps`: on a market
  where the price sits still, the standard deviation is tiny and a single tick would score
  |z| in the tens.
- The constants live in `pipeline/core/reference.py`; a unit test checks that the Flink SQL
  uses the same values, and the gateway builds the formula it returns from them.
- On the sample capture: 13 flags, 10 of them in the same second, one on every market except
  `USDT-USD` (a market wide drop at 16:25:50 UTC, z from -8 to -28). The integration test
  compares the flags with the reference.

## Last window of a replay

With event time, the last window of a finite stream never closes: nothing moves the watermark
past it. The replayer ends with a **sentinel**: one record per partition (`exchange =
'sentinel'`) at the start of the last minute plus two minutes. The Flink `trades` view and the
ClickHouse materialized view filter it out, so it only moves the watermark.

Tested in both directions: `test_last_window_stays_open_without_a_sentinel` (the last minute
is absent from ClickHouse before the sentinel, while earlier windows are already final) and
`test_sentinel_closes_the_last_window`.

## Delivery guarantee

**At least once, with idempotent storage.** Chosen over exactly once sinks.

- An exactly once Kafka sink commits its transaction when a checkpoint completes. Consumers
  reading committed data would see candles only at checkpoint boundaries: with a 10 s
  interval, up to 10 s of added latency on a dashboard whose point is to be live. Shortening
  the interval to hide that is paying for the guarantee twice.
- At least once means a restart can emit a window twice. Every stored row has a natural key
  (`exchange, symbol, event_time, trade_id` for trades; `exchange, symbol, window_start` for
  candles; and so on), the tables are `ReplacingMergeTree` ordered by that key, and the
  gateway reads them with `FINAL`. A duplicate replaces itself.
- This is only correct if a recomputed window equals the first one. It does when the job
  restarts from a checkpoint: state and source offsets are restored together and the window
  functions are deterministic. Checkpoints every 10 s, retained on cancellation;
  `pipeline/flink/submit.sh` resumes from the newest one when it resubmits the job.

What was verified, and what was not:

- Verified by test: 2 000 raw trades and 20 candle messages sent a second time change nothing
  (`test_redelivered_messages_do_not_double_count`).
- Verified by hand, once: after a JobManager restart the job is gone; resubmitting it logged
  `resuming from checkpoint .../chk-40`, Flink reported `restored: 1`, the TaskManager log
  showed the state restore and a seek to the checkpointed offset of each partition, and
  checkpoints continued from 41.
- Not verified: that candles are bit for bit the same after a failure in the middle of a
  busy stream. The mechanism is there; an automated failure injection test is missing.
- Known weak spot: if the checkpoint directory is lost, the job starts from the committed
  consumer group offsets with empty state. Windows that were open at that moment are
  recomputed from part of their trades, and that partial candle replaces the complete one in
  ClickHouse. Raw trades are unaffected.

## ClickHouse

- One Kafka engine table per topic (`AvroConfluent`), one materialized view, one target table.
  `ReplacingMergeTree(inserted_at)` everywhere except `collector_status` (plain `MergeTree`,
  an append only log).
- `inserted_at DateTime64(3) DEFAULT now64(3)` on every table. On `trades` it gives the end
  to end latency per trade; on the candle tables, how long after its window a candle became
  queryable.
- **TTL on `inserted_at`, never on event time**, so replaying an old capture does not delete
  itself. Raw and late trades 7 days, 1 s candles 2 days, 1 min candles 1 year, spread 7 days,
  anomalies 30 days, collector status 7 days.
- Flush intervals are the latency floor of the store: 500 ms for trades and 1 s candles,
  1 s for the other topics.
- **Disk, for a 40 GB VPS.** Measured compressed size: 7.2 to 8.3 bytes per trade row, 61 to
  70 bytes per 1 s candle, 53 to 75 bytes per spread point (four live runs). At the measured
  190 trades per second that is 16.4 million trades a day: about 1 GB for 7 days of trades,
  0.13 GB for 2 days of 1 s candles, 0.15 GB for 7 days of spread. A year of 1 min candles is
  5.8 million rows: about 0.4 GB at the 70 bytes per row of the 1 s candles (the 1 min table
  only held 55 rows per run, too few to measure its own compression). Redpanda is capped by retention at 4 GiB for raw trades and 1.6 GiB for the
  other topics. Images are about 2.5 GB. A market ten times busier still fits.
- **Read only account.** `gateway`: `readonly = 1`, `SELECT` on `riptide.*` only, 10 s and
  50 000 rows per query. Checked on the running server: `INSERT`, `DROP`, reading
  `system.users` and changing a setting are all refused.

## Gateway

- Every query is a constant string with server side bound parameters; table names come from
  a two entry mapping keyed by the whitelisted interval; every limit is capped by the
  validation layer before the query. Then the read only account, in case that code is wrong.
- Validation is declarative (FastAPI): 34 parametrised cases check that nothing invalid
  reaches the database object at all.
- Rate limiting is a sliding window per client address in process memory (240 per minute),
  plus caps on concurrent streams. Enough for one gateway process in front of a demo.
- `GET /stream` does not hold one ClickHouse query per client: a single poller reads new rows
  once per second and fans them out. It reads rows by insertion time with a 300 ms settle
  margin and one cursor per table, because a block receives its `inserted_at` slightly before
  it becomes visible; without the margin a block could appear behind a cursor that had
  already moved past it.
- `GET /pipeline/metrics` is cached for 2 s. Latency quantiles are exact (`quantilesExact`
  over at most a few hundred thousand rows), not estimates.
- **Flink metrics are read twice.** Flink's REST API serves metrics from a store that it
  refreshes only when asked, and answers with the previous content. Polled every 15 s, the
  watermark looked 18 to 21 s old in a run where candles were arriving 3.6 s after their
  window. The probe now sends one request to start the refresh, waits 350 ms and reads; the
  fetcher interval is set to 1 s. In the next run the median reading was 2.9 s.
- The 1 min candle that is still open is assembled by the gateway from the 1 s candles
  already emitted and marked `closed: false`, so the chart can move during the minute without
  Flink emitting early (early firing would make every window non final and break the
  equality test).

## Memory

Limits (every service has one) and what a live run used, in MiB. `docker stats` sampled every
15 s during the 5 minute live runs; the figures are the highest peak seen across four runs.

| Container | Limit | Peak used | Tuning |
|---|---|---|---|
| redpanda | 600 | 112 | `--smp=1 --memory=400M --reserve-memory=0M`, developer mode locally |
| flink-jobmanager | 500 | 386 | process size 460m, metaspace 144m, overhead fixed at 64m |
| flink-taskmanager | 1000 | 533 | process size 940m, managed memory 64m (heap state backend, no RocksDB), network 32m, metaspace 144m, 2 slots, parallelism 1 |
| clickhouse | 800 | 240 | server memory ratio 0.75, mark cache 64 MB, small background pools, 2 threads and 256 MB per query, most system log tables disabled, small librdkafka queues |
| gateway | 150 | 66 | one uvicorn worker |
| collector | 150 | 36 | |
| **Total** | **3200** | **1339** | |

Two one shot containers exist only during start up: `redpanda-init` (128) and `flink-submit`
(384, a JVM for the SQL client, about 30 s).

**Does it fit a 4 GB VPS?** Yes for this workload, with room: the stack used 1 200 to 1 340 MiB,
a third of the machine, and the limits add up to 3 200 MiB. What remains uncertain: the JVM
containers grow slowly over the first minutes (the JobManager peak went from 335 to 386 MiB
between runs) and 5 minutes is not a soak test; ClickHouse memory grows with
merges and with the 7 day retention filling up. The limits are the guarantee, not the
measured use: if a container reaches its limit it is that container that is killed and
restarted, not the machine. `deploy/HARDENING.md` adds 2 GB of swap as a safety net. The
dashboard of wave 2, if hosted on the same machine, has about 500 MiB left under 4 GiB.

## Measured numbers

### Capture and replay (`make demo`)

- `captures/sample.jsonl.gz`: 1 373 505 bytes, 81 295 frames, 79 194 trades (Binance 62 925,
  Coinbase 16 269), 11 markets, 419.3 s of event time.
- Reference computed in plain Python from the same capture: 87 one minute candles, 3 442 one
  second candles, 1 261 spread points, 13 anomalies. ClickHouse holds the same rows.
- **Tolerance of the equality test**: open, high, low, close and trade count must be equal
  exactly; volume, quote volume, VWAP, buy and sell volume within a relative 1e-9 (the Python
  reference sums with `math.fsum`, Flink sums in arrival order). Measured worst relative
  difference: 7.0e-14 over the 1 min candles (198 of 435 summed fields bit identical),
  2.3e-14 over the 1 s candles (12 161 of 17 210 bit identical).
- 12 integration tests in about 30 s; `make demo` from nothing to "passed" in 55 s to
  1 min 34 s (four runs) with the images already built.

**A replay at recorded pace (`make replay`) does not reproduce these counts, by design.**
`make demo` shifts the capture by a whole number of minutes (`rebase(live=False)`), so every
trade keeps its place inside its second and its minute and the windows are the reference's.
`make replay` makes the first frame arrive now (`rebase(live=True)`): the shift is whatever
the clock reads at that instant, to the millisecond, so every window boundary falls
somewhere else in the same trades. The trades are identical (79 194 each time); the
windows built from them are not. Seen so far for one capture: 13 anomaly flags in
`make demo`; 17 then 16 in the two replays recorded for the dashboard (the session saved in
`web/public/recorded/` is the second) and 19 in a third replay, reported during the review
of the dashboard. In the same order: 3 442 one second candles against 3 440 then 3 442,
1 261 gap points against 1 266 then 1 265, and 87 one minute candles against 88 in the
saved session. A flag depends on which trades share a second and on the five minutes
before it, which is why it moves the most.
Only `make demo` is compared with the Python reference; the dashboard, fed by `make replay`
or by its recorded session, shows numbers of the same order, not the same numbers.

### Live runs (`make live`, 5 minutes each, real feeds)

**Latency is measured per trade, over every trade inserted during the window:**

- end to end = `inserted_at - event_time`: from the exchange's timestamp to a row that can be
  queried in ClickHouse. It includes the exchange's own batching, the network, and any offset
  between the exchange clock and this machine's clock (not corrected).
- exchange to collector = `ingest_time - event_time`: everything before this code.
- collector to ClickHouse = `inserted_at - ingest_time`: Redpanda plus the ClickHouse consumer
  flush. This is the part the pipeline is responsible for.

Quantiles are exact, in milliseconds.

| | Run 1 | Run 2 | Run 3 | Run 4 |
|---|---|---|---|---|
| Partition layout | 2 per exchange | 2 per exchange | 1 per exchange | 1 per exchange |
| Trades inserted | 57 680 | 55 449 | 28 611 | 35 511 |
| Events per second (mean) | 191.0 | 184.4 | 94.4 | 117.3 |
| Binance / Coinbase per second | 146.6 / 44.3 | 148.5 / 35.9 | 68.1 / 26.4 | 91.5 / 25.8 |
| Busiest second | 3 472 | 1 645 | 703 | 872 |
| End to end p50 / p99 | 621 / 6 458 | 611 / 3 842 | 715 / 13 462 | 806 / 13 576 |
| Exchange to collector p50 / p99 | 246 / 5 899 | 214 / 3 392 | 300 / 13 112 | 332 / 13 087 |
| **Collector to ClickHouse p50 / p99** | **305 / 1 009** | **301 / 997** | **330 / 1 024** | **335 / 1 023** |
| Coinbase alone, end to end p50 / p99 | 450 / 1 151 | 390 / 1 086 | 408 / 1 103 | 414 / 1 213 |
| 1 s candle availability p50 / p99 | 3 497 / 7 778 | 3 579 / 6 821 | 3 282 / 16 474 | 3 415 / 15 707 |
| 1 min candle availability p50 / p99 | 3 835 / 5 680 | 4 073 / 5 683 | 2 884 / 3 479 | 3 426 / 16 318 |
| Watermark delay, min / median of 17 polls | not measured | stale metric | 2 812 / 2 927 | 2 620 / 2 927 |
| Late trades | 0 | 0 | 0 | 0 |
| Reconnects, gaps, missed trades | 0, 0, 0 | 0, 0, 0 | 1, 6, 5 168 | 0, 0, 0 |
| Peak memory, MiB | 1 245 | 1 293 | 1 336 | 1 339 |

"Candle availability" is `inserted_at - window_end` of the candle rows: how long after a
window ends its candle can be queried.

How to read these numbers:

- **The pipeline's own latency is stable: about 0.3 s at the median and 1.0 s at p99**, in
  every run, whatever happened upstream. It is bounded by two flush intervals (the producer's
  5 ms linger and ClickHouse's 500 ms block flush).
- **The end to end tail is the Binance feed as received on this network**, not the pipeline.
  Coinbase, on the same machine in the same seconds, stays near 1.2 s at p99. The Binance
  delay comes in episodes. Run 4 in 20 s buckets: a median of 0.3 s and a maximum under 1.1 s
  for most of the run, and two episodes of 40 to 60 s during which the median rose to 4 s and
  then 10 s (maximum 13.8 s); in the first one Coinbase also reached 2 s. The likely cause is
  a congested home link (other downloads were running on the machine) hitting the busier,
  longer haul stream hardest, but this was not isolated. A server in a data centre should see
  something else. Measure there before quoting a number.
- **Run 3 contains a real incident.** 24 s after connecting, the Binance stream went silent.
  The watchdog (30 s at the time) reconnected after one backoff of 1.2 s; the gap detector
  counted 5 168 trades missing across the 6 markets; Flink's idle timeout let Coinbase candles
  continue during the silence; no trade was late; nothing needed a human. It also shows the
  cost: candles of that period arrived late (p99 16 s) and the missing Binance trades are
  missing from the candles. The watchdog is 15 s since then (run 4).
- **Candles arrive about 3.4 s after their window ends** at the median. The floor is the 2 s
  watermark bound, plus the feed delay, the 200 ms watermark interval and the ClickHouse
  flush. When a feed is delayed the candles wait for it: that is the design, and it is the
  p99 of runs 3 and 4. The watermark delay read from Flink has a median of 2.9 s.
- The live runs do not show a clear gain from one partition per exchange (1 s candles at
  3.3 to 3.4 s against 3.5 to 3.6 s): four single runs under different conditions cannot. The
  reproducible evidence for that choice is the capture simulation in
  [Partitions](#partitions) and the per partition watermarks observed in run 2.
- Throughput here is the market's, not a capacity figure: 11 markets produce 100 to 200 trades
  per second, with bursts above 3 000 in one second. No load test was done. During the replay
  the same stack ingests the 79 194 trades of the capture in a few seconds.

## Dashboard

Wave 2, in `web/`: Next.js 16 (App Router), React 19, TypeScript strict, Tailwind 4, pnpm.
The visual rules are `docs/DESIGN.md`; this section records what that file does not decide.

- **What serves it at run time.** The four pages are static HTML, prerendered at build time
  and handed out by `next start`. There is no route handler and no server action, and the
  Next server never calls the gateway. The browser calls the gateway directly: REST, plus
  one server sent events connection. That is the development machine. The public site is
  the same code built by Vercel with `NEXT_PUBLIC_API_BASE_URL=none`: no gateway is hosted,
  and every figure there comes from the recorded session
  (see [Publication and CI](#publication-and-ci)).
- **One stream for the whole site.** A single client store, mounted in the root layout, owns
  the only `EventSource` and shares it between the pages; `GET /pipeline/metrics` is polled
  every 5 s (every 2.5 s for the first 12 samples, so that the charts of the Pipeline page
  have a line within half a minute). The reason is the gateway's limits, 240 requests a
  minute and 4 streams per client address, with every local client behind one address.
- **Three states, detected in the browser.** Live. Stale when the gateway answers but
  `freshness_ms` is missing or above 15 s (in the 12 minute live run of this wave it never
  exceeded 0.9 s, so 15 s cannot be a quiet moment of the market). Recorded when the gateway cannot be reached: the
  site then shows `web/public/recorded/`, real answers of the gateway saved during a replay
  by `web/scripts/record-session.mjs`, with their date, and asks `/health` every 30 s to
  come back to live. `NEXT_PUBLIC_API_BASE_URL=none` forces the recorded state. Recorded
  data is never presented as live: the strip and a notice on every page say so.
- **A deployed site never calls the visitor's own machine.** The gateway address defaults to
  `http://127.0.0.1:9280`, which is right on a development machine and wrong anywhere else:
  served from a public host, every visitor's browser would request its own loopback (a
  console error on every page, and a local network permission prompt in recent Chrome). The
  decision is taken in the browser, in one pure function (`web/src/lib/gateway-target.ts`,
  unit tested): when the page is not served from `localhost`, `127.0.0.1`, `[::1]` or a name
  ending in `.localhost`, and the gateway address is a loopback, private, link local or
  single label address, the site behaves exactly as with `none`: recorded session, no
  request, no stream, no probe. The notice then says that no gateway is configured for this
  site, not that the gateway cannot be reached.
- **Every answer is validated at the boundary** with zod (`web/src/lib/schemas.ts`). An
  answer that does not match the documented shape is reported as such and not drawn.
- **Charts.** Candlesticks with lightweight-charts 5 (Apache 2.0, attribution kept), wheel
  zoom off so that the page scrolls, and a time axis in UTC drawn by the site under the
  volume bars, with labels only under the time the data covers. The candles are a custom
  series of that library, drawn like its own but with a body of 24 px at most, the limit the
  volume bars already had: the library has no such option, and without it three candles
  sharing a plot become three blocks.
- **The candle chart shows its data and nothing else.** One rule in every state and on
  every path (first data, another interval or market, a backfill, a new candle, a resize),
  in `web/src/lib/chart-range.ts`, unit tested: fewer candles than the plot can hold, the
  visible range is the data (1 min candles share the whole plot; 1 s candles keep 28 px and
  fill it from the left, then tighten); a full plot shows the newest candles at 8 px each
  and follows the newest one. A drag or a pinch makes the view the reader's: it keeps its
  zoom, and moves by one slot per new candle only while the newest one is in view. A double
  click on the time axis gives it back.
- **No time slot is ever wider than half the plot.** That is the limit lightweight-charts
  keeps by itself, and for a reason: as soon as one slot is wider than the plot its time
  scale fails an assertion ("right should be >= left"). A first version of the rule lifted
  that limit (`maxBarSpacing`) so that a single candle could take the whole plot. A window
  that went at once from 1440 to 375 px with two to four 1 min candles on screen then kept,
  until the rule ran again, a slot of 265 to 530 px in a plot of 234 px, and the library
  threw an uncaught exception. The override is removed and the rule stays inside the limit
  at every width, a plot of a few pixels included, so the library corrects itself during a
  resize before the rule is applied again. A single 1 min candle therefore has half the plot
  and sits in the middle. A chart without a width (hidden behind its table, or in a column
  too narrow for a plot) is left alone until it has one. Every other chart is SVG with d3 scales. The palette of DESIGN.md is used
  unchanged: a rising candle is hollow and blue, a falling one filled and red, so direction
  never rests on colour alone; Binance is blue and Coinbase orange on every page.
- **A replay is shown as what it is.** During a replay `collector` is empty while trades
  arrive: the strip names the replay as the feed, and the Pipeline page says that the
  collector sent no report. Once nothing arrives either, only the missing report is stated.
  After the sentinel that ends a replay the watermark is ahead of the clock. This can only
  be seen in the Stale state of a running gateway whose replay has ended: the delay is then
  shown as negative, with the reason, not as zero.
- **The recorded session shows the pipeline at work, not its ending.** A finite replay ends
  in a state no live pipeline has: nothing arrives, the lag is zero, the watermark is ahead
  of the clock. `web/scripts/record-session.mjs` therefore keeps the metrics up to the last
  sample taken while trades were still arriving (the rule is `whileArriving` in
  `web/scripts/session-samples.mjs`, unit tested): `metrics.json` is that sample and the
  history ends there. Candles, trades, gap points and flags are saved after the end, when
  they are complete.
- **Numbers.** Narrow no-break space between thousands, a real minus sign, every time in
  UTC, the percent sign with no space before it and units with one.
- **CORS.** The default origin accepted by the gateway is `http://localhost:3102`, the port
  of the dashboard (compose file and gateway settings).

Checked on 2026-12-24 with headless Chromium driving the production build
(`web/scripts/verify.mjs` and `web/scripts/screenshots.mjs`):

| Check | Result |
|---|---|
| Figures on screen against their source | 20 of 20 equal the gateway during a replay and during a live run; 22 of 22 equal the recorded session. They include a closed 1 min candle (open, high, low, close, trade count), latency p50 and p99, and a gap in bps. A candle Flink has just closed reaches the page through the stream up to 1.3 s after the store has it; until then the page shows that minute as open and says so ("open, not final"), with fewer trades and another close. The check compares a closed candle with a closed row: run at that instant without waiting, it reported 17 of 20 (close, trade count, state), reproduced twice on purpose; it now gives the stream 5 s. |
| One stream, live run on the real feeds, 5 minutes over the four pages | 265 candle events in the first 30 s and the chart 30 candles longer; 150 requests to the gateway, at most 52 in any 60 s; 1 `EventSource` opened in the whole visit; no answer with status 429. |
| Same check during a replay, on the final build | 302 candle events in the first 30 s and the chart 35 candles longer; 150 requests, at most 52 in any 60 s; 1 stream; no 429. |
| Layout, 320 to 1920 px | No page scrolls sideways; navigation, strip, main and footer share one centred column; the browser contacts only the site and the gateway. |
| Keyboard focus, 375 and 1000 px, light and dark | Every stop shows a whole ring; an element half out of a scrolling row is brought into view. |
| Neighbouring labels, 375 to 1600 px | At least 8 px between labels on one row at nine widths; no table cut from 1100 px. |
| Candle chart, recorded state and during a replay (`verify chart`) | 29 views fit their data in the recorded state, 30 during a replay. Recorded: 8 one minute candles span the plot (11 px of air on the left, 21 px on the right, marks 24 px wide). Live, two minutes into a replay: 3 candles, slots of 353 px. 1 s candles at 8 px with the newest 21 px from the right edge, before and after a new candle; a pan stays where the reader left it; a double click on the axis fits again. The window set at once from 1440 px to 375, 200, 141 (a plot of 3 px) and 120 px (no plot) and back, in both intervals (16 changes), and the chart hidden behind its table twice: no uncaught exception, no console error. Before the half plot limit was restored, the same command failed with "Assertion failed: right should be >= left". |
| Served under a host name that is not local (`riptide.example`, mapped inside Chromium) | Default build, gateway running: 5 pages, 35 s on the first, 150 requests, all to the site itself; none to `127.0.0.1:9280`; no console message; recorded state; the notice reads "No gateway is configured for this site." On `http://localhost:3102` the same build is live and calls the gateway (10 requests in 6 s). |
| Build with `NEXT_PUBLIC_API_BASE_URL=none` | Under `riptide.example` and on `localhost`: no request outside the site, no console message, recorded state, the notice reads "This site is published without a gateway." |
| Recorded session, regenerated with `make web-record` next to `make replay` | 78 metric samples, all taken while trades arrived (2 later ones left out); the last one has a newest row 34 ms old, a watermark 2.9 s behind the clock and 61 records of lag; no sample has a negative watermark delay. |

Limits of the dashboard: its live and stale states ran only on the development machine, in
headless Chromium (no Firefox, no Safari, no real phone), against replays and one live run
of 12 minutes, never on a public host or over https. Every check in the table above was run
on the development machine; what was checked on the public site is listed under
[Publication and CI](#publication-and-ci).
Under 1100 px the wide tables and the provenance strip scroll sideways inside their own
frame. The labels that lightweight-charts draws on its canvas (the price axis) cannot be
measured by the spacing check. The guard against local addresses was checked with a host
name mapped to this machine inside Chromium (`--host-resolver-rules`), not on a real public
host. When a gateway is configured but down, the browser logs one failed request when the
site loads and one every 30 s (the probe): no script can silence it.

## Publication and CI

Observed on 2026-12-25, on GitHub and on the public host.

- **Repository.** https://github.com/2oubleV/riptide, public, branch `main`.
- **CI: two runs, one green. That is the whole history.** `.github/workflows/ci.yml` calls
  the same Makefile targets as a developer. The first run failed before any step. The second
  run passed, all four jobs: lint 9 s, unit 13 s, web 38 s (`make web-check`),
  replay-integration 105 s (`make demo` with Docker on `ubuntu-latest`: the stack, the
  replay of the capture and the comparison with the Python reference, then `make down`).
- **`setup-uv` is pinned to a commit.** Cause of the first failure: the workflow asked for
  `astral-sh/setup-uv@v10`, and that action publishes no floating `v10` tag, so the `lint`
  and `unit` jobs could not resolve it and stopped before their first step. Fix: the action
  is pinned to `astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951`, the commit of
  v10.4.2, with the version in a comment. The workflow had never run before that day.
- **Dashboard online.** https://riptide-streaming.vercel.app, a Vercel project (Hobby plan) whose
  root is `web`, Node 24.x, built from GitHub on every push to `main`. Build variables:
  `NEXT_PUBLIC_API_BASE_URL=none` and the optional link variables of `web/.env.example`.
  With `none` the site shows the recorded session only; its notice reads "Recorded session, not a live feed. This site is published without
  a gateway."
- **Checked on that host:** the four pages answer 200; 16 loads in headless Chromium (4
  pages, 375 and 1440 px, light and dark) with no horizontal overflow and no console
  message; the home page looked at in a real browser; 119 requests counted over the four
  pages by a script outside the repository, all of them to the site's own host, none failed.
- **Not checked on that host:** Firefox, Safari, a touch device.
- **Still never run:** `deploy/` on a server, the gateway on a public host, the live and
  stale states on a public host or over https, a soak test. No VPS exists.

## Deviations from the spec

| Spec | Built | Why |
|---|---|---|
| `trades.raw.v1`, key = symbol | key = symbol, but the partition is chosen explicitly: one partition per exchange | Default key hashing mixes exchanges in a partition and declares a lagging exchange's trades late. See [Partitions](#partitions). |
| Topics: raw, two candles, spread, anomalies | plus `trades.late.v1` and `collector.status.v1` | Late trades are routed and kept, as the spec allows ("dropped or routed"); collector counters need a path to the gateway. |
| Tables: trades, two candles, spread, anomalies | plus `trades_late` and `collector_status` | Same reason. |
| Layout: collector, replay, flink, clickhouse, gateway, tests | plus `pipeline/core/` (model, schemas, Avro, topics, producer, reference) and `pipeline/tools/` (wait for readiness, live report) | Code shared by the collector, the replayer, the gateway and the tests needs one home. |
| `side`: enum | enum on `trades.raw.v1`, string on `trades.late.v1` | Flink's Avro format cannot write an enum. |
| "About 10 pairs" | 11 | Four shared bases plus `USDT-USD` for the basis. |
| A capture of a few minutes | two captures (2.7 MB in total) | The second one is a recorded incident used by unit tests. |
| Binance trade streams | the primary endpoint, not the market data mirror | See [Exchanges](#exchanges). |
| Final README in wave 2 | a short README already in wave 1 | A repository without one is hard to review. |
| Avro, with a JSON fallback if blocked | Avro on every link | No fallback was needed. |

## Known limits

- Failure recovery is implemented and was exercised once by hand, not by an automated test.
- No soak test: the longest continuous run is 5 minutes. Memory growth, merges under a full
  retention window and the 24 h forced disconnection of Binance have not been observed.
- No load test beyond what the market produced.
- Single node everywhere, replication factor 1.
- Missed trades are counted, not backfilled.
- The exchange to collector latency includes clock offset between the exchange and the host;
  it is not corrected (no NTP offset measurement).
- `deploy/` has not been run: no VPS exists. The production compose file passes
  `docker compose config`; Redpanda without developer mode, ClickHouse and Caddy as non root
  users are configured from documentation, not from a test.
- The gateway has never run on a public host. The public dashboard is built without one and
  shows the recorded session only; the live and stale states have never run on a public host
  or over https.
- The CI workflow has run twice (2026-12-25): one failure on an action tag that does not
  exist, then one green run of the four jobs. See [Publication and CI](#publication-and-ci).
- Rate limiting is per process and in memory.
