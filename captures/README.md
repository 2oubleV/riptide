# Captures

Real recordings of the two public WebSocket feeds, made with the collector's `capture` mode
on 2026-12-24. They are the fixtures of the replay mode: `make demo`, the integration tests
and several unit tests read them. No account or API key was involved; these are the frames any
anonymous client receives.

| File | Size | Frames | Trades | Recorded (UTC) | Binance endpoint |
|---|---|---|---|---|---|
| `sample.jsonl.gz` | 1 373 505 bytes | 81 295 | 79 194 (Binance 62 925, Coinbase 16 269) | 16:24 to 16:31 | `stream.binance.com:9443` |
| `incident_reconnect.jsonl.gz` | 1 363 022 bytes | 79 601 | 77 500 | 16:08 to 16:15 | `data-stream.binance.vision` |

Both cover 11 markets for about 7 minutes (event time span of the sample: 419.3 s).

## Format

Gzip, one JSON object per line, in arrival order:

```json
{"x":"binance","t":1798129445991,"f":"{\"stream\":\"btcusdt@trade\",\"data\":{\"e\":\"trade\",\"E\":1798129444070,\"s\":\"BTCUSDT\",\"t\":7074481766,\"p\":\"49727.10000000\",\"q\":\"0.25609000\",\"T\":1798129444070,\"m\":true,\"M\":true}}"}
```

- `x`: the exchange the frame came from
- `t`: the collector's receive time, epoch milliseconds (becomes `ingest_time`)
- `f`: the frame exactly as received, as a string (this one, the first Binance frame of the
  sample, arrived 1.9 s after its exchange timestamp `T`). Frames that are not trades (subscription
  acknowledgements, Coinbase heartbeats and `last_match`) are kept: the replay goes through
  the same normalisers as the live collector, including the code that ignores them.

## sample.jsonl.gz

The capture `make demo` replays. What the Python reference computes from it:
87 one minute candles, 3 442 one second candles, 1 261 spread points, 13 anomalies
(including a market wide move at 16:25:50 UTC). No sequence gap on either exchange.

It is not a tidy recording, which is why it is a good fixture: during its first 40 seconds
Binance delivered trades up to 27.6 s after their exchange timestamp while Coinbase stayed
around 60 ms, then Binance caught up. Sorted by arrival, event times go backwards by up to
27 592 ms across the two exchanges, and by 0 ms (Binance) and 106 ms (Coinbase) inside each
exchange. This is the data behind the partition layout decision.

## incident_reconnect.jsonl.gz

An uglier recording, kept on purpose: Binance up to 32 s behind, one disconnection, 6 sequence
gaps and 9 816 Binance trades missing according to the exchange's sequential trade ids. The
unit tests use it to check gap detection on real data and to show what a naive partition
layout would have cost (9 826 trades declared late with a single shared partition).

Honest caveat: both lag episodes happened while this machine's network link was busy with
image downloads, so they say more about the recording conditions than about the exchanges.
They are still exactly the kind of skew an event time pipeline has to survive.

## Recording a new one

```sh
uv run python -m pipeline.collector capture --seconds 420 --out data/my_capture.jsonl.gz
```

`data/` is ignored by git. A capture replaces the sample only if the reference numbers in the
tests are updated with it; keep it under 10 MB.
