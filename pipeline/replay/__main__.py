"""Command line of the replayer.

python -m pipeline.replay --capture captures/sample.jsonl.gz
python -m pipeline.replay --capture captures/sample.jsonl.gz --speed 1 --rebase
"""

from __future__ import annotations

import argparse
import logging
import time
from pathlib import Path

from pipeline.core import settings
from pipeline.core.producer import AvroProducer
from pipeline.core.topics import TRADES_RAW
from pipeline.replay.replayer import load_trades, rebase, replay

DEFAULT_CAPTURE = Path(__file__).resolve().parents[2] / "captures" / "sample.jsonl.gz"


def main() -> None:
    parser = argparse.ArgumentParser(prog="pipeline.replay", description=__doc__)
    parser.add_argument("--capture", type=Path, default=DEFAULT_CAPTURE)
    parser.add_argument("--bootstrap", default=settings.KAFKA_BOOTSTRAP)
    parser.add_argument("--registry", default=settings.SCHEMA_REGISTRY_URL)
    parser.add_argument(
        "--speed", type=float, default=0.0,
        help="0: as fast as possible (default). 1: recorded pace. N: N times faster.",
    )  # fmt: skip
    parser.add_argument(
        "--rebase", action="store_true",
        help="date the capture today: ending now, or starting now when --speed is 1",
    )  # fmt: skip
    parser.add_argument(
        "--no-sentinel", action="store_true",
        help="do not write the final sentinels: the last windows will stay open",
    )  # fmt: skip
    args = parser.parse_args()
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(name)s %(message)s")

    trades = load_trades(args.capture)
    producer = AvroProducer(args.bootstrap, args.registry, client_id="riptide-replayer")
    producer.register(TRADES_RAW, "trade")
    if args.rebase:
        # Last thing before the first record is sent: at the recorded pace the capture must
        # start now to look live (see rebase()), and loading and registering take seconds.
        trades = rebase(trades, time.time_ns() // 1_000_000, live=args.speed == 1)
    result = replay(trades, producer, speed=args.speed, with_sentinel=not args.no_sentinel)
    print(
        f"replayed {result.trades} trades and {result.sentinels} sentinels "
        f"in {result.seconds:.1f}s from {args.capture}"
    )


if __name__ == "__main__":
    main()
