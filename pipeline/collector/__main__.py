"""Command line of the collector.

python -m pipeline.collector run                      live: exchanges -> Redpanda
python -m pipeline.collector capture --seconds 300    record raw frames to a file
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
from pathlib import Path

from pipeline.collector.app import run_collector
from pipeline.collector.capture import capture
from pipeline.collector.config import all_specs
from pipeline.core import settings


def main() -> None:
    parser = argparse.ArgumentParser(prog="pipeline.collector", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="collect live trades and produce them to Redpanda")
    run.add_argument("--bootstrap", default=settings.KAFKA_BOOTSTRAP)
    run.add_argument("--registry", default=settings.SCHEMA_REGISTRY_URL)
    run.add_argument("--seconds", type=float, default=None, help="stop after this long")

    cap = commands.add_parser("capture", help="record raw frames to a gzip JSON Lines file")
    cap.add_argument("--seconds", type=float, default=300)
    cap.add_argument("--out", type=Path, required=True)

    args = parser.parse_args()
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    if args.command == "run":
        asyncio.run(run_collector(args.bootstrap, args.registry, args.seconds))
    else:
        counts = asyncio.run(capture(all_specs(), args.seconds, args.out))
        print(f"captured {sum(counts.values())} frames to {args.out}: {counts}")


if __name__ == "__main__":
    main()
