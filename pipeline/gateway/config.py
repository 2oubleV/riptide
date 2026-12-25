"""Gateway configuration, from the environment."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

from pipeline.core import settings as core


def _csv(value: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in value.split(",") if item.strip())


@dataclass(frozen=True, slots=True)
class GatewayConfig:
    clickhouse_host: str = core.CLICKHOUSE_HOST
    clickhouse_port: int = core.CLICKHOUSE_PORT
    clickhouse_user: str = core.CLICKHOUSE_USER  # the read only account
    clickhouse_password: str = core.CLICKHOUSE_PASSWORD
    clickhouse_database: str = core.CLICKHOUSE_DATABASE
    kafka_bootstrap: str = core.KAFKA_BOOTSTRAP
    flink_rest_url: str = core.FLINK_REST_URL
    # Browsers may only call the API from these origins.
    cors_origins: tuple[str, ...] = field(
        default_factory=lambda: _csv(os.environ.get("CORS_ORIGIN", "http://localhost:3102"))
    )
    # Per client address.
    rate_limit_per_minute: int = int(os.environ.get("RATE_LIMIT_PER_MINUTE", "240"))
    max_streams_per_client: int = int(os.environ.get("MAX_STREAMS_PER_CLIENT", "4"))
    max_streams_total: int = int(os.environ.get("MAX_STREAMS_TOTAL", "100"))
    # Pipeline metrics are computed at most this often, whatever the number of dashboards.
    metrics_cache_s: float = float(os.environ.get("METRICS_CACHE_SECONDS", "2"))
    stream_poll_s: float = float(os.environ.get("STREAM_POLL_SECONDS", "1"))
