"""Connection settings, read from the environment.

Defaults are the host side ports of the local stack (infra/docker-compose.yml), so that
`uv run python -m pipeline.replay` and the tests work from the repository root with no
configuration. Inside the Compose network, services get the internal addresses from Compose.

127.0.0.1 and not localhost: the ports are published on IPv4 only, and `localhost` makes some
clients try ::1 first.
"""

from __future__ import annotations

import os

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9292")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://127.0.0.1:9281")
FLINK_REST_URL = os.environ.get("FLINK_REST_URL", "http://127.0.0.1:9201")

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
CLICKHOUSE_PORT = int(os.environ.get("CLICKHOUSE_PORT", "9223"))
CLICKHOUSE_DATABASE = os.environ.get("CLICKHOUSE_DATABASE", "riptide")
# Local development defaults, identical to infra/docker-compose.yml. Production values come
# from deploy/.env, which is never committed.
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "gateway")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "riptide-gateway-local-dev")
CLICKHOUSE_ADMIN_USER = os.environ.get("CLICKHOUSE_ADMIN_USER", "default")
CLICKHOUSE_ADMIN_PASSWORD = os.environ.get("CLICKHOUSE_ADMIN_PASSWORD", "riptide-local-dev")
