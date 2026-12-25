"""Block until the local stack is usable: ClickHouse answers and the Flink job is RUNNING."""

from __future__ import annotations

import sys
import time

import httpx

from pipeline.core import settings

TIMEOUT_S = 240


def clickhouse_ready() -> bool:
    try:
        response = httpx.get(
            f"http://{settings.CLICKHOUSE_HOST}:{settings.CLICKHOUSE_PORT}/",
            params={"query": "EXISTS TABLE riptide.collector_status_mv"},
            auth=(settings.CLICKHOUSE_ADMIN_USER, settings.CLICKHOUSE_ADMIN_PASSWORD),
            timeout=3,
        )
        return response.status_code == 200 and response.text.strip() == "1"
    except httpx.HTTPError:
        return False


def flink_job_state() -> str | None:
    try:
        jobs = httpx.get(f"{settings.FLINK_REST_URL}/jobs/overview", timeout=3).json()["jobs"]
    except (httpx.HTTPError, KeyError, ValueError):
        return None
    states = [job["state"] for job in jobs if job["name"] == "riptide"]
    if "RUNNING" in states:
        return "RUNNING"
    return states[0] if states else None


def flink_tasks_running() -> bool:
    try:
        jobs = httpx.get(f"{settings.FLINK_REST_URL}/jobs/overview", timeout=3).json()["jobs"]
    except (httpx.HTTPError, KeyError, ValueError):
        return False
    for job in jobs:
        if job["name"] == "riptide" and job["state"] == "RUNNING":
            tasks = job["tasks"]
            return tasks["running"] == tasks["total"] > 0
    return False


def main() -> int:
    deadline = time.monotonic() + TIMEOUT_S
    last = ""
    while time.monotonic() < deadline:
        clickhouse = clickhouse_ready()
        state = flink_job_state()
        status = (
            f"clickhouse={'ready' if clickhouse else 'starting'} "
            f"flink_job={state or 'not submitted'}"
        )
        if status != last:
            print(f"[wait] {status}", flush=True)
            last = status
        if clickhouse and flink_tasks_running():
            print("[wait] stack is ready", flush=True)
            return 0
        time.sleep(2)
    print(f"[wait] stack not ready after {TIMEOUT_S} s", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
