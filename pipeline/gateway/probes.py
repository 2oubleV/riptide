"""Pipeline health read from the components themselves: Flink's REST API and the Kafka API.

Everything here is best effort. A probe that fails returns None for its fields; the metrics
endpoint must keep answering when Flink or the broker is down, because that is exactly when
someone looks at it.
"""

from __future__ import annotations

import logging
import re
import time
from typing import Any

import httpx
from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from pipeline.core.topics import (
    CLICKHOUSE_TRADES_GROUP,
    FLINK_GROUP,
    TRADES_RAW,
    TRADES_RAW_PARTITIONS,
)

log = logging.getLogger("riptide.gateway.probes")

NO_WATERMARK = -(2**63)  # Long.MIN_VALUE: Flink has not seen a watermark yet
# Flink's REST API serves metrics from a store that it refreshes only when asked, and it answers
# with what the store held before the refresh. So every reading is done twice: the first
# request starts the refresh, the second one, a moment later, reads its result. What is left is
# the refresh period itself (metrics.fetcher.update-interval, 1 s in this project).
METRIC_REFRESH_WAIT_S = 0.35
_SPLIT_WATERMARK = re.compile(
    r"\.split\.(?P<topic>.+)-(?P<partition>\d+)\.watermark\.currentWatermark$"
)


class FlinkProbe:
    """Job state, event time watermark and source backlog, from the JobManager REST API."""

    def __init__(self, rest_url: str, job_name: str = "riptide") -> None:
        self._http = httpx.Client(base_url=rest_url, timeout=3.0)
        self._job_name = job_name
        self._layout: dict[str, Any] | None = None  # cached per job id

    def _get(self, path: str, **params: str) -> Any:
        response = self._http.get(path, params=params or None)
        response.raise_for_status()
        return response.json()

    def _vertices(self, job_id: str) -> dict[str, Any]:
        """Ids of the source vertex and of one sink vertex. Fixed for the life of a job."""
        if self._layout and self._layout["job_id"] == job_id:
            return self._layout
        vertices = self._get(f"/jobs/{job_id}")["vertices"]
        source = next(v["id"] for v in vertices if v["name"].startswith("Source:"))
        sink = next(
            (v["id"] for v in vertices if "sink_candles_1s" in v["name"]), vertices[-1]["id"]
        )
        self._layout = {"job_id": job_id, "source": source, "sink": sink, "names": None}
        return self._layout

    def _metric_names(self, layout: dict[str, Any]) -> tuple[str | None, list[str]]:
        """Names of the backlog metric and of the per partition watermarks of the source.

        They depend on the job (operator names, partitions), so they are looked up, and they
        only exist once the source has started reading: kept once both kinds were found.
        """
        if layout["names"]:
            return layout["names"]
        path = f"/jobs/{layout['job_id']}/vertices/{layout['source']}/metrics"
        names = [m["id"] for m in self._get(path)]
        pending = next((n for n in names if n.endswith(".pendingRecords")), None)
        splits = [n for n in names if _SPLIT_WATERMARK.search(n)]
        if pending and splits:
            layout["names"] = (pending, splits)
        return pending, splits

    def read(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "job_state": None,
            "job_id": None,
            "uptime_ms": None,
            "watermark": None,
            "watermark_delay_ms": None,
            "partition_watermarks": {},
            "source_pending_records": None,
            "checkpoints_completed": None,
            "checkpoints_failed": None,
            "last_checkpoint_duration_ms": None,
            "last_checkpoint_size_bytes": None,
        }
        try:
            jobs = [j for j in self._get("/jobs/overview")["jobs"] if j["name"] == self._job_name]
            if not jobs:
                return result
            job = max(jobs, key=lambda j: j["start-time"])
            result.update(job_state=job["state"], job_id=job["jid"], uptime_ms=job["duration"])
            if job["state"] != "RUNNING":
                return result
            layout = self._vertices(job["jid"])

            watermark_path = f"/jobs/{job['jid']}/vertices/{layout['sink']}/watermarks"
            self._get(watermark_path)  # starts the refresh of Flink's metric store
            time.sleep(METRIC_REFRESH_WAIT_S)
            now_ms = time.time_ns() // 1_000_000
            watermarks = self._get(watermark_path)
            values = [int(w["value"]) for w in watermarks if int(w["value"]) > NO_WATERMARK]
            if values:
                result["watermark"] = min(values)
                result["watermark_delay_ms"] = now_ms - min(values)

            # After the refresh above, so that a cold metric store does not hide the names.
            pending, splits = self._metric_names(layout)
            wanted = [name for name in [pending, *splits] if name]
            if wanted:
                metrics = self._get(
                    f"/jobs/{job['jid']}/vertices/{layout['source']}/metrics", get=",".join(wanted)
                )
                for metric in metrics:
                    split = _SPLIT_WATERMARK.search(metric["id"])
                    if split:
                        value = int(float(metric["value"]))
                        if value > NO_WATERMARK:
                            result["partition_watermarks"][split["partition"]] = value
                    elif metric["id"] == pending:
                        result["source_pending_records"] = int(float(metric["value"]))

            checkpoints = self._get(f"/jobs/{job['jid']}/checkpoints")
            result["checkpoints_completed"] = checkpoints["counts"]["completed"]
            result["checkpoints_failed"] = checkpoints["counts"]["failed"]
            latest = checkpoints["latest"]["completed"]
            if latest:
                result["last_checkpoint_duration_ms"] = latest["end_to_end_duration"]
                result["last_checkpoint_size_bytes"] = latest["state_size"]
        except (httpx.HTTPError, KeyError, ValueError, StopIteration) as exc:
            log.warning("flink probe failed: %s: %s", type(exc).__name__, exc)
        return result


class KafkaLagProbe:
    """Consumer lag on trades.raw.v1: log end offset minus committed offset, per group.

    ClickHouse commits after every block it writes, so its lag is current. Flink commits only
    when a checkpoint completes (every 10 s): its committed lag is an upper bound, and the
    figure to trust for Flink is `source_pending_records` from the Flink probe.
    """

    def __init__(self, bootstrap: str) -> None:
        self._admin = AdminClient({"bootstrap.servers": bootstrap, "client.id": "riptide-gateway"})
        self._partitions = [TopicPartition(TRADES_RAW, p) for p in range(TRADES_RAW_PARTITIONS)]

    def read(self) -> dict[str, Any]:
        result: dict[str, Any] = {FLINK_GROUP: None, CLICKHOUSE_TRADES_GROUP: None}
        try:
            ends = {
                tp.partition: future.result(timeout=3).offset
                for tp, future in self._admin.list_offsets(
                    {tp: OffsetSpec.latest() for tp in self._partitions}, request_timeout=3
                ).items()
            }
            for group in result:
                request = [ConsumerGroupTopicPartitions(group, self._partitions)]
                committed = self._admin.list_consumer_group_offsets(request, request_timeout=3)
                offsets = committed[group].result(timeout=3).topic_partitions
                lag = 0
                for tp in offsets:
                    # A negative offset means the group has committed nothing on this partition.
                    lag += (
                        max(ends[tp.partition] - tp.offset, 0)
                        if tp.offset >= 0
                        else ends[tp.partition]
                    )
                result[group] = lag
        except (KafkaException, KeyError, TimeoutError, ValueError) as exc:
            log.warning("kafka lag probe failed: %s: %s", type(exc).__name__, exc)
        return result
