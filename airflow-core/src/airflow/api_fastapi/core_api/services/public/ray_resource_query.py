#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Read worker metrics in bounded batches and summarize the entire observation period."""

from __future__ import annotations

import math
from dataclasses import asdict
from datetime import timedelta
from itertools import groupby
from operator import itemgetter

from sqlalchemy import case, func, select
from sqlalchemy.orm import Session

from airflow.api_fastapi.core_api.services.public.ray_resource_stats import Limits, Record, Statistics, Worker
from airflow.configuration import conf
from airflow.models.ray_dashboard import RayDashboardMetricSample as Sample

METRICS = {
    "cores": "ray_node_cpu_count",
    "cpu": "ray_node_cpu_utilization",
    "used": "ray_node_mem_used",
    "total": "ray_node_mem_total",
    "available": "ray_node_mem_available",
}


def thresholds() -> Limits:
    """Read the same thresholds for event computation and reporting."""
    values = {}
    for name, default in asdict(Limits()).items():
        value = conf.getint("ai_diagnosis", f"ray_resource_{name}", fallback=default)
        values[name] = max(1, value) if default else value
    return Limits(**values)


def _filters(dashboard_id):
    return (
        Sample.dashboard_id == dashboard_id,
        Sample.name == "worker",
        Sample.metric_name.in_(tuple(METRICS.values())),
    )


def source_range(*, dashboard_id, session: Session):
    """Identify changes to the append-only dashboard samples, including late arrivals."""
    return session.execute(
        select(
            func.min(Sample.sampled_at),
            func.max(Sample.sampled_at),
            func.count(),
            func.max(Sample.created_at),
        ).where(*_filters(dashboard_id))
    ).one()


def _column(key: str):
    # Legacy Ray samples omit units. As in RayDashboard.tsx, memory defaults to bytes.
    unit = func.lower(func.trim(func.coalesce(Sample.metric_unit, "")))
    value = Sample.value
    if key == "cpu":
        normalized = case((unit.in_(("", "%", "percent", "percentage")), value))
    elif key == "cores":
        normalized = case((unit.in_(("", "core", "cores", "cpu", "count")), value))
    else:
        normalized = case(
            (unit.in_(("", "byte", "bytes", "b")), value),
            (unit.in_(("mb", "mib")), value * 1024**2),
            (unit.in_(("gb", "gib")), value * 1024**3),
        )
    return func.max(case((Sample.metric_name == METRICS[key], normalized))).label(key)


def _observations(dashboard_id, end):
    worker = func.coalesce(
        *(func.nullif(field, "") for field in (Sample.pod_name, Sample.pod_id, Sample.pod_ip))
    )
    return (
        select(
            worker.label("worker"),
            Sample.sampled_at.label("at"),
            func.count().label("records"),
            *(_column(key) for key in METRICS),
        )
        .where(*_filters(dashboard_id), Sample.sampled_at <= end)
        .group_by(Sample.sampled_at, worker)
        .order_by(Sample.sampled_at, worker)
    )


def _validated(record) -> Record:
    row = dict(record)
    for key in METRICS:
        value = row[key]
        if value is None or not math.isfinite(value) or value < 0 or (key == "cpu" and value > 100):
            row[key] = None
    row["memory_pct"] = None
    if row["total"] and row["used"] is not None:
        row["memory_pct"] = round(100 * row["used"] / row["total"], 4)
    return row


def _accumulate(stats: Statistics, rows) -> None:
    workers: dict[str, Worker] = {}
    gap = timedelta(seconds=stats.limits.gap_seconds)
    for at, records in groupby(rows, key=itemgetter("at")):
        # Every earlier CPU interval has either been confirmed by now or expired.
        stats.overlap.drain(before=at - gap)
        for record in records:
            row = _validated(record)
            name = row["worker"]
            valid = sum(row[k] is not None for k in METRICS) if name else 0
            stats.unavailable += row["records"] - valid
            if not valid:
                continue
            if name not in workers:
                workers[name] = Worker(name, stats.limits)
            stats.add(workers[name], row)
    for worker in workers.values():
        stats.finish_worker(worker)
    stats.overlap.drain()


def aggregate(*, dashboard_id, source, limits: Limits, session: Session) -> Statistics | None:
    """Pivot metrics at their exact timestamps in SQL, streaming only narrow rows."""
    start, end, count, _ = source
    if not count:
        return None
    batch = conf.getint("ai_diagnosis", "ray_resource_analysis_max_samples", fallback=500)
    statement = _observations(dashboard_id, end).execution_options(yield_per=max(1, min(4096, batch)))
    stats = Statistics(start, end, limits)
    result = session.execute(statement)
    try:
        _accumulate(stats, result.mappings())
    finally:
        result.close()
    return stats
