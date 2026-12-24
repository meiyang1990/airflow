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

"""Select representative evidence and enforce the resource-analysis input budget."""

from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any

from airflow.api_fastapi.core_api.services.public.ray_resource_stats import Record, Statistics
from airflow.configuration import conf

SCHEMA_VERSION = "7"


class ResourceBudgetError(ValueError):
    """The required evidence and prompt cannot fit the configured input allowance."""


def input_budget() -> int:
    """Reserve generation space independently of the evidence budget."""
    requested = conf.getint("ai_diagnosis", "ray_resource_input_tokens", fallback=100_000)
    context = conf.getint("ai_diagnosis", "ray_resource_context_tokens", fallback=104_096)
    reserve = conf.getint("ai_diagnosis", "ray_resource_output_reserve", fallback=4096)
    return min(requested, context - max(1, reserve))


def encoded(value: Any) -> str:
    """Produce deterministic compact JSON for the cache and the model."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False)


def request_cost(messages: list[dict[str, str]]) -> int:
    """Conservative UTF-8 byte bound for byte-level tokenizers, plus chat framing."""
    envelope = {"messages": messages, "parameters": {"temperature": 0.2}}
    return len(encoded(envelope).encode("utf-8")) + 256


def _ranked(workers: list[Record]) -> list[Record]:
    if len(workers) <= 10:
        return workers
    chosen = {}
    for metric, field in (("memory_pct", "max"), ("cpu", "p99"), ("used", "max"), ("cpu", "mean")):
        ordered = sorted((w for w in workers if metric in w), key=lambda w: w[metric][field])
        if ordered:
            for worker in (ordered[-1], ordered[0], ordered[len(ordered) // 2]):
                chosen[worker["worker"]] = worker
    return list(chosen.values())[: 6 if len(workers) > 50 else 10]


def _specs(stats: Statistics) -> Record:
    groups = []
    for (cores, total), count in stats.groups.most_common(8):
        members = [
            w
            for w in stats.workers
            if (w.get("cores", {}).get("max"), w.get("total", {}).get("max")) == (cores, total)
        ]
        cpu = [w["cpu"]["mean"] for w in members if "cpu" in w]
        memory = [w["used"]["max"] for w in members if "used" in w]
        groups.append(
            dict(
                cores=cores,
                total=total,
                workers=count,
                cpu_mean_range=[min(cpu), max(cpu)] if cpu else None,
                used_peak=max(memory, default=None),
            )
        )
    return dict(peak_spec_groups=groups, other_groups=len(stats.groups) - len(groups))


def _cluster(stats: Statistics) -> Record:
    events = stats.events
    totals = {kind: [n, round(events.seconds[kind], 2)] for kind, n in events.counts.items()}
    return dict(
        scope="cluster",
        worker_count=len(stats.workers),
        **stats.usage.summary(),
        peaks=stats.peaks,
        missing_worker_counts=dict(stats.missing),
        limits=asdict(stats.limits),
        event_count_seconds=totals,
        longest_pressure_seconds={
            kind: events.examples[kind][0]["seconds"]
            for kind in ("high_cpu", "pressure")
            if events.examples.get(kind)
        },
        **_specs(stats),
    )


def _windows(stats: Statistics, factor: int) -> Record:
    rows = []
    for i in range(0, stats.size, factor):
        group = stats.windows[i : i + factor]
        workers = sum(w.workers for w in group)
        coverage = sum(w.covered for w in group)
        row: list[float | None] = [i, len(group), round(workers / len(group), 2)]
        for key in ("cpu", "used"):
            metrics = [getattr(w, key) for w in group if getattr(w, key).count]
            n = sum(m.count for m in metrics)
            row.extend(
                [
                    round(sum(m.total for m in metrics) / n, 3) if n else None,
                    max((m.peak for m in metrics), default=None),
                ]
            )
        row.append(round(coverage / (workers * stats.width), 3) if workers and stats.width else None)
        rows.append(row)
    return dict(
        window_seconds=stats.width,
        columns="index,bins,mean_active_workers,cpu_mean,cpu_max,used_mean,used_max,cpu_coverage",
        windows=rows,
    )


def _worker_details(stats: Statistics) -> list[Record]:
    rows = []
    for worker in _ranked(stats.workers):
        row = {"worker": worker["worker"], "paired_cpu_samples": worker["paired_cpu_samples"]}
        for key in ("cores", "total"):
            if key in worker:
                row[key] = [worker[key]["min"], worker[key]["max"]]
        for key in ("cpu", "memory_pct", "used"):
            if key in worker:
                row[key] = [worker[key][field] for field in ("n", "mean", "p95", "p99", "max")]
        if "cpu_below20_pct" in worker:
            row["cpu_below20_pct"] = worker["cpu_below20_pct"]
        rows.append(row)
    return rows


def _examples(stats: Statistics) -> list[Record]:
    by_kind = stats.events.examples
    return [by_kind[kind][i] for i in range(3) for kind in sorted(by_kind) if i < len(by_kind[kind])]


def _base(stats: Statistics | None, count: int) -> Record:
    return dict(
        schema_version=SCHEMA_VERSION,
        source_records=count,
        unavailable_or_duplicate_records=stats.unavailable if stats else 0,
        retained_time_range={
            "start": stats.start.isoformat() if stats else None,
            "end": stats.end.isoformat() if stats else None,
        },
        evidence=[],
    )


def _evidence(rows: list[Record]) -> list[Record]:
    return [dict(id=f"e-{i}", **row) for i, row in enumerate(rows, 1)]


def report(
    stats: Statistics | None, count: int, budget: int, messages, *, submitted: Record | None = None
) -> Record:
    """Keep global peaks and event totals while shedding optional details in priority order."""
    payload = _base(stats, count)
    payload["submitted"] = submitted or {}
    if not stats or not stats.workers:
        return payload
    cluster = _cluster(stats)
    examples = _examples(stats)
    workers = _worker_details(stats)
    for factor in (1, 2, 4, 8, 16, 48):
        trend = _windows(stats, factor)
        payload["evidence"] = _evidence([cluster, trend, *examples, *workers])
        while len(workers) > (1 if factor < 48 else 0) and request_cost(messages(payload)) > budget:
            workers.pop()
            payload["evidence"].pop()
        if request_cost(messages(payload)) <= budget:
            return payload
    while examples and request_cost(messages(payload)) > budget:
        examples.pop()
        payload["evidence"].pop()
    if request_cost(messages(payload)) > budget:
        payload["evidence"] = _evidence([cluster])
    if request_cost(messages(payload)) > budget:
        raise ResourceBudgetError("Ray resource input budget cannot fit the cluster summary")
    return payload
