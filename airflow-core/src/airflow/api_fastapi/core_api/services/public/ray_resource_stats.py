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

"""Streaming statistics over worker observations. Never retain a raw time series."""

from __future__ import annotations

import math
from bisect import bisect_right
from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from airflow.api_fastapi.core_api.services.public.ray_resource_intervals import CpuOverlap, MemoryTrend

Record = dict[str, Any]


@dataclass(frozen=True)
class Limits:
    """Thresholds for gaps and sustained usage events."""

    gap_seconds: int = 120
    high_cpu: int = 90
    high_seconds: int = 600
    idle_cpu: int = 10
    idle_seconds: int = 1800
    memory_pressure: int = 90
    imbalance: int = 40
    max_worker_cpu_millis: int = 0
    max_worker_memory_mib: int = 0


@dataclass
class Metric:
    """Sample moments with optional bounded logarithmic histogram."""

    total: float = 0
    count: int = 0
    peak: float = 0
    minimum: float = math.inf
    bins: Counter[int] = field(default_factory=Counter)

    def add(self, value: float | None, *, distribution: bool = False) -> None:
        if value is None:
            return
        self.total += value
        self.count += 1
        self.minimum = min(self.minimum, value)
        self.peak = max(self.peak, value)
        if distribution:
            # Logarithmic buckets with at most 1% relative error for positive samples.
            self.bins[math.floor(math.log(value, 1.01)) if value else -100000] += 1

    def percentile(self, fraction: float) -> float:
        rank = math.ceil(self.count * fraction)
        for key, count in sorted(self.bins.items()):
            rank -= count
            if rank <= 0:
                return 0 if key == -100000 else max(self.minimum, min(self.peak, 1.01**key))
        raise ValueError("Missing Ray metric distribution")

    def mean(self) -> float | None:
        return round(self.total / self.count, 3) if self.count else None

    def summary(self) -> Record:
        if not self.count:
            return {}
        result = {"n": self.count, "mean": self.mean(), "min": self.minimum, "max": self.peak}
        if self.bins:
            result.update(p95=round(self.percentile(0.95), 3), p99=round(self.percentile(0.99), 3))
        return result


@dataclass
class Usage:
    """Worker or cluster usage over observed samples and contiguous CPU intervals."""

    metrics: dict[str, Metric] = field(default_factory=lambda: defaultdict(Metric))
    paired_cpu_samples: int = 0
    observed: float = 0
    low: float = 0

    def add(self, row: Record, elapsed: float, previous_cpu: float | None) -> None:
        for key in ("cores", "cpu", "total", "used", "available", "memory_pct"):
            self.metrics[key].add(row[key], distribution=key in ("cpu", "used", "memory_pct"))
        if row["cpu"] is not None and row["cores"] is not None and row["cores"] > 0:
            self.paired_cpu_samples += 1
        if previous_cpu is not None and row["cpu"] is not None:
            self.observed += elapsed
            if previous_cpu < 20:
                self.low += elapsed

    def summary(self) -> Record:
        data: Record = {k: m.summary() for k, m in self.metrics.items() if m.count}
        data["paired_cpu_samples"] = self.paired_cpu_samples
        if self.observed:
            data.update(
                cpu_worker_seconds=round(self.observed, 2),
                cpu_below20_pct=round(100 * self.low / self.observed, 2),
            )
        return data


@dataclass
class Events:
    """Exact totals and three examples per event type."""

    counts: Counter[str] = field(default_factory=Counter)
    seconds: dict[str, float] = field(default_factory=lambda: defaultdict(float))
    examples: dict[str, list[Record]] = field(default_factory=lambda: defaultdict(list))

    def record(self, kind: str, worker: str, start: datetime, end: datetime, peak: float) -> None:
        seconds = (end - start).total_seconds()
        self.counts[kind] += 1
        self.seconds[kind] += seconds
        rows = self.examples[kind]
        rows.append(
            dict(event=kind, worker=worker, start=start.isoformat(), seconds=round(seconds, 2), extreme=peak)
        )
        rows.sort(
            key=lambda e: (e["seconds"], -e["extreme"] if kind == "idle" else e["extreme"]), reverse=True
        )
        del rows[3:]


@dataclass
class Worker:
    """State for one time-ordered worker stream."""

    name: str
    limits: Limits
    usage: Usage = field(default_factory=Usage)
    previous: datetime | None = None
    cpu: float | None = None
    active: dict[str, tuple[datetime, float]] = field(default_factory=dict)
    cpu_at: datetime | None = None
    pressure_at: datetime | None = None
    used_at: datetime | None = None
    used: float | None = None
    windows: set[int] = field(default_factory=set)
    trend: MemoryTrend = field(default_factory=MemoryTrend)

    def close(self, kind: str, events: Events) -> None:
        end = self.pressure_at if kind == "pressure" else self.cpu_at
        if kind not in self.active or end is None:
            return
        start, peak = self.active.pop(kind)
        minimum = {"high_cpu": self.limits.high_seconds, "idle": self.limits.idle_seconds}.get(kind, 0)
        if (end - start).total_seconds() >= minimum:
            events.record(kind, self.name, start, end, peak)

    def signal(self, kind: str, at: datetime, value: float | None, events: Events) -> None:
        previous = self.pressure_at if kind == "pressure" else self.cpu_at
        if previous and (at - previous).total_seconds() > self.limits.gap_seconds:
            self.close(kind, events)
        if value is None:
            self.close(kind, events)
            return
        start, extreme = self.active.get(kind, (at, value))
        self.active[kind] = (start, (min if kind == "idle" else max)(value, extreme))

    def observe(self, row: Record, window: int, events: Events) -> None:
        at, cpu, mem = row["at"], row["cpu"], row["memory_pct"]
        if self.previous:
            elapsed = (at - self.previous).total_seconds()
            if elapsed > self.limits.gap_seconds:
                events.record("gap", self.name, self.previous, at, elapsed)
        if cpu is not None:
            self.signal("high_cpu", at, cpu if cpu > self.limits.high_cpu else None, events)
            self.signal("idle", at, cpu if cpu < self.limits.idle_cpu else None, events)
            self.cpu_at, self.cpu = at, cpu
        if mem is not None:
            self.signal("pressure", at, mem if mem > self.limits.memory_pressure else None, events)
            self.pressure_at = at
        if row["used"] is not None:
            self.used_at, self.used = at, row["used"]
        self.previous = at
        self.windows.add(window)


@dataclass
class Window:
    """Cluster activity in one fixed interval."""

    cpu: Metric = field(default_factory=Metric)
    used: Metric = field(default_factory=Metric)
    workers: int = 0
    covered: float = 0


class Statistics:
    """Full-range aggregates shared across workers."""

    def __init__(self, start: datetime, end: datetime, limits: Limits):
        self.start, self.end, self.limits = start, end, limits
        span = (end - start).total_seconds()
        self.size = min(48, max(1, math.ceil(span / 60)))
        self.width = span / self.size
        self.windows = [Window() for _ in range(self.size)]
        self.usage = Usage()
        self.events = Events()
        self.boundaries = [start + (end - start) * i / self.size for i in range(self.size + 1)]
        self.overlap = CpuOverlap(self.boundaries, limits.imbalance, self.events.record)
        self.unavailable = 0
        self.workers: list[Record] = []
        self.missing: Counter[str] = Counter()
        self.groups: Counter[tuple] = Counter()
        self.peaks: dict[str, Record] = {}

    def index(self, at: datetime) -> int:
        return min(self.size - 1, bisect_right(self.boundaries, at) - 1)

    def add(self, worker: Worker, row: Record) -> None:
        at = row["at"]
        index = self.index(at)
        elapsed = self.cpu_interval(worker, at) if row["cpu"] is not None else 0.0
        if row["used"] is not None and worker.used_at is not None and worker.used is not None:
            for i, start, end in self.intervals(worker.used_at, at):
                worker.trend.add(i, start, end, worker.used)
        self.usage.add(row, elapsed, worker.cpu)
        worker.usage.add(row, elapsed, worker.cpu)
        worker.observe(row, index, self.events)
        self.windows[index].cpu.add(row["cpu"])
        self.windows[index].used.add(row["used"])
        for key in ("cpu", "used", "memory_pct"):
            if row[key] is not None and row[key] > self.peaks.get(key, {}).get("value", -1):
                self.peaks[key] = dict(worker=worker.name, at=at.isoformat(), value=row[key])

    def intervals(self, start: datetime, end: datetime) -> Iterator[tuple[int, datetime, datetime]]:
        if not 0 < (end - start).total_seconds() <= self.limits.gap_seconds:
            return
        for i in range(self.index(start), self.index(end) + 1):
            left, right = max(start, self.boundaries[i]), min(end, self.boundaries[i + 1])
            if left < right:
                yield i, left, right

    def cpu_interval(self, worker: Worker, at: datetime) -> float:
        if worker.cpu_at is None or worker.cpu is None:
            return 0.0
        elapsed = (at - worker.cpu_at).total_seconds()
        if not 0 < elapsed <= self.limits.gap_seconds:
            return 0.0
        self.overlap.add(worker.name, worker.cpu_at, at, worker.cpu)
        for i, left, right in self.intervals(worker.cpu_at, at):
            self.windows[i].covered += (right - left).total_seconds()
            worker.windows.add(i)
        return elapsed

    def finish_worker(self, worker: Worker) -> None:
        for kind in list(worker.active):
            worker.close(kind, self.events)
        for index in worker.windows:
            self.windows[index].workers += 1
        worker.trend.record(worker.name, self.width, self.events.record)
        metrics = worker.usage.metrics
        for key in ("cpu", "cores", "used", "total", "memory_pct"):
            if not metrics[key].count:
                self.missing[key] += 1
        spec = tuple(metrics[k].peak if metrics[k].count else None for k in ("cores", "total"))
        self.groups[spec] += 1
        self.workers.append({"worker": worker.name, **worker.usage.summary()})
