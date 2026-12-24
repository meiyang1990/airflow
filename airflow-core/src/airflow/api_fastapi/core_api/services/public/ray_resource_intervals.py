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

"""Time alignment for worker metrics with independently sampled CPU and memory."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from heapq import heappop, heappush

RecordEvent = Callable[[str, str, datetime, datetime, float], None]
MIN_MEMORY_COVERAGE = 0.8


@dataclass
class MemoryWindow:
    """Time-weighted usage within a single uninterrupted stretch of monitoring."""

    start: datetime
    end: datetime
    integral: float = 0
    interrupted: bool = False

    def add(self, start: datetime, end: datetime, value: float) -> None:
        if self.end != start:
            self.interrupted = True
        self.end = end
        self.integral += value * (end - start).total_seconds()

    def mean(self, width: float) -> float | None:
        duration = (self.end - self.start).total_seconds()
        if self.interrupted or duration <= 0 or duration < width * MIN_MEMORY_COVERAGE:
            return None
        return self.integral / duration


@dataclass
class MemoryTrend:
    """Consecutive well-covered windows; discontinuities split the trend."""

    windows: dict[int, MemoryWindow] = field(default_factory=dict)

    def add(self, index: int, start: datetime, end: datetime, value: float) -> None:
        if index not in self.windows:
            self.windows[index] = MemoryWindow(start, start)
        self.windows[index].add(start, end, value)

    def record(self, worker: str, width: float, emit: RecordEvent) -> None:
        run: list[tuple[MemoryWindow, float]] = []
        for window in self.windows.values():
            mean = window.mean(width)
            if run and (mean is None or run[-1][0].end != window.start or mean <= run[-1][1]):
                self._emit(run, worker, emit)
                run = []
            if mean is not None:
                run.append((window, mean))
        self._emit(run, worker, emit)

    @staticmethod
    def _emit(run: list[tuple[MemoryWindow, float]], worker: str, emit: RecordEvent) -> None:
        if len(run) >= 4:
            first, low = run[0]
            last, high = run[-1]
            emit("rising_window_means", worker, first.start, last.end, high - low)


@dataclass
class _CpuMean:
    since: datetime
    value: float
    integral: float = 0

    def advance(self, at: datetime) -> None:
        self.integral += self.value * (at - self.since).total_seconds()
        self.since = at


class CpuOverlap:
    """Compare time-weighted CPU means only while the same workers are observed together."""

    def __init__(self, boundaries: list[datetime], threshold: int, emit: RecordEvent):
        self.boundaries = boundaries
        self.threshold = threshold
        self.emit = emit
        self.index = 1
        self.start = boundaries[0]
        self.active: dict[str, _CpuMean] = {}
        self.pending: dict[datetime, dict[str, float | None]] = {}
        self.times: list[datetime] = []
        self.event_start: datetime | None = None
        self.peak = 0.0

    def add(self, name: str, start: datetime, end: datetime, value: float) -> None:
        # At a shared endpoint the next confirmed interval replaces the previous one.
        for at in (start, end):
            if at not in self.pending:
                self.pending[at] = {}
                heappush(self.times, at)
        self.pending[start][name] = value
        self.pending[end][name] = None

    def drain(self, before: datetime | None = None) -> None:
        """With time-ordered input, no new valid interval can start before now minus the gap limit."""
        while self.times and (before is None or self.times[0] < before):
            at = heappop(self.times)
            while self.index < len(self.boundaries) and self.boundaries[self.index] <= at:
                self._split(self.boundaries[self.index])
                self.index += 1
            self._change(at, self.pending.pop(at))
        if before is None:
            self._close(self.start)

    def _change(self, at: datetime, changes: dict[str, float | None]) -> None:
        if any(value is None or name not in self.active for name, value in changes.items()):
            self._split(at)
        for name, value in changes.items():
            if value is None:
                del self.active[name]
            elif name in self.active:
                current = self.active[name]
                current.advance(at)
                current.value = value
            else:
                self.active[name] = _CpuMean(at, value)

    def _split(self, at: datetime) -> None:
        seconds = (at - self.start).total_seconds()
        if seconds <= 0:
            return
        totals = []
        for current in self.active.values():
            current.advance(at)
            totals.append(current.integral)
            current.integral = 0
        spread = (max(totals) - min(totals)) / seconds if len(totals) > 1 else 0.0
        if spread > self.threshold:
            self.event_start = self.event_start or self.start
            self.peak = max(self.peak, spread)
        else:
            self._close(self.start)
        self.start = at

    def _close(self, at: datetime) -> None:
        if self.event_start is not None:
            self.emit("window_cpu_spread", "cluster", self.event_start, at, self.peak)
            self.event_start = None
            self.peak = 0.0
