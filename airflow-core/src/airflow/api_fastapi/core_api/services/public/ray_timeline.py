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

"""Bound Ray Dashboard reads without changing the stored samples."""

from __future__ import annotations

import math
import re
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from itertools import chain, groupby
from statistics import median_low
from uuid import UUID

from sqlalchemy import JSON, Double, and_, case, func, literal, or_, select, type_coerce
from sqlalchemy.dialects.postgresql import array
from sqlalchemy.orm import Session
from sqlalchemy.sql.selectable import Select

from airflow.api_fastapi.core_api.datamodels.ray_dashboard import RayMetricPoint, RayMetricTimeline
from airflow.models.ray_dashboard import RayDashboardMetricSample as Sample
from airflow.serialization.enums import Encoding

MAX_PODS = 50
NODE_COUNTS = ("ray_cluster_active_nodes", "ray_cluster_pending_nodes")
FIELDS = ("metric_name", "metric_unit", "pod_ip", "name")
Key = tuple[str, str | None, str | None, str | None]


def _pod_key():
    # Match the historical Pod selector when pod_ip was not materialized.
    labels = type_coerce(Sample.labels, JSON)
    return func.coalesce(
        Sample.pod_ip,
        *(
            labels[(Encoding.VAR.value, key)].as_string()
            for key in ("pod_ip", "podIP", "pod", "instance", "node", "NodeID")
        ),
    )


def _actor_buckets(query: Select, seconds: int, alive: bool, *, session: Session) -> Select:
    """Choose one sample per Pod and bucket, then sum only for the alive count."""
    c = query.subquery().c
    dialect = session.get_bind().dialect.name
    epoch = func.unix_timestamp(c.sampled_at) if dialect == "mysql" else func.extract("epoch", c.sampled_at)
    bucket = func.floor(epoch / seconds)
    order = [c.sampled_at.desc(), c.created_at.desc() if alive else c.id.desc()]
    columns = [c.pod_ip, c.metric_unit, c.value, c.sampled_at, bucket.label("bucket")]
    if dialect == "postgresql":
        latest = select(*columns).distinct(c.pod_ip, bucket).order_by(c.pod_ip, bucket, *order).subquery()
    else:
        ranked = select(
            *columns, func.row_number().over(partition_by=(c.pod_ip, bucket), order_by=order).label("recency")
        ).subquery()
        latest = select(ranked).where(ranked.c.recency == 1).subquery()
    c = latest.c
    if alive:
        return select(c.bucket, literal(None).label("pod_ip"), func.sum(c.value).label("value")).group_by(
            c.bucket
        )
    return select(c.bucket, c.pod_ip, c.value, c.metric_unit, c.sampled_at)


def _pod_peak(metric: str, unit: str | None, value: float) -> float:
    """Rank the same rounded GB values displayed by the Pod selector."""
    if metric not in ("ray_node_mem_used", "ray_node_disk_usage"):
        return value
    unit = unit.strip().lower() if unit is not None else "bytes"
    if unit in ("b", "byte", "bytes"):
        value /= 1024**3
    elif unit in ("mb", "mib"):
        value /= 1024
    return math.floor(value * 100 + 0.5) / 100


def _mark_breaks(
    samples: list[RayMetricPoint], intervals: list[float], jumps: list[tuple[datetime, float]]
) -> None:
    # Historical collectors do not store their cadence. Infer a missed cycle only
    # from positive intervals between original observations, never plotted distances.
    if not intervals:
        return
    cadence = median_low(intervals)
    gaps = iter(sorted(when for when, delta in jumps if delta >= 2 * cadence))
    gap = next(gaps, None)
    for point in samples:
        while gap is not None and gap <= point.sampled_at:
            point.break_before = True
            gap = next(gaps, None)


def _reduce_ordered(
    key: Key, rows: Iterable[tuple[datetime, float]], size: int, budget: int
) -> list[RayMetricPoint]:
    """Stream ordered rows. Store only extrema and gap candidates for each tile."""
    tiles = max(1, (budget - 2) // 2)
    width = 1 if size <= budget else math.ceil(size / tiles)
    observed = []
    jumps = []
    points = []
    previous = None
    low = high = last = None
    jump = (0.0, None)
    for index, (at, value) in enumerate(rows):
        if previous is not None and at > previous:
            delta = (at - previous).total_seconds()
            if len(observed) < budget or index % width == 0:
                observed.append(delta)
            if delta > jump[0]:
                jump = (delta, at)
        previous = at
        last = (at, value)
        if index == 0:
            points.append(last)
        if low is None or value < low[1]:
            low = last
        if high is None or value >= high[1]:
            high = last
        if (index + 1) % width == 0 or index == size - 1:
            if jump[1] is not None:
                jumps.append((jump[1], jump[0]))
            for point in sorted([low, high]):
                if point != points[-1]:
                    points.append(point)
            low = high = None
            jump = (0.0, None)
    if last is not None and last != points[-1]:
        points.append(last)
    result = [
        RayMetricPoint(
            metric_name=key[0], metric_unit=key[1], pod_ip=key[2], name=key[3], sampled_at=at, value=value
        )
        for at, value in points
    ]
    _mark_breaks(result, observed, jumps)
    return result


def _postgres_extrema(
    query: Select, budget: int, start: datetime, end: datetime, *, session: Session
) -> list[RayMetricPoint]:
    """Keep actual timestamps and values, including the endpoints of every series."""
    c = query.subquery().c
    keys = [c[field] for field in FIELDS]
    seconds = func.extract("epoch", c.sampled_at - start).cast(Double)
    ordering = dict(partition_by=keys, order_by=c.sampled_at)
    previous = func.lag(seconds).over(**ordering)
    ordered = select(
        *keys,
        c.value,
        seconds.label("elapsed"),
        (seconds - previous).label("gap"),
        func.row_number().over(**ordering).label("position"),
    ).subquery()
    c = ordered.c
    tiles = (budget - 2) // 2
    bucket = func.least(
        tiles - 1, func.floor(c.elapsed * tiles / max((end - start).total_seconds(), 0.000001))
    )
    return _postgres_tiles(ordered, bucket, start, session=session)


def _postgres_tiles(
    ordered, bucket, start: datetime, *, session: Session, actor_info: dict | None = None
) -> list[RayMetricPoint]:
    c = ordered.c
    keys = [c[field] for field in FIELDS]
    metadata = [c.series_count, c.size, c.budget, c.ordinal] if actor_info is not None else []
    # Lexicographic array comparisons keep the timestamp paired with each value.
    by_value = array([c.value, c.elapsed])
    by_time = array([c.elapsed, c.value])
    gap = array([func.coalesce(c.gap, 0.0), c.elapsed])
    stmt = select(
        *keys,
        func.min(by_value),
        func.max(by_value),
        func.min(by_time),
        func.max(by_time),
        func.max(gap),
        # A bounded sample of original intervals avoids a second ordered-set
        # sort. Keep one later positive interval per tile for long attempts.
        func.array_agg(c.gap).filter((c.position <= 65) & (c.gap > 0)),
        func.max(array([c.elapsed, c.gap])).filter((c.position > 65) & (c.gap > 0)),
        *metadata,
    ).group_by(*keys, bucket, *metadata)
    groups = defaultdict(list)
    for row in session.execute(stmt):
        if actor_info is not None:
            actor_info[row.pod_ip] = row[-4:]
        groups[row[:4]].append(row[4:11])
    samples = []
    for key, rows in groups.items():
        first = min(row[2] for row in rows)
        last = max(row[3] for row in rows)
        values = {(first[0], first[1]), (last[0], last[1])}
        intervals = []
        jumps = []
        for low, high, _, _, largest, initial, recent in rows:
            values.update(((low[1], low[0]), (high[1], high[0])))
            intervals.extend(initial or [])
            if recent:
                intervals.append(recent[1])
            jumps.append((start + timedelta(seconds=largest[1]), largest[0]))
        series = [
            RayMetricPoint(
                metric_name=key[0],
                metric_unit=key[1],
                pod_ip=key[2],
                name=key[3],
                sampled_at=start + timedelta(seconds=elapsed),
                value=value,
            )
            for elapsed, value in sorted(values)
        ]
        _mark_breaks(series, intervals, jumps)
        samples.extend(series)
    return samples


def _summary(query: Select, *, session: Session) -> list[RayMetricPoint]:
    """Return original card observations independently of the visible series limit."""
    c = query.subquery().c
    names = list(session.scalars(select(c.metric_name).distinct()))
    result = []
    memory_pattern = r"(?:memory|mem)(?:_|$)"
    for pattern, peak in [
        (r"(?:^|_)(?:cpu|cpus)(?:_|$)|cpu_utilization", True),
        (memory_pattern, True),
        (r"object_store|object_spill", False),
        (r"(?:^|_)tasks?(?:_|$)", False),
        (r"throughput|completed_per|tasks_per", False),
    ]:
        matched = [name for name in names if re.search(pattern, name.lower())]
        if pattern == memory_pattern:
            matched = [name for name in matched if not re.search("object_store|object_spill", name.lower())]
        if not matched:
            continue
        stmt = select(*(c[field] for field in FIELDS), c.sampled_at, c.value).where(
            c.metric_name.in_(matched)
        )
        if peak:
            # Mirror getMetricComparableValue, including memory units.
            unit = func.lower(func.trim(c.metric_unit))
            memory = [
                name
                for name in matched
                if re.search("memory|mem|rss|uss|object_store|object_spill", name.lower())
            ]
            comparable = case(
                (and_(c.metric_name.in_(memory), unit.in_(("mb", "mib"))), c.value * 1024**2),
                (and_(c.metric_name.in_(memory), unit.in_(("gb", "gib"))), c.value * 1024**3),
                else_=c.value,
            )
            stmt = stmt.order_by(comparable.desc(), c.sampled_at)
        else:
            stmt = stmt.order_by(c.sampled_at.desc())
        row = session.execute(stmt.order_by(c.id).limit(1)).mappings().first()
        if row is not None:
            result.append(RayMetricPoint.model_validate(row))
    return result


def _read_actors(
    query: Select, metric: str, seconds: int, alive: bool, max_points: int, *, session: Session
) -> RayMetricTimeline:
    # Each window consumes its predecessor once. No separate probe, count or rerun
    # of the latest-per-bucket calculation, even when the response is sampled.
    c = _actor_buckets(query, seconds, alive, session=session).subquery().c
    postgres = session.get_bind().dialect.name == "postgresql"
    rank = func.row_number().over(partition_by=c.pod_ip, order_by=c.bucket)
    extra = []
    if postgres:
        elapsed = (c.bucket * seconds if alive else func.extract("epoch", c.sampled_at)).cast(Double)
        previous = func.lag(elapsed).over(partition_by=c.pod_ip, order_by=c.bucket)
        extra = [elapsed.label("elapsed"), (elapsed - previous).label("gap"), rank.label("position")]
    ordered = (
        select(
            *c,
            *extra,
            func.count().over(partition_by=c.pod_ip).label("size"),
            func.min(c.bucket).over(partition_by=c.pod_ip).label("first_bucket"),
        )
        .subquery()
        .c
    )
    total = func.sum(case((ordered.bucket == ordered.first_bucket, 1), else_=0)).over()
    stmt = select(*ordered, total.label("series_count"), func.count().over().label("total_size")).order_by(
        ordered.first_bucket, ordered.pod_ip, ordered.bucket
    )
    if postgres:
        # Keep the latest-per-Pod calculation in this single statement. Transfer
        # only selected extrema, even for long-running Actor histories.
        numbered = (
            stmt.add_columns(
                func.dense_rank().over(order_by=[ordered.first_bucket, ordered.pod_ip]).label("ordinal")
            )
            .order_by(None)
            .subquery()
            .c
        )
        capacity = case((numbered.total_size <= max_points, MAX_PODS), else_=min(MAX_PODS, max_points // 4))
        budget = case(
            (numbered.total_size <= max_points, max_points),
            else_=func.floor(max_points / func.least(numbered.series_count, capacity)),
        )
        # Carry metadata through the grouping without querying the buckets again.
        source = (
            select(
                literal(metric).label("metric_name"),
                (literal(None) if alive else numbered.metric_unit).label("metric_unit"),
                numbered.pod_ip,
                literal(None).label("name"),
                numbered.series_count,
                numbered.size,
                budget.label("budget"),
                numbered.ordinal,
                numbered.elapsed,
                numbered.gap,
                numbered.position,
                numbered.value,
            )
            .where(numbered.ordinal <= capacity)
            .subquery()
        )
        fields = source.c
        tiles = func.floor((fields.budget - 2) / 2)
        width = case((fields.size <= fields.budget, 1), else_=func.ceil(fields.size / tiles))
        tile = func.floor((fields.position - 1) / width)
        info: dict[str | None, tuple[int, int, int, int]] = {}
        points = _postgres_tiles(
            source, tile, datetime(1970, 1, 1, tzinfo=timezone.utc), session=session, actor_info=info
        )
        ips = sorted(info, key=lambda ip: info[ip][3])
        return RayMetricTimeline(
            samples=sorted(points, key=lambda point: point.sampled_at),
            pod_ips=[ip for ip in ips if ip is not None],
            sampled=any(size > limit for _, size, limit, _ in info.values()),
            series_limited=any(count > len(info) for count, _, _, _ in info.values()),
        )
    result = []
    ips = []
    limited = sampled = False
    with session.execute(stmt.execution_options(yield_per=2048)) as rows:
        for ip, group in groupby(rows, key=lambda row: row.pod_ip):
            first = next(group)
            count = min(
                MAX_PODS,
                int(first.series_count),
                MAX_PODS if first.total_size <= max_points else max_points // 4,
            )
            limited = first.series_count > count
            if len(ips) >= count:
                break
            if ip is not None:
                ips.append(ip)
            budget = max_points if first.total_size <= max_points else max_points // count
            key = (metric, None if alive else first.metric_unit, ip, None)
            values = (
                (
                    datetime.fromtimestamp(int(row.bucket) * seconds, tz=timezone.utc)
                    if alive
                    else row.sampled_at,
                    row.value,
                )
                for row in chain([first], group)
            )
            result.extend(_reduce_ordered(key, values, first.size, budget))
            sampled |= first.size > budget
    return RayMetricTimeline(
        samples=sorted(result, key=lambda p: p.sampled_at),
        pod_ips=ips,
        sampled=sampled,
        series_limited=limited,
    )


def _filtered(query: Select, keys: list[Key]) -> Select:
    source = query.subquery()
    c = source.c
    return select(source).where(
        or_(
            *(
                and_(
                    *(c[field].is_not_distinct_from(value) for field, value in zip(FIELDS, key, strict=True))
                )
                for key in keys
            )
        )
    )


def read_ray_timeline(
    *,
    session: Session,
    dashboard_id: UUID,
    max_points: int,
    start_date: datetime | None,
    end_date: datetime | None,
    metric_name: str | None = None,
    node_type: str | None = None,
    pod_ip: str | None = None,
    actor_name: str | None = None,
    state: str | None = None,
    bucket_seconds: int = 10,
    alive: bool = False,
    nodes_only: bool = False,
    include_summary: bool = False,
) -> RayMetricTimeline:
    """Budget plotted series independently from the full-attempt summary cards."""
    pod = Sample.pod_ip if alive else literal(None) if nodes_only else _pod_key()
    node = case((Sample.metric_name.in_(NODE_COUNTS) & (Sample.name == "worker"), Sample.name), else_=None)
    query = select(
        Sample.id,
        Sample.sampled_at,
        Sample.metric_name,
        Sample.metric_unit,
        Sample.value,
        pod.label("pod_ip"),
        (node if metric_name is None else literal(None)).label("name"),
        Sample.created_at,
    ).where(Sample.dashboard_id == dashboard_id)
    if metric_name is not None:
        query = query.where(Sample.metric_name == metric_name, pod.is_not(None))
    if nodes_only:
        query = query.where(Sample.metric_name.in_(NODE_COUNTS), Sample.name == "worker")
    if node_type is not None:
        query = query.where(Sample.name == node_type)
    if pod_ip is not None:
        query = query.where(or_(Sample.pod_ip == pod_ip, Sample.pod_ip.is_(None) & (pod == pod_ip)))
    if start_date is not None:
        query = query.where(Sample.sampled_at >= start_date)
    if end_date is not None:
        query = query.where(Sample.sampled_at <= end_date)
    if actor_name is not None and metric_name is not None:
        query = query.where(Sample.actor_name == actor_name, Sample.state == state)
        return _read_actors(query, metric_name, bucket_seconds, alive, max_points, session=session)

    summary = _summary(query, session=session) if include_summary else None
    limited = False
    if metric_name is None and not nodes_only:
        # Preserve the four-metric System metrics panel, with separate Pod curves.
        names = list(
            session.scalars(
                query.with_only_columns(Sample.metric_name)
                .group_by(Sample.metric_name)
                .order_by(func.min(Sample.sampled_at), Sample.metric_name)
                .limit(5)
            )
        )
        limited = len(names) > 4
        query = query.where(Sample.metric_name.in_(names[:4]))
    c = query.subquery().c
    keys = [c[field] for field in FIELDS]
    stats = select(
        *keys,
        func.min(c.sampled_at).label("first_at"),
        func.max(c.sampled_at).label("last_at"),
        func.max(c.value).label("peak"),
        func.count().label("size"),
    ).group_by(*keys)
    if metric_name is None:
        # Give each displayed metric a curve before assigning additional Pods.
        grouped = stats.subquery()
        rank = func.row_number().over(
            partition_by=grouped.c.metric_name,
            order_by=[grouped.c.first_at, grouped.c.metric_unit, grouped.c.pod_ip, grouped.c.name],
        )
        stats = select(grouped).order_by(rank, grouped.c.first_at, grouped.c.metric_name).limit(MAX_PODS + 1)
    series = list(session.execute(stats))
    capacity = MAX_PODS if sum(row.size for row in series) <= max_points else min(MAX_PODS, max_points // 4)
    ips = []
    if metric_name is not None:
        peaks = {}
        for row in sorted(series, key=lambda row: (row.first_at, row.pod_ip)):
            peak = _pod_peak(metric_name, row.metric_unit, row.peak)
            peaks[row.pod_ip] = max(peak, peaks.get(row.pod_ip, peak))
        ips = sorted(peaks, key=peaks.__getitem__, reverse=True)
        priority = {ip: index for index, ip in enumerate(ips)}
        series.sort(key=lambda row: (priority[row.pod_ip], row.first_at))
    if len(series) > capacity:
        limited = True
        series = series[:capacity]
        query = _filtered(query, [row[:4] for row in series])

    remaining = max_points
    budget = max_points
    for index, size in enumerate(sorted(row.size for row in series)):
        budget = remaining // (len(series) - index)
        if size > budget:
            break
        remaining -= size

    samples = []
    dense = [row for row in series if row.size > budget]
    raw = series
    if dense and session.get_bind().dialect.name == "postgresql":
        raw = [row for row in series if row.size <= budget]
        selected = _filtered(query, [row[:4] for row in dense]) if raw else query
        samples.extend(
            _postgres_extrema(
                selected,
                budget,
                min(row.first_at for row in dense),
                max(row.last_at for row in dense),
                session=session,
            )
        )
    if raw:
        selected = query if raw is series else _filtered(query, [row[:4] for row in raw])
        c = selected.subquery().c
        keys = [c[field] for field in FIELDS]
        stmt = select(
            *keys, c.sampled_at, c.value, func.count().over(partition_by=keys).label("size")
        ).order_by(*keys, c.sampled_at, c.id)
        with session.execute(stmt.execution_options(yield_per=2048)) as rows:
            for key, group in groupby(rows, key=lambda row: row[:4]):
                first = next(group)
                values = ((row.sampled_at, row.value) for row in chain([first], group))
                samples.extend(_reduce_ordered(key, values, first.size, budget))
    samples.sort(key=lambda point: point.sampled_at)
    return RayMetricTimeline(
        samples=samples[:max_points],
        pod_ips=ips,
        sampled=bool(dense),
        series_limited=limited,
        summary=summary,
    )
