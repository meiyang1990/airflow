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

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from airflow.api_fastapi.core_api.services.public import task_instance_ai_resource_analysis as service
from airflow.api_fastapi.core_api.services.public.ray_resource_query import METRICS
from airflow.api_fastapi.core_api.services.public.ray_resource_report import (
    ResourceBudgetError,
    input_budget,
    report,
    request_cost,
)
from airflow.api_fastapi.core_api.services.public.ray_resource_stats import Limits, Statistics, Worker
from airflow.models.ray_dashboard import RayDashboardMetricSample, RayDashboardTaskInstance

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def dashboard(session, create_task_instance):
    ti = create_task_instance(task_id="ray_units")
    root = RayDashboardTaskInstance(
        dag_id=ti.dag_id, task_id=ti.task_id, run_id=ti.run_id, map_index=ti.map_index, try_number=1
    )
    session.add(root)
    session.flush()
    return root.id


def _sample(dashboard, key, value, unit=None, seconds=0, worker="worker-1", name="worker"):
    return RayDashboardMetricSample(
        dashboard_id=dashboard,
        name=name,
        pod_ip=worker,
        metric_name=METRICS[key],
        metric_unit=unit,
        value=value,
        sampled_at=START + timedelta(seconds=seconds),
    )


@pytest.mark.db_test
@pytest.mark.parametrize("unit", [None, "", "  "])
def test_historical_worker_samples(dashboard, session, unit):
    values = {"cores": 44, "cpu": 23.5, "available": 3 * 1024**3, "total": 4 * 1024**3, "used": 1024**3}
    samples = [_sample(dashboard, k, v, unit) for k, v in values.items()]
    session.add_all(
        [*samples, _sample(dashboard, "cpu", 100, worker=None), _sample(dashboard, "cpu", 100, name="head")]
    )
    session.flush()
    payload = service.build_ray_resource_analysis_payload(dashboard_id=dashboard, session=session)
    cluster = payload["evidence"][0]
    assert payload["source_records"] == 6
    assert payload["unavailable_or_duplicate_records"] == 1
    assert cluster["missing_worker_counts"] == {}
    assert cluster["memory_pct"]["max"] == 25
    assert cluster["worker_count"] == 1
    assert cluster["peaks"]["cpu"]["worker"] == "worker-1"
    assert {k: cluster[k]["max"] for k in values} == values
    assert all(s.metric_unit == unit for s in samples)


@pytest.mark.db_test
def test_normalization_and_cache_refresh(dashboard, session, monkeypatch):
    samples = [
        _sample(dashboard, "used", 1024, "MiB"),
        _sample(dashboard, "total", 2, "GB"),
        _sample(dashboard, "cpu", 50, "percent"),
        _sample(dashboard, "cores", 8, "cores"),
        _sample(dashboard, "cpu", 90, "unknown", seconds=10),
    ]
    session.add_all(samples)
    session.flush()
    payload = service.build_ray_resource_analysis_payload(dashboard_id=dashboard, session=session)
    assert payload["evidence"][0]["memory_pct"]["mean"] == 50
    assert payload["unavailable_or_duplicate_records"] == 1
    with monkeypatch.context() as patch:
        patch.setattr(service, "aggregate", lambda **kw: pytest.fail("recomputed report"))
        assert service.build_ray_resource_analysis_payload(dashboard_id=dashboard, session=session) == payload
    session.add(_sample(dashboard, "cpu", 99, "%", seconds=5))
    session.flush()
    updated = service.build_ray_resource_analysis_payload(dashboard_id=dashboard, session=session)
    assert updated["evidence"][0]["cpu"]["max"] == 99
    assert updated["retained_time_range"]["end"] == (START + timedelta(seconds=10)).isoformat()


@pytest.mark.db_test
def test_full_range_across_batches(dashboard, session, monkeypatch):
    monkeypatch.setenv("AIRFLOW__AI_DIAGNOSIS__RAY_RESOURCE_ANALYSIS_MAX_SAMPLES", "20")
    session.add_all([_sample(dashboard, "cpu", 100 if i == 0 else 30, seconds=i * 3600) for i in range(721)])
    session.flush()
    data = service.build_ray_resource_analysis_payload(dashboard_id=dashboard, session=session)
    cluster, trend = data["evidence"][:2]
    assert cluster["cpu"]["n"] == 721
    assert cluster["peaks"]["cpu"]["at"] == START.isoformat()
    assert cluster["cpu"]["p99"] == pytest.approx(30, rel=0.01)
    assert cluster["event_count_seconds"]["gap"] == [720, 720 * 3600]
    assert cluster["missing_worker_counts"]["cores"] == 1
    assert len(trend["windows"]) == 48
    assert trend["windows"][0][4] == 100
    assert trend["windows"][-1][4] == 30
    assert request_cost(service._messages(data)) <= 12000


def _add(stats, worker, seconds, cpu, used=10):
    stats.add(
        worker,
        dict(
            at=START + timedelta(seconds=seconds),
            cpu=cpu,
            cores=4,
            used=used,
            total=100,
            available=100 - used,
            memory_pct=used,
        ),
    )


def test_weighted_intervals_exclude_gaps_and_merge_events():
    stats = Statistics(START, START + timedelta(hours=1), Limits(high_seconds=60, idle_seconds=30))
    worker = Worker("one", stats.limits)
    for seconds, cpu in [(0, 2), (30, 5), (60, 98), (120, 99), (180, 95), (3600, 99)]:
        _add(stats, worker, seconds, cpu, 95)
    stats.finish_worker(worker)
    data = report(stats, 30, 12000, service._messages)
    cluster = data["evidence"][0]
    assert cluster["cpu_below20_pct"] == 33.33
    assert cluster["cpu_worker_seconds"] == 180
    assert cluster["event_count_seconds"] == {
        "idle": [1, 30],
        "high_cpu": [1, 120],
        "pressure": [2, 180],
        "gap": [1, 3420],
    }
    assert len({e["id"] for e in data["evidence"]}) == len(data["evidence"])


@pytest.mark.parametrize("count", [2, 20, 100])
def test_many_workers_budget_and_window_events(count):
    stats = Statistics(START, START + timedelta(days=30), Limits())
    for i in range(count):
        worker = Worker(f"worker-{i}", stats.limits)
        for j in range(48):
            _add(stats, worker, j * 54000, 95 if i == 0 else 5, j + 1)
        stats.finish_worker(worker)
    stats.overlap.drain()
    data = report(stats, count * 48 * 5, 12000, service._messages)
    cluster = data["evidence"][0]
    assert cluster["worker_count"] == count
    assert any(e.get("worker") == "worker-0" and "cpu" in e for e in data["evidence"])
    assert "window_cpu_spread" not in cluster["event_count_seconds"]
    assert "rising_window_means" not in cluster["event_count_seconds"]
    assert cluster["peaks"]["cpu"]["worker"] == "worker-0"
    assert cluster["peak_spec_groups"][0]["workers"] == count
    assert request_cost(service._messages(data)) <= 12000
    smaller = report(stats, count * 48 * 5, 6000, service._messages)
    assert smaller["evidence"][0] == cluster
    assert request_cost(service._messages(smaller)) <= 6000
    assert len(stats.workers) == count
    with pytest.raises(ResourceBudgetError):
        report(stats, 100, 100, service._messages)


def test_tiny_context_blocks_proxy(monkeypatch):
    monkeypatch.setenv("AIRFLOW__AI_DIAGNOSIS__RAY_RESOURCE_CONTEXT_TOKENS", "4200")
    monkeypatch.setattr(service, "get_task_instance_ai_resource_analysis", lambda **kw: None)
    monkeypatch.setattr(service, "_call_llm_proxy", lambda **kw: pytest.fail("over budget"))
    assert input_budget() == 104
    with pytest.raises(service.AIResourceAnalysisResponseError, match="budget"):
        service._analyze_payload({"evidence": []}, {}, "success", session=None)


@pytest.mark.db_test
def test_empty_dashboard(session):
    data = service.build_ray_resource_analysis_payload(dashboard_id=uuid4(), session=session)
    assert data["evidence"] == []
    assert data["retained_time_range"] == {"start": None, "end": None}


@pytest.mark.db_test
def test_worker_identity_and_incomplete_pairs(session, dashboard):
    first = _sample(dashboard, "used", 100, worker="ip")
    first.pod_id = "pod-id"
    first.pod_name = "pod-name"
    second = _sample(dashboard, "total", 200, worker="ip", seconds=10)
    second.pod_id = "pod-id"
    session.add_all([first, second])
    session.flush()
    payload = service.build_ray_resource_analysis_payload(dashboard_id=dashboard, session=session)
    cluster = payload["evidence"][0]
    assert cluster["worker_count"] == 2
    assert cluster["peaks"]["used"]["worker"] == "pod-name"
    assert {item["worker"] for item in payload["evidence"] if "worker" in item} == {"pod-id", "pod-name"}
    assert "memory_pct" not in cluster


def test_configurable_gap(monkeypatch):
    monkeypatch.setenv("AIRFLOW__AI_DIAGNOSIS__RAY_RESOURCE_GAP_SECONDS", "30")
    stats = Statistics(START, START + timedelta(seconds=31), service.thresholds())
    worker = Worker("one", stats.limits)
    _add(stats, worker, 0, 1)
    _add(stats, worker, 31, 2)
    stats.finish_worker(worker)
    assert stats.events.seconds["gap"] == 31
    assert "cpu_below20_pct" not in stats.usage.summary()


def test_default_budget_and_smaller_model(monkeypatch):
    assert input_budget() == 100_000
    monkeypatch.setenv("AIRFLOW__AI_DIAGNOSIS__RAY_RESOURCE_CONTEXT_TOKENS", "16384")
    assert input_budget() == 16_384 - 4096
    monkeypatch.setenv("AIRFLOW__AI_DIAGNOSIS__RAY_RESOURCE_INPUT_TOKENS", "8000")
    assert input_budget() == 8000


@pytest.mark.parametrize(
    ("second_start", "second_end", "seconds"),
    [(35, 59, 0), (20, 50, 0), (10, 50, 10), (0, 20, 20)],
)
def test_spread_counts_only_concurrent_seconds(second_start, second_end, seconds):
    stats = Statistics(START, START + timedelta(hours=1), Limits())
    for name, start, end, cpu in [("A", 0, 20, 99), ("B", second_start, second_end, 0)]:
        worker = Worker(name, stats.limits)
        _add(stats, worker, start, cpu)
        _add(stats, worker, end, cpu)
        stats.finish_worker(worker)
    stats.overlap.drain()
    assert stats.events.seconds["window_cpu_spread"] == seconds
    assert stats.events.counts["window_cpu_spread"] == int(seconds > 0)


def test_spread_ignores_load_outside_overlap():
    stats = Statistics(START, START + timedelta(hours=1), Limits())
    for name, samples in [("A", [(0, 100), (40, 0), (50, 0)]), ("B", [(40, 0), (50, 0)])]:
        worker = Worker(name, stats.limits)
        for at, cpu in samples:
            _add(stats, worker, at, cpu)
        stats.finish_worker(worker)
    stats.overlap.drain()
    assert "window_cpu_spread" not in stats.events.counts


@pytest.mark.parametrize(("gap", "expected"), [(False, 1), (True, 0)])
def test_memory_growth_requires_continuous_coverage(gap, expected):
    stats = Statistics(START, START + timedelta(minutes=6), Limits(gap_seconds=30))
    worker = Worker("one", stats.limits)
    for at in range(0, 361, 15):
        if gap and 165 < at < 210:
            continue
        _add(stats, worker, at, 25, at / 10)
    stats.finish_worker(worker)
    assert stats.events.counts["rising_window_means"] == expected
    assert stats.events.seconds["rising_window_means"] == 360 * expected


@pytest.mark.db_test
def test_interleaved_cpu_and_memory_samples(dashboard, session):
    for at in range(0, 601, 30):
        session.add(_sample(dashboard, "used", 95, seconds=at))
        session.add(_sample(dashboard, "total", 100, seconds=at))
        if at % 60 == 0:
            session.add(_sample(dashboard, "cpu", 95, seconds=at))
    session.flush()
    data = service.build_ray_resource_analysis_payload(dashboard_id=dashboard, session=session)
    cluster, trend = data["evidence"][:2]
    assert cluster["cpu_worker_seconds"] == 600
    assert cluster["event_count_seconds"]["high_cpu"] == [1, 600]
    assert cluster["event_count_seconds"]["pressure"] == [1, 600]
    assert all(window[-1] == 1 for window in trend["windows"])


def test_missing_cpu_cannot_bridge_a_gap_or_interrupt_memory():
    stats = Statistics(START, START + timedelta(seconds=300), Limits(high_seconds=60))
    worker = Worker("one", stats.limits)
    for at in range(0, 301, 60):
        _add(stats, worker, at, None if at in (120, 180) else 95, 95)
    stats.finish_worker(worker)
    assert stats.usage.observed == 120
    assert stats.events.counts["high_cpu"] == 2
    assert stats.events.seconds["high_cpu"] == 120
    assert stats.events.seconds["pressure"] == 300


@pytest.mark.db_test
def test_overlap_survives_batch_boundaries_without_counting_gaps(dashboard, session, monkeypatch):
    monkeypatch.setenv("AIRFLOW__AI_DIAGNOSIS__RAY_RESOURCE_ANALYSIS_MAX_SAMPLES", "1")
    for name, cpu, times in [
        ("A", 95, [0, 60, 120, 180, 240, 300, 360, 420, 480]),
        ("B", 5, [30, 90, 150, 330, 390, 450]),
    ]:
        session.add_all([_sample(dashboard, "cpu", cpu, seconds=t, worker=name) for t in times])
    session.flush()
    data = service.build_ray_resource_analysis_payload(dashboard_id=dashboard, session=session)
    assert data["evidence"][0]["event_count_seconds"]["window_cpu_spread"] == [2, 240]


@pytest.mark.parametrize(("start", "seconds"), [(12, 228), (13, 0)])
def test_memory_growth_minimum_coverage(start, seconds):
    stats = Statistics(START, START + timedelta(seconds=240), Limits())
    worker = Worker("one", stats.limits)
    for at in [start, 60, 120, 180, 240]:
        _add(stats, worker, at, 10, at / 10)
    stats.finish_worker(worker)
    assert stats.events.seconds["rising_window_means"] == seconds


def test_cpu_only_updates_leave_memory_pressure_intact():
    stats = Statistics(START, START + timedelta(seconds=180), Limits())
    worker = Worker("one", stats.limits)
    for at in range(0, 181, 30):
        used = 95 if at % 60 == 0 else None
        stats.add(
            worker,
            dict(
                at=START + timedelta(seconds=at),
                cpu=10,
                cores=4,
                used=used,
                total=None if used is None else 100,
                available=None,
                memory_pct=used,
            ),
        )
    stats.finish_worker(worker)
    assert stats.events.counts["pressure"] == 1
    assert stats.events.seconds["pressure"] == 180
