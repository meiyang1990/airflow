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

import json
from datetime import datetime, timedelta, timezone

import pytest

from airflow.api_fastapi.core_api.services.public import task_instance_ai_resource_analysis as service
from airflow.api_fastapi.core_api.services.public.ray_resource_parameters import submitted_resources
from airflow.api_fastapi.core_api.services.public.ray_resource_sizing import render_advice
from airflow.api_fastapi.core_api.services.public.ray_resource_stats import Statistics, Worker


def _submission(**changes):
    values = dict(
        worker_cpu=44,
        worker_memory="24Gi",
        actor_num_cpus=4,
        actor_memory="1Gi",
        worker_min_replicas=2,
        num_actors=22,
    )
    values.update(changes)
    return submitted_resources(dict(status="captured", submitted=values))


def _cluster(cpu=98, memory=95, duration=600):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    stats = Statistics(start, start + timedelta(seconds=duration), service.thresholds())
    worker = Worker("A", stats.limits)
    total = 24 * 1024**3
    for offset in range(0, duration + 1, 60):
        stats.add(
            worker,
            dict(
                at=start + timedelta(seconds=offset),
                cpu=cpu,
                cores=44,
                total=total,
                used=total * memory / 100,
                available=total * (100 - memory) / 100,
                memory_pct=memory,
            ),
        )
    stats.finish_worker(worker)
    return service.report(stats, 50, 100_000, service._messages)["evidence"][0]


def _item(resource, target, concern="资源不足"):
    return dict(
        resource=resource,
        scope="cluster",
        allocation_concern=concern,
        target=target,
        data_quality="complete",
        confidence="请改为1核",
        evidence_ids=["e-1"],
        recommendation="直接改为1核",
        observation="可下调到1核",
    )


@pytest.mark.parametrize(
    ("resource", "target", "options"),
    [
        ("cpu", "1000000", {"cpu": 5}),
        ("cpu", "1000000", {}),
        ("cpu", "48", {"cpu": 5}),
        ("cpu", "48", {"duration": 540}),
        ("memory", "32Gi", {"memory": 20}),
        ("memory", "32Gi", {"duration": 0}),
        ("memory", "64Gi", {}),
        ("memory", "32G", {}),
    ],
)
def test_rejects_unjustified_expansion(resource, target, options):
    item = _item(resource, target)
    result = render_advice(item, _submission(), _cluster(**options), "建议调高")
    assert "暂不调整" in result
    assert item["data_quality"] == "insufficient"
    assert "1核" not in json.dumps(item, ensure_ascii=False)


@pytest.mark.parametrize(
    ("resource", "target", "key", "limit"),
    [
        ("cpu", "48", "MAX_WORKER_CPU_MILLIS", "47000"),
        ("memory", "32Gi", "MAX_WORKER_MEMORY_MIB", "32000"),
    ],
)
def test_deployment_ceiling_restricts_growth(monkeypatch, resource, target, key, limit):
    monkeypatch.setenv("AIRFLOW__AI_DIAGNOSIS__RAY_RESOURCE_" + key, limit)
    item = _item(resource, target)
    assert "上限" in render_advice(item, _submission(), _cluster(), "建议调高")


@pytest.mark.parametrize(
    "changes",
    [
        {"worker_min_replicas": None},
        {"num_actors": None},
        {"actor_num_cpus": "***"},
        {"worker_min_replicas": 0},
        {"actor_num_cpus": "invalid"},
        {"num_actors": 0},
        {"resources": {"actor": {"num_cpus": 1}}},
    ],
)
def test_unknown_concurrency_blocks_shrinking(changes):
    item = _item("cpu", "32", "资源浪费")
    result = render_advice(item, _submission(**changes), _cluster(cpu=30), "建议调低")
    assert "暂不调整" in result
    assert "Actor" in result


@pytest.mark.parametrize(
    "config",
    [
        {"worker_max_replicas": 2},
        {"resources": {"worker_max_replicas": 2}},
        {"resources": {"worker": {"max_replicas": 2}}},
    ],
)
def test_legacy_replica_count_preserves_concurrency(config):
    values = dict(config, worker_cpu=44, actor_num_cpus=4, num_actors=22)
    submitted = submitted_resources({"status": "captured", "submitted": values})
    assert submitted["worker.min_replicas"]["normalized"] == 2
    item = _item("cpu", "32", "资源浪费")
    assert "Actor" in render_advice(item, submitted, _cluster(cpu=30), "建议调低")


def test_free_text_never_reaches_display():
    content = json.dumps(dict(summary="1核", items=[_item("cpu", "48"), _item("memory", "32Gi")]))
    _, items = service._parse_resource_analysis_content(content, valid_evidence_ids={"e-1"})
    summary = service._apply_sizing_actions(items, [_cluster()], _submission())
    assert "44 → 48" in summary
    assert "24Gi → 32Gi" in summary
    assert "1核" not in json.dumps([summary, items], ensure_ascii=False)
    assert all("target" not in item for item in items)


def test_conflicting_text_removed_on_blocked_actor_target():
    item = _item("cpu", "32", "资源浪费")
    result = render_advice(item, _submission(), _cluster(cpu=30), "建议调低")
    assert "Actor" in result
    assert "1核" not in json.dumps(item, ensure_ascii=False)


def test_single_worker_scope_cannot_support_cluster_advice():
    items = [_item("cpu", "48"), _item("memory", "32Gi")]
    items[0].update(scope="A", evidence_ids=["e-2"])
    evidence = [_cluster(), dict(_cluster(), id="e-2", scope="A", worker="A")]
    with pytest.raises(service.AIResourceAnalysisResponseError):
        service._apply_sizing_actions(items, evidence, _submission())


def test_partial_memory_capture_does_not_imply_no_reservation():
    submitted = _submission(actor_memory="***")
    item = _item("memory", "20Gi", "资源浪费")
    assert submitted["actor.memory"]["status"] == "invalid"
    assert "Actor" in render_advice(item, submitted, _cluster(memory=40), "建议调低")


def test_separate_pressure_events_cannot_be_summed_for_growth():
    cluster = _cluster(duration=300)
    cluster["event_count_seconds"]["pressure"] = [2, 600]
    item = _item("memory", "30Gi")
    assert "暂不调整" in render_advice(item, _submission(), cluster, "建议调高")


def test_known_replica_count_overrides_legacy_max():
    submitted = _submission(worker_max_replicas=4)
    assert submitted["worker.min_replicas"]["normalized"] == 2
    item = _item("cpu", "32", "资源浪费")
    assert "Actor" in render_advice(item, submitted, _cluster(cpu=30), "建议调低")


def test_launch_arguments_that_conflict_with_submission_block_shrink():
    submitted = submitted_resources(
        dict(
            status="captured",
            source="final_submission_arguments",
            submitted=dict(worker_cpu=44, actor_num_cpus=1, num_actors=22, worker_min_replicas=2),
            effective={"runtime_arguments": {"actor-num-cpus": 4, "num-actors": 22}},
        )
    )
    assert submitted["actor.num_cpus"]["status"] == "invalid"
    item = _item("cpu", "32", "资源浪费")
    assert "Actor" in render_advice(item, submitted, _cluster(cpu=30), "建议调低")


@pytest.mark.parametrize(("cpu", "accepted"), [("66", True), ("66001m", False)])
def test_increment_limit_in_cores_and_millicores(cpu, accepted):
    item = _item("cpu", cpu)
    result = render_advice(item, _submission(), _cluster(), "建议调高")
    assert ("建议调高" in result) == accepted
