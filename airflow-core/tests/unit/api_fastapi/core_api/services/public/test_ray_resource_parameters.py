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
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from airflow.api_fastapi.core_api.services.public import task_instance_ai_resource_analysis as service
from airflow.api_fastapi.core_api.services.public.ray_resource_parameters import quantity, submitted_resources
from airflow.api_fastapi.core_api.services.public.ray_resource_sizing import render_advice
from airflow.models.ray_dashboard import RayDashboardMetricSample, RayDashboardTaskInstance
from airflow.models.task_parameters import TaskParameterSnapshot


def _component():
    return dict(
        status="captured",
        submitted_present=True,
        submitted={
            "resources": {
                "worker": {"cpu": "44", "memory": "24Gi", "min_replicas": 2},
                "actor": {"num_cpus": 4, "num_actors": 22},
                "private": "hidden",
            },
            "pipeline": {"secret": "hidden"},
        },
        source="final_submission_arguments",
        effective={"worker_cpu": 999, "runtime_arguments": {"actor-num-cpus": "4.0", "num-actors": "22"}},
    )


@pytest.mark.parametrize(
    ("raw", "kind", "value"),
    [
        ("2500m", "cpu", 2.5),
        ("1.5Gi", "memory", 1610612736),
        ("24G", "memory", 24000000000),
        ("2Gi", "cpu", None),
        ("0", "count", None),
        (True, "cpu", None),
        ("3.5", "count", None),
        ("1Gi hidden", "memory", None),
        ("NaN", "cpu", None),
        ("1e999", "memory", None),
    ],
)
def test_resource_quantities(raw, kind, value):
    assert quantity(raw, kind) == value


@pytest.mark.parametrize(
    "submitted",
    [
        {"worker_cpu": "2500m", "worker_memory": "2Gi"},
        {"resources": {"worker_cpu": "2500m", "worker_memory": "2Gi"}},
        json.dumps({"resources": {"worker": {"cpu": "2500m", "memory": "2Gi"}}}),
    ],
)
def test_json_and_legacy_submission(submitted):
    result = submitted_resources({"status": "captured", "submitted": submitted})
    assert result["worker.cpu"]["normalized"] == 2.5
    assert result["worker.memory"]["normalized"] == 2 * 1024**3


@pytest.mark.parametrize(
    "override",
    [
        {"submitted_present": False},
        {"status": "pending"},
        {"submitted": "{"},
        {"submitted": {}},
        {"submitted": {"worker_cpu": "***", "worker_memory": "1Gi hidden"}},
        {"submitted": {"worker_cpu": 2, "resources": {"worker": {"cpu": 4}}}},
    ],
)
def test_no_fallback_to_other_parameters(override):
    assert submitted_resources({**_component(), **override}) == {}


def _cluster():
    return {
        "scope": "cluster",
        "cores": {"min": 44, "max": 44},
        "cpu": {"max": 50.8},
        "total": {"min": 24 * 1024**3, "max": 24 * 1024**3},
        "used": {"max": 18326777856},
    }


@pytest.mark.parametrize(
    ("resource", "target", "expected"),
    [
        ("cpu", "32", "Actor"),
        ("cpu", "48", "方向"),
        ("memory", "17Gi", "峰值"),
        ("memory", "20Gi", "24Gi → 20Gi"),
        ("memory", None, "有效参数值"),
    ],
)
def test_checked_sizing_target(resource, target, expected):
    item = dict(
        resource=resource,
        allocation_concern="资源浪费",
        data_quality="complete",
        target=target,
        recommendation="同负载复测",
    )
    result = render_advice(item, submitted_resources(_component()), _cluster(), "建议调低")
    assert expected in result
    assert "target" not in item
    assert ("暂不调整" in result) == (expected != "24Gi → 20Gi")


def test_mismatched_capacity_blocks_numeric_advice():
    item = dict(
        resource="cpu",
        allocation_concern="资源不足",
        data_quality="complete",
        target="64",
        recommendation="64",
    )
    result = render_advice(
        item, submitted_resources(_component()), {**_cluster(), "cores": {"min": 40, "max": 44}}, "建议调高"
    )
    assert "容量不一致" in result
    assert "64" not in item["recommendation"]


def _dashboard(ti, attempt, *, session):
    root = RayDashboardTaskInstance(
        dag_id=ti.dag_id, task_id=ti.task_id, run_id=ti.run_id, map_index=ti.map_index, try_number=attempt
    )
    session.add(root)
    session.flush()
    for name, value in [("ray_node_cpu_count", 44), ("ray_node_cpu_utilization", 50)]:
        session.add(
            RayDashboardMetricSample(
                dashboard_id=root.id,
                metric_name=name,
                name="worker",
                pod_ip="worker1",
                value=value,
                sampled_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
        )
    session.flush()
    return root.id


@pytest.mark.db_test
def test_snapshot_bound_to_instance_and_report_cache(session, create_task_instance):
    ti = create_task_instance(task_id=f"resources_{uuid4().hex}")
    first = _dashboard(ti, 1, session=session)
    second = _dashboard(ti, 2, session=session)
    original = service.build_ray_resource_analysis_payload(dashboard_id=first, session=session)
    assert original["submitted"] == {}
    snapshot = TaskParameterSnapshot(
        dag_id=ti.dag_id, task_id=ti.task_id, run_id=ti.run_id, map_index=ti.map_index, dag_json=_component()
    )
    session.add(snapshot)
    session.flush()
    for dashboard_id in (first, second):
        data = service.build_ray_resource_analysis_payload(dashboard_id=dashboard_id, session=session)
        assert data["submitted"]["worker.memory"]["value"] == "24Gi"
        assert data["submitted"]["worker.cpu"]["path"] == "resources.worker.cpu"
        assert data["submitted"]["actor.num_cpus"]["normalized"] == 4
        prompt = service._build_resource_analysis_prompt(data)
        assert "hidden" not in prompt
        assert "effective" not in prompt
        assert data["evidence"][0]["cpu"]["max"] == 50
