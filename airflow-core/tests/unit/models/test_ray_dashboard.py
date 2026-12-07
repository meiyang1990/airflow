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

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from sqlalchemy import delete, func, inspect, select
from sqlalchemy.orm import Session

from airflow._shared.timezones import timezone
from airflow.models.ray_dashboard import (
    RayDashboardMetricSample,
    RayDashboardSection,
    RayDashboardSnapshot,
    RayDashboardTaskInstance,
    add_ray_dashboard_metric_samples,
    add_ray_dashboard_snapshot,
    get_ray_dashboard_task_instance,
    list_ray_dashboard_metric_samples,
    list_ray_dashboard_snapshots,
    upsert_ray_dashboard_task_instance,
)
from airflow.providers.standard.operators.empty import EmptyOperator

from tests_common.test_utils.asserts import assert_queries_count

pytestmark = pytest.mark.db_test


@pytest.fixture(autouse=True)
def clean_ray_dashboard(session):
    session.execute(delete(RayDashboardMetricSample))
    session.execute(delete(RayDashboardSnapshot))
    session.execute(delete(RayDashboardTaskInstance))
    session.commit()


@pytest.fixture
def task_instance(dag_maker):
    with dag_maker("ray_dashboard_dag"):
        EmptyOperator(task_id="ray_task")
    dag_run = dag_maker.create_dagrun()
    return dag_run.task_instances[0]


def test_upsert_ray_dashboard_metadata(session, task_instance):
    dashboard = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
        dashboard_url="http://ray-head:8265",
        ray_job_id="ray-job-1",
        status="RUNNING",
        session=session,
    )
    session.flush()

    updated = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
        status="SUCCEEDED",
        session=session,
    )
    session.flush()

    assert updated.id == dashboard.id
    assert updated.dashboard_url == "http://ray-head:8265"
    assert updated.ray_job_id == "ray-job-1"
    assert updated.status == "SUCCEEDED"
    assert session.scalar(select(func.count()).select_from(RayDashboardTaskInstance)) == 1


def test_try_numbers_are_separate(session, task_instance):
    first_try = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=1,
        ray_job_id="ray-job-try-1",
        session=session,
    )
    second_try = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=2,
        ray_job_id="ray-job-try-2",
        session=session,
    )
    session.flush()

    assert first_try.id != second_try.id
    assert (
        get_ray_dashboard_task_instance(
            dag_id=task_instance.dag_id,
            run_id=task_instance.run_id,
            task_id=task_instance.task_id,
            map_index=task_instance.map_index,
            try_number=1,
            session=session,
        ).ray_job_id
        == "ray-job-try-1"
    )
    assert (
        get_ray_dashboard_task_instance(
            dag_id=task_instance.dag_id,
            run_id=task_instance.run_id,
            task_id=task_instance.task_id,
            map_index=task_instance.map_index,
            try_number=2,
            session=session,
        ).ray_job_id
        == "ray-job-try-2"
    )


def test_dashboard_lookup_does_not_load_history(session, task_instance):
    keys = dict(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
    )
    dashboard = upsert_ray_dashboard_task_instance(**keys, session=session)
    session.flush()
    session.add_all(
        RayDashboardSnapshot(dashboard_id=dashboard.id, section=f"history-{i}", payload={"value": i})
        for i in range(100)
    )
    session.commit()
    session.expunge_all()

    with assert_queries_count(1, session=session):
        dashboard = upsert_ray_dashboard_task_instance(**keys, status="RUNNING", session=session)
    assert "snapshots" in inspect(dashboard).unloaded
    assert not any(isinstance(obj, RayDashboardSnapshot) for obj in session.identity_map.values())
    session.flush()
    assert session.scalar(select(func.count()).select_from(RayDashboardSnapshot)) == 100


def test_metric_retries_are_idempotent(session, task_instance):
    dashboard = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
        session=session,
    )
    sample = {
        "metric_name": "ray_tasks",
        "labels": {"Name": "worker", "State": "RUNNING"},
        "sampled_at": timezone.parse("2026-12-07T08:25:24Z"),
        "value": 19.0,
    }
    for _ in range(5):
        # Also deduplicate repeated samples inside a batch.
        add_ray_dashboard_metric_samples(dashboard=dashboard, samples=[sample, sample], session=session)
        session.flush()
    assert session.scalar(select(func.count()).select_from(RayDashboardMetricSample)) == 1

    reordered = {**sample, "labels": {"State": "RUNNING", "Name": "worker"}, "metric_unit": None}
    reordered["sampled_at"] = timezone.parse("2026-12-07T16:25:24+08:00")
    add_ray_dashboard_metric_samples(dashboard=dashboard, samples=[reordered], session=session)
    session.flush()
    assert session.scalar(select(func.count()).select_from(RayDashboardMetricSample)) == 1

    distinct = [
        {**sample, "sampled_at": timezone.parse("2026-12-07T08:25:25Z")},
        {**sample, "value": 20.0},
        {**sample, "labels": {"Name": "another_worker", "State": "RUNNING"}},
        {**sample, "metric_unit": "count"},
    ]
    add_ray_dashboard_metric_samples(dashboard=dashboard, samples=distinct, session=session)
    session.flush()
    assert session.scalar(select(func.count()).select_from(RayDashboardMetricSample)) == 5

    second_attempt = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number + 1,
        session=session,
    )
    add_ray_dashboard_metric_samples(dashboard=second_attempt, samples=[sample], session=session)
    session.flush()
    assert session.scalar(select(func.count()).select_from(RayDashboardMetricSample)) == 6


@pytest.mark.backend("postgres", "mysql")
def test_concurrent_metric_retries_are_idempotent(session, task_instance):
    dashboard = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
        session=session,
    )
    session.flush()
    dashboard_id = dashboard.id
    session.commit()
    engine = session.get_bind()
    ready = Barrier(2)
    sample = {"metric_name": "ray_tasks", "value": 19.0, "sampled_at": timezone.utcnow()}

    def retry():
        with Session(bind=engine) as independent:
            target = independent.get(RayDashboardTaskInstance, dashboard_id)
            ready.wait(timeout=10)
            result = add_ray_dashboard_metric_samples(dashboard=target, samples=[sample], session=independent)
            sample_id = result[0].id
            independent.commit()
            return sample_id

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(retry)
        second = pool.submit(retry)
        assert first.result(timeout=20) == second.result(timeout=20)
    assert session.scalar(select(func.count()).select_from(RayDashboardMetricSample)) == 1


@pytest.mark.parametrize(
    "node_metric_name",
    [
        "ray_node_cpu_count",
        "ray_node_disk_free",
        "ray_node_disk_usage",
        "ray_node_mem_available",
        "ray_node_mem_total",
        "ray_node_mem_used",
    ],
)
def test_node_metric_names_normalize_node_type(session, task_instance, node_metric_name):
    dashboard = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
        session=session,
    )
    session.flush()
    collected_at = timezone.utcnow()

    add_ray_dashboard_metric_samples(
        dashboard=dashboard,
        samples=[
            {
                "metric_name": node_metric_name,
                "metric_unit": None,
                "labels": {"RayNodeType": "worker"},
                "sampled_at": collected_at,
                "value": 1024.0,
            },
        ],
        session=session,
    )
    session.flush()

    metric_samples = list(
        list_ray_dashboard_metric_samples(
            dashboard_id=dashboard.id,
            metric_name=node_metric_name,
            session=session,
        )
    )

    assert len(metric_samples) == 1
    assert metric_samples[0].name == "worker"


def test_ray_actors_algo_operator_actor_state_is_normalized(session, task_instance):
    dashboard = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
        session=session,
    )
    session.flush()
    collected_at = timezone.utcnow()

    add_ray_dashboard_metric_samples(
        dashboard=dashboard,
        samples=[
            {
                "metric_name": "ray_actors",
                "metric_unit": None,
                "labels": {"ActorName": "AlgoOperatorActor", "State": "ALIVE"},
                "sampled_at": collected_at,
                "value": 1.0,
            },
            {
                "metric_name": "ray_actors",
                "metric_unit": None,
                "labels": {"ActorName": "OtherActor", "State": "DEAD"},
                "sampled_at": collected_at,
                "value": 1.0,
            },
        ],
        session=session,
    )
    session.flush()

    metric_samples = list(
        list_ray_dashboard_metric_samples(
            dashboard_id=dashboard.id,
            metric_name="ray_actors",
            session=session,
        )
    )

    assert len(metric_samples) == 2
    assert metric_samples[0].actor_name == "AlgoOperatorActor"
    assert metric_samples[0].state == "ALIVE"
    assert metric_samples[1].actor_name == "OtherActor"
    assert metric_samples[1].state is None


def test_snapshot_and_metric_queries(session, task_instance):
    dashboard = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
        session=session,
    )
    session.flush()
    collected_at = timezone.utcnow()

    add_ray_dashboard_snapshot(
        dashboard=dashboard,
        section=RayDashboardSection.JOBS,
        payload={"jobs": [{"id": "ray-job"}]},
        collected_at=collected_at,
        source_status="ok",
        session=session,
    )
    add_ray_dashboard_metric_samples(
        dashboard=dashboard,
        samples=[
            {
                "metric_name": "ray_node_cpu_utilization",
                "metric_unit": "percent",
                "labels": {
                    "ActorID": "actor-1",
                    "ClassName": "Trainer",
                    "Name": "trainer",
                    "RayNodeType": "worker",
                    "node": "head",
                    "pod": "ray-worker",
                    "podIp": "10.42.0.7",
                    "pod_uid": "pod-1",
                },
                "sampled_at": collected_at,
                "value": 42.0,
            },
            {
                "metric_name": "ray_tasks",
                "metric_unit": None,
                "labels": {"Name": "train_task", "State": "RUNNING", "nodeAddress": "10.42.0.8"},
                "sampled_at": collected_at,
                "value": 1.0,
            },
            {
                "metric_name": "ray_cluster_active_nodes",
                "metric_unit": None,
                "labels": {"node_type": "worker"},
                "sampled_at": collected_at,
                "value": 3.0,
            },
            {
                "metric_name": "ray_node_cpu_count",
                "metric_unit": None,
                "labels": {"RayNodeType": "head"},
                "sampled_at": collected_at,
                "value": 8.0,
            },
            {
                "metric_name": "ray_node_mem_used",
                "metric_unit": "bytes",
                "labels": {"RayNodeType": "worker"},
                "sampled_at": collected_at,
                "value": 1024.0,
            },
        ],
        session=session,
    )
    session.flush()

    snapshots = list(
        list_ray_dashboard_snapshots(
            dashboard_id=dashboard.id,
            section=RayDashboardSection.JOBS,
            session=session,
        )
    )
    metric_samples = list(
        list_ray_dashboard_metric_samples(
            dashboard_id=dashboard.id,
            metric_name="ray_node_cpu_utilization",
            session=session,
        )
    )

    assert len(snapshots) == 1
    assert snapshots[0].payload == {"jobs": [{"id": "ray-job"}]}
    task_metric_samples = list(
        list_ray_dashboard_metric_samples(
            dashboard_id=dashboard.id,
            metric_name="ray_tasks",
            session=session,
        )
    )
    active_node_metric_samples = list(
        list_ray_dashboard_metric_samples(
            dashboard_id=dashboard.id,
            metric_name="ray_cluster_active_nodes",
            session=session,
        )
    )
    node_cpu_count_metric_samples = list(
        list_ray_dashboard_metric_samples(
            dashboard_id=dashboard.id,
            metric_name="ray_node_cpu_count",
            session=session,
        )
    )
    node_memory_metric_samples = list(
        list_ray_dashboard_metric_samples(
            dashboard_id=dashboard.id,
            metric_name="ray_node_mem_used",
            session=session,
        )
    )

    assert len(metric_samples) == 1
    assert metric_samples[0].labels == {
        "ActorID": "actor-1",
        "ClassName": "Trainer",
        "Name": "trainer",
        "RayNodeType": "worker",
        "node": "head",
        "pod": "ray-worker",
        "podIp": "10.42.0.7",
        "pod_uid": "pod-1",
    }
    assert metric_samples[0].pod_name == "ray-worker"
    assert metric_samples[0].pod_id == "pod-1"
    assert metric_samples[0].pod_ip == "10.42.0.7"
    assert metric_samples[0].actor_id == "actor-1"
    assert metric_samples[0].actor_name == "trainer"
    assert metric_samples[0].actor_class == "Trainer"
    assert metric_samples[0].name == "worker"
    assert metric_samples[0].state is None
    assert metric_samples[0].value == 42.0
    assert len(task_metric_samples) == 1
    assert task_metric_samples[0].pod_ip == "10.42.0.8"
    assert task_metric_samples[0].name == "train_task"
    assert task_metric_samples[0].state == "RUNNING"
    assert len(active_node_metric_samples) == 1
    assert active_node_metric_samples[0].name == "worker"
    assert len(node_cpu_count_metric_samples) == 1
    assert node_cpu_count_metric_samples[0].name == "head"
    assert len(node_memory_metric_samples) == 1
    assert node_memory_metric_samples[0].name == "worker"


def test_missing_ray_dashboard_record_returns_none(session, task_instance):
    assert (
        get_ray_dashboard_task_instance(
            dag_id=task_instance.dag_id,
            run_id=task_instance.run_id,
            task_id=task_instance.task_id,
            map_index=task_instance.map_index,
            try_number=99,
            session=session,
        )
        is None
    )


def test_snapshot_and_metric_pagination(session, task_instance):
    dashboard = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
        session=session,
    )
    session.flush()
    first_collected_at = timezone.datetime(2026, 1, 1)
    second_collected_at = timezone.datetime(2026, 1, 2)

    add_ray_dashboard_snapshot(
        dashboard=dashboard,
        section=RayDashboardSection.TASKS,
        payload={"tasks": [{"id": "first"}]},
        collected_at=first_collected_at,
        session=session,
    )
    add_ray_dashboard_snapshot(
        dashboard=dashboard,
        section=RayDashboardSection.TASKS,
        payload={"tasks": [{"id": "second"}]},
        collected_at=second_collected_at,
        session=session,
    )
    add_ray_dashboard_metric_samples(
        dashboard=dashboard,
        samples=[
            {
                "metric_name": "ray_actor_count",
                "sampled_at": first_collected_at,
                "value": 1,
            },
            {
                "metric_name": "ray_actor_count",
                "sampled_at": second_collected_at,
                "value": 2,
            },
        ],
        session=session,
    )
    session.flush()

    snapshots = list(
        list_ray_dashboard_snapshots(
            dashboard_id=dashboard.id,
            limit=1,
            offset=1,
            session=session,
        )
    )
    metric_samples = list(
        list_ray_dashboard_metric_samples(
            dashboard_id=dashboard.id,
            limit=1,
            offset=1,
            session=session,
        )
    )

    assert len(snapshots) == 1
    assert snapshots[0].payload == {"tasks": [{"id": "first"}]}
    assert len(metric_samples) == 1
    assert metric_samples[0].value == 2


def test_progress_snapshot_is_upserted(session, task_instance):
    dashboard = upsert_ray_dashboard_task_instance(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
        try_number=task_instance.try_number,
        session=session,
    )
    session.flush()

    add_ray_dashboard_snapshot(
        dashboard=dashboard,
        section=RayDashboardSection.PROGRESS,
        payload={"processed_units": 3, "total_units": 10},
        session=session,
    )
    session.flush()
    add_ray_dashboard_snapshot(
        dashboard=dashboard,
        section=RayDashboardSection.PROGRESS,
        payload={"processed_units": 7, "total_units": 10},
        session=session,
    )
    session.flush()

    snapshots = list_ray_dashboard_snapshots(
        dashboard_id=dashboard.id, section=RayDashboardSection.PROGRESS, session=session
    )
    assert len(snapshots) == 1
    assert snapshots[0].payload == {"processed_units": 7, "total_units": 10}
