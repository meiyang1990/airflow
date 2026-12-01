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

from pathlib import Path, PurePosixPath
from uuid import uuid4

import pytest

from airflow.executors import workloads
from airflow.executors.workloads import TaskInstance, TaskInstanceDTO
from airflow.executors.workloads.base import BundleInfo
from airflow.executors.workloads.task import ExecuteTask
from airflow.models.dag import DagModel
from airflow.models.serialized_dag import SerializedDagModel
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.serialization.serialized_objects import LazyDeserializedDAG


def test_task_instance_alias_keeps_backwards_compat():
    assert TaskInstance is TaskInstanceDTO
    assert workloads.TaskInstance is TaskInstanceDTO
    assert workloads.TaskInstanceDTO is TaskInstanceDTO


def test_token_excluded_from_workload_repr():
    """Ensure JWT tokens do not leak into log output via repr()."""
    fake_token = "eyJhbGciOiJIUzUxMiIsInR5cCI6IkpXVCJ9.secret_payload.signature"
    ti = TaskInstanceDTO(
        id=uuid4(),
        dag_version_id=uuid4(),
        task_id="test_task",
        dag_id="test_dag",
        run_id="test_run",
        try_number=1,
        map_index=-1,
        pool_slots=1,
        queue="default",
        priority_weight=1,
    )
    workload = ExecuteTask(
        ti=ti,
        dag_rel_path=PurePosixPath("test_dag.py"),
        token=fake_token,
        bundle_info=BundleInfo(name="dags-folder", version=None),
        log_path="test.log",
    )

    workload_repr = repr(workload)

    # Token MUST NOT appear in repr (prevents leaking into logs)
    assert fake_token not in workload_repr, f"JWT token leaked into repr! Found token in: {workload_repr}"
    # But token should still be accessible as an attribute
    assert workload.token == fake_token


@pytest.mark.db_test
def test_tasks_keep_version_source_across_reparse(dag_maker, session):
    with dag_maker("version_source", relative_fileloc="original.py", session=session) as dag:
        EmptyOperator(task_id="first")
        EmptyOperator(task_id="second")
    run = dag_maker.create_dagrun()
    first, second = sorted(run.task_instances, key=lambda ti: ti.task_id)
    before = ExecuteTask.make(first)

    # Simulate a later parser changing the current model and producing a new
    # version, independently of registration's ownership check.
    dag.relative_fileloc = "later.py"
    session.get(DagModel, dag.dag_id).relative_fileloc = "later.py"
    SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), "dag_maker", session=session)
    session.flush()
    session.expire_all()

    after = ExecuteTask.make(second)
    assert before.dag_rel_path == after.dag_rel_path == Path("original.py")
    assert before.ti.dag_version_id == after.ti.dag_version_id


@pytest.mark.db_test
@pytest.mark.parametrize(
    "invalid",
    [
        "missing_version",
        "wrong_version",
        "missing_snapshot",
        "wrong_snapshot",
        "wrong_dag",
        "missing_path",
        "empty_path",
        "absolute_path",
        "parent_path",
        "override_path",
        "override_bundle",
        "missing_bundle",
    ],
)
def test_inconsistent_version_source_cannot_be_dispatched(dag_maker, invalid):
    with dag_maker("invalid_version_source", relative_fileloc="original.py"):
        EmptyOperator(task_id="task")
    ti = dag_maker.create_dagrun().task_instances[0]
    version = ti.dag_version
    kwargs = {}
    if invalid == "missing_version":
        ti.dag_version = None
    elif invalid == "wrong_version":
        ti.dag_version_id = uuid4()
    elif invalid == "missing_snapshot":
        version.serialized_dag = None
    elif invalid == "wrong_snapshot":
        version.serialized_dag.dag_version_id = uuid4()
    elif invalid == "wrong_dag":
        version.serialized_dag.data["dag"]["dag_id"] = "another_dag"
    elif invalid == "missing_bundle":
        version.bundle_name = None
    elif invalid == "override_path":
        kwargs["dag_rel_path"] = Path("another.py")
    elif invalid == "override_bundle":
        kwargs["bundle_info"] = BundleInfo(name="another_bundle", version=None)
    else:
        version.serialized_dag.data["dag"]["relative_fileloc"] = {
            "missing_path": None,
            "empty_path": "",
            "absolute_path": "/absolute.py",
            "parent_path": "../other.py",
        }[invalid]
    try:
        with dag_maker.session.no_autoflush, pytest.raises(ValueError, match="version"):
            ExecuteTask.make(ti, **kwargs)
    finally:
        dag_maker.session.rollback()
