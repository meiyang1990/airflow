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
"""Snapshot immutability, sanitization and task-history lifecycle."""

from __future__ import annotations

import json
from unittest import mock

import pytest
import yaml
from pydantic import ValidationError
from sqlalchemy import delete, select

from airflow.api_fastapi.core_api.datamodels.task_parameters import ParameterComponent
from airflow.api_fastapi.execution_api.datamodels.ray_dashboard import RayDashboardIngestionPayload
from airflow.models.task_parameters import (
    ParameterSnapshotConflict,
    TaskParameterSnapshot,
    sanitize_parameters,
    store_task_parameters,
)
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import State

from tests_common.test_utils.db import clear_db_runs


def test_sanitize_structured_and_embedded_parameters():
    value = {
        "submitted": '{"password": "hidden-secret", "count": 2}',
        "files": [
            {
                "source_yaml": "password: hidden-secret\ncount: 2",
                "source": "https://user:pass@host/config?token=hidden-secret",
            }
        ],
        "env": [{"name": "AWS_SECRET_ACCESS_KEY", "value": "hidden-secret"}],
    }
    sanitized = sanitize_parameters(value)
    assert "hidden-secret" not in str(sanitized)
    assert "user:pass" not in str(sanitized)
    assert "count: 2" in sanitized["files"][0]["source_yaml"]


@pytest.mark.parametrize("kind", ["bytes", "files", "depth"])
def test_payload_limits(kind):
    component = {"status": "captured", "source": "runtime", "collected_at": "2026-12-10T00:00:00Z"}
    if kind == "bytes":
        component["effective"] = {"value": "x" * (1024 * 1024)}
    elif kind == "files":
        component["files"] = [
            {"path": "config.yaml", "source": "runtime", "source_yaml": "x: 1", "effective": {}}
        ] * 21
    else:
        value = {}
        for _ in range(35):
            value = {"nested": value}
        component["effective"] = value
    with pytest.raises(ValidationError):
        RayDashboardIngestionPayload.model_validate(
            {
                "try_number": 1,
                "parameter_snapshot": {
                    "dag_id": "dag",
                    "run_id": "run",
                    "task_id": "task",
                    "operator_yaml": component,
                },
            }
        )


@pytest.mark.db_test
@pytest.mark.parametrize("map_index", [-1, 0, 1])
def test_progressive_snapshot_attempt_isolation_and_cleanup(session, create_task_instance, map_index):
    clear_db_runs()
    try:
        ti = create_task_instance(task_id="parameter_history", state=State.RUNNING, map_index=map_index)
        ti.try_number = 1
        session.flush()
        identity = {"dag_id": ti.dag_id, "run_id": ti.run_id, "task_id": ti.task_id, "map_index": map_index}
        component = {"status": "pending", "source": "runtime", "collected_at": "2026-12-10T00:00:00Z"}

        def write(attempt, value):
            payload = RayDashboardIngestionPayload.model_validate(
                {"try_number": attempt, "parameter_snapshot": {**identity, "operator_yaml": value}}
            )
            return store_task_parameters(task_instance=ti, payload=payload, session=session)

        write(1, component)
        file = {
            "path": "configs/sample.yaml",
            "source": "package",
            "source_yaml": "count: 2",
            "effective": {"count": 4},
        }
        component = {**component, "files": [file], "status": "captured"}
        original = write(1, component).operator_yaml
        assert write(1, {**component, "collected_at": "2026-12-10T01:00:00Z"}).operator_yaml == original
        assert (
            write(1, {**component, "files": [{**file, "effective": {"count": 5}}]}).operator_yaml == original
        )
        ti.try_number = 2
        write(2, {**component, "files": [{**file, "effective": {"count": 6}}]})
        session.commit()
        assert len(session.scalars(select(TaskParameterSnapshot).filter_by(**identity)).all()) == 2
        assert (
            session.scalar(select(TaskParameterSnapshot).filter_by(**identity, try_number=1)).operator_yaml
            == original
        )
        session.execute(delete(TaskInstance).where(TaskInstance.id == ti.id))
        session.commit()
        assert session.scalar(select(TaskParameterSnapshot).filter_by(**identity)) is None
    finally:
        clear_db_runs()


@pytest.mark.db_test
def test_recovered_execution_copies_only_same_task_previous_yaml(session, create_task_instance):
    clear_db_runs()
    try:
        ti = create_task_instance(task_id="recovered_parameters", state=State.RUNNING)
        ti.try_number = 1
        identity = {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
        }
        component = {
            "status": "captured",
            "collected_at": "2026-12-10T00:00:00Z",
            "source": "original_package",
            "files": [],
        }
        initial = RayDashboardIngestionPayload.model_validate(
            {"try_number": 1, "parameter_snapshot": {**identity, "operator_yaml": component}}
        )
        store_task_parameters(task_instance=ti, payload=initial, session=session)
        ti.try_number = 2
        payload = RayDashboardIngestionPayload.model_validate(
            {"try_number": 2, "parameter_snapshot": {**identity, "source_try_number": 1}}
        )
        recovered = store_task_parameters(task_instance=ti, payload=payload, session=session)
        assert recovered.operator_yaml["source"] == "original_package (recovered from attempt 1)"
        assert (
            session.scalar(select(TaskParameterSnapshot).filter_by(**identity, try_number=1)).operator_yaml[
                "source"
            ]
            == "original_package"
        )
        payload.parameter_snapshot.source_try_number = 2
        with pytest.raises(ParameterSnapshotConflict):
            store_task_parameters(task_instance=ti, payload=payload, session=session)
    finally:
        session.rollback()
        clear_db_runs()


@pytest.mark.parametrize("field", ["source_yaml", "submitted"])
@pytest.mark.parametrize("depth", [28, 30, 31])
def test_embedded_documents_share_validation_and_sanitization_depth(field, depth):
    value = "leaf"
    for _ in range(depth):
        value = {"child": value}
    component = {"status": "captured", "source": "runtime", "collected_at": "2026-12-10T00:00:00Z"}
    if field == "source_yaml":
        component["files"] = [
            {
                "path": "nested.yaml",
                "source": "runtime",
                "source_yaml": yaml.safe_dump(value),
                "effective": {},
            }
        ]
    else:
        component["submitted"] = json.dumps(value)
    if depth > 30:
        with pytest.raises(ValidationError):
            ParameterComponent.model_validate(component)
    else:
        parsed = ParameterComponent.model_validate(component)
        sanitized = sanitize_parameters(parsed.model_dump(mode="json"))
        assert "leaf" in str(sanitized)


@pytest.mark.db_test
def test_yaml_fragments_merge_without_overwriting_files(session, create_task_instance):
    clear_db_runs()
    try:
        ti = create_task_instance(task_id="parameter_fragments", state=State.RUNNING)
        ti.try_number = 1
        identity = {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
        }

        def write(files, status="pending"):
            component = {
                "status": status,
                "source": "ray_runtime",
                "collected_at": "2026-12-10T00:00:00Z",
                "files": files,
            }
            payload = RayDashboardIngestionPayload.model_validate(
                {"try_number": 1, "parameter_snapshot": {**identity, "operator_yaml": component}}
            )
            return store_task_parameters(task_instance=ti, payload=payload, session=session)

        def file(path):
            return {"path": path, "source": "package", "source_yaml": "count: 1", "effective": {"count": 1}}

        first, second = file("first.yaml"), file("second.yaml")
        write([first])
        snapshot = write([second])
        assert [entry["path"] for entry in snapshot.operator_yaml["files"]] == ["first.yaml", "second.yaml"]
        original = write([], "captured").operator_yaml
        assert write([first]).operator_yaml == original
        assert write([], "captured").operator_yaml == original
        assert write([{**first, "effective": {"count": 9}}]).operator_yaml == original
        with pytest.raises(ParameterSnapshotConflict):
            write([file("third.yaml")])
    finally:
        session.rollback()
        clear_db_runs()


@pytest.mark.db_test
@pytest.mark.parametrize("status", ["pending", "captured", "failed"])
def test_existing_yaml_returns_without_processing_or_writing(session, create_task_instance, status):
    clear_db_runs()
    try:
        ti = create_task_instance(task_id="parameter_yaml_fast_return", state=State.RUNNING)
        component = {
            "status": status,
            "source": "ray_runtime",
            "collected_at": "2026-12-10T00:00:00Z",
            "files": [
                {"path": "config.yaml", "source": "package", "source_yaml": "count: 1", "effective": {}}
            ],
        }
        payload = RayDashboardIngestionPayload.model_validate(
            {
                "try_number": ti.try_number,
                "parameter_snapshot": {
                    "dag_id": ti.dag_id,
                    "run_id": ti.run_id,
                    "task_id": ti.task_id,
                    "map_index": ti.map_index,
                    "operator_yaml": component,
                },
            }
        )
        stored = store_task_parameters(task_instance=ti, payload=payload, session=session)
        original, collected_at = stored.operator_yaml, stored.updated_at
        payload.parameter_snapshot.operator_yaml.status = "pending"
        payload.parameter_snapshot.operator_yaml.files[0].source_yaml = "count: 999"
        payload.parameter_snapshot.operator_yaml.files[0].effective = {"count": 999}
        with (
            session.no_autoflush,
            mock.patch("airflow.models.task_parameters.sanitize_parameters", autospec=True) as sanitize,
            mock.patch("airflow.models.task_parameters.parameter_fingerprint", autospec=True) as fingerprint,
            mock.patch.object(session, "flush", autospec=True) as flush,
        ):
            duplicate = store_task_parameters(task_instance=ti, payload=payload, session=session)
            sanitize.assert_not_called()
            fingerprint.assert_not_called()
            flush.assert_not_called()
        assert duplicate.operator_yaml == original
        assert duplicate.updated_at == collected_at
        assert not session.is_modified(duplicate)
    finally:
        session.rollback()
        clear_db_runs()


@pytest.mark.db_test
def test_rolled_back_first_upload_does_not_prevent_later_actor_write(session, create_task_instance):
    clear_db_runs()
    try:
        ti = create_task_instance(task_id="parameter_yaml_retry", state=State.RUNNING)
        session.flush()
        identity = {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
        }
        payload = RayDashboardIngestionPayload.model_validate(
            {
                "try_number": ti.try_number,
                "parameter_snapshot": {
                    **identity,
                    "operator_yaml": {
                        "status": "pending",
                        "source": "ray_runtime",
                        "collected_at": "2026-12-10T00:00:00Z",
                        "files": [
                            {
                                "path": "config.yaml",
                                "source": "package",
                                "source_yaml": "count: 1",
                                "effective": {},
                            }
                        ],
                    },
                },
            }
        )
        first_upload = session.begin_nested()
        store_task_parameters(task_instance=ti, payload=payload, session=session)
        first_upload.rollback()
        assert session.scalar(select(TaskParameterSnapshot).filter_by(**identity)) is None
        saved = store_task_parameters(task_instance=ti, payload=payload, session=session)
        assert saved.operator_yaml["files"][0]["path"] == "config.yaml"
    finally:
        session.rollback()
        clear_db_runs()
