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


@pytest.mark.parametrize(
    "key",
    [
        "cloud_platform_pass",
        "PASS",
        "cloudPlatformPass",
        "db.pwd",
        "db-passwd",
        "pswd",
        "password",
        "passphrase",
        "passcode",
        "refresh_token",
        "accessToken",
        "apiKey",
        "private_key",
        "clientSecret",
        "Authorization",
        "jwt",
        "AWS_ACCESS_KEY_ID",
        "sk",
    ],
)
def test_mask_parameter_credentials(key):
    params = {key: "example-value", "count": 2}
    sanitized = sanitize_parameters(
        {
            "submitted": json.dumps(params),
            "source_yaml": yaml.safe_dump(params),
            "effective_yaml": yaml.safe_dump(params),
            "effective": params,
            "env": [{"name": "other", "key": key, "value": "example-value"}],
            "url": f"https://host/?{key}=example-value&count=2",
        }
    )
    assert "example-value" not in str(sanitized)
    expected = {key: "***", "count": 2}
    assert sanitized["effective"] == json.loads(sanitized["submitted"]) == expected
    assert yaml.safe_load(sanitized["source_yaml"]) == yaml.safe_load(sanitized["effective_yaml"]) == expected
    assert sanitized["env"][0]["value"] == "***"
    assert sanitized["url"].endswith("=***&count=2")


def test_mask_inline_credentials():
    assert (
        sanitize_parameters('entrypoint: --cloud-platform-pass "two words" --count 2')
        == 'entrypoint: --cloud-platform-pass "***" --count 2'
    )
    assert sanitize_parameters("Authorization: Bearer example-value") == "Authorization: ***"
    assert sanitize_parameters("db_pwd=test-value, bypass=true") == "db_pwd=***, bypass=true"


def test_mask_parameter_key_boundaries():
    params = {"bypass": True, "passenger": 4, "compass": "north", "passing": False}
    assert sanitize_parameters(params) == params
    assert sanitize_parameters("https://host/?db%5Fpass=example") == "https://host/?db%5Fpass=***"


def test_sanitize_structured_and_embedded_parameters():
    value = {
        "submitted": '{"password": "hidden-secret", "count": 2}',
        "files": [
            {
                "source_yaml": "password: hidden-secret\ncount: 2",
                "effective_yaml": "password: hidden-secret\ncount: 4",
                "source": "https://user:pass@host/config?token=hidden-secret",
            }
        ],
        "env": [{"name": "AWS_SECRET_ACCESS_KEY", "value": "hidden-secret"}],
    }
    sanitized = sanitize_parameters(value)
    assert "hidden-secret" not in str(sanitized)
    assert "user:pass" not in str(sanitized)
    assert "count: 2" in sanitized["files"][0]["source_yaml"]
    assert "count: 4" in sanitized["files"][0]["effective_yaml"]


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
def test_progressive_snapshot_is_shared_across_retries_and_cleanup(session, create_task_instance, map_index):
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
        assert len(session.scalars(select(TaskParameterSnapshot).filter_by(**identity)).all()) == 1
        assert session.scalar(select(TaskParameterSnapshot).filter_by(**identity)).operator_yaml == original
        session.execute(delete(TaskInstance).where(TaskInstance.id == ti.id))
        session.commit()
        assert session.scalar(select(TaskParameterSnapshot).filter_by(**identity)) is None
    finally:
        clear_db_runs()


@pytest.mark.db_test
def test_recovered_execution_reuses_instance_yaml(session, create_task_instance):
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
        assert recovered.operator_yaml["source"] == "original_package"
        assert (
            session.scalar(select(TaskParameterSnapshot).filter_by(**identity)).operator_yaml["source"]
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
        assert write([file("third.yaml")]).operator_yaml == original
    finally:
        session.rollback()
        clear_db_runs()


@pytest.mark.db_test
@pytest.mark.parametrize("status", ["pending", "captured", "failed", "not_applicable"])
def test_complete_shared_yaml_ignores_later_actor_reports(session, create_task_instance, status):
    ti = create_task_instance(task_id="shared_yaml_complete", state=State.RUNNING)
    identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)
    component = {
        "status": "captured",
        "source": "ray_runtime",
        "collected_at": "2026-12-11T00:00:00Z",
        "files": [{"path": "first.yaml", "source": "package", "source_yaml": "count: 1", "effective": {}}],
    }

    def write(value):
        return store_task_parameters(
            task_instance=ti,
            payload=RayDashboardIngestionPayload.model_validate(
                {"try_number": ti.try_number, "parameter_snapshot": {**identity, "operator_yaml": value}}
            ),
            session=session,
        )

    saved = write(component)
    original, updated_at = saved.operator_yaml, saved.updated_at
    with (
        mock.patch("airflow.models.task_parameters.sanitize_parameters", autospec=True) as sanitize,
        mock.patch("airflow.models.task_parameters.parameter_fingerprint", autospec=True) as fingerprint,
        mock.patch.object(session, "flush", autospec=True) as flush,
    ):
        duplicate = write(
            {
                **component,
                "status": status,
                "error": "another actor failed",
                "effective": {"different": True},
                "files": [{**component["files"][0], "path": "other.yaml"}],
            }
        )
        sanitize.assert_not_called()
        fingerprint.assert_not_called()
        flush.assert_not_called()
    assert duplicate.operator_yaml == original
    assert duplicate.updated_at == updated_at
    assert not session.is_modified(duplicate)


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


@pytest.mark.db_test
@pytest.mark.parametrize("initial_status", ["pending", "failed"])
def test_retry_completes_instance_yaml_without_overwriting_saved_files(
    session, create_task_instance, initial_status
):
    ti = create_task_instance(task_id="complete_instance_yaml", state=State.RUNNING)
    ti.try_number = 1
    identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)
    original_file = {
        "path": "first.yaml",
        "source": "package",
        "source_yaml": "count: 1",
        "effective": {"count": 1},
    }

    def write(component):
        payload = RayDashboardIngestionPayload.model_validate(
            {"try_number": ti.try_number, "parameter_snapshot": {**identity, "operator_yaml": component}}
        )
        return store_task_parameters(task_instance=ti, payload=payload, session=session)

    metadata = {"source": "runtime", "collected_at": "2026-12-10T00:00:00Z"}
    first = write({**metadata, "status": initial_status, "files": [original_file], "error": "interrupted"})
    original_fingerprint = first.operator_yaml["files"][0]["fingerprint"]
    ti.try_number = 2
    completed = write(
        {
            **metadata,
            "status": "captured",
            "files": [
                {**original_file, "source_yaml": "count: 99", "effective": {"count": 99}},
                {
                    "path": "second.yaml",
                    "source": "package",
                    "source_yaml": "count: 2",
                    "effective": {"count": 2},
                },
            ],
        }
    )
    assert completed is first
    assert completed.operator_yaml["status"] == "captured"
    assert completed.operator_yaml["error"] is None
    assert [file["effective"]["count"] for file in completed.operator_yaml["files"]] == [1, 2]
    assert completed.operator_yaml["files"][0]["fingerprint"] == original_fingerprint
    assert len(session.scalars(select(TaskParameterSnapshot).filter_by(**identity)).all()) == 1


@pytest.mark.db_test
def test_retry_cannot_replace_runtime_json_or_captured_effective_configuration(session, create_task_instance):
    ti = create_task_instance(task_id="reject_retry_changes", state=State.RUNNING)
    ti.try_number = 1
    identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)
    component = {
        "status": "captured",
        "source": "submission",
        "collected_at": "2026-12-10T00:00:00Z",
        "submitted_present": True,
        "submitted": {"count": 2},
        "effective": {"count": 4},
    }

    def write(value):
        payload = RayDashboardIngestionPayload.model_validate(
            {"try_number": ti.try_number, "parameter_snapshot": {**identity, "dag_json": value}}
        )
        return store_task_parameters(task_instance=ti, payload=payload, session=session)

    saved = write(component)
    original = saved.dag_json.copy()
    ti.try_number = 2
    with pytest.raises(ParameterSnapshotConflict, match="parameter content differs"):
        write({**component, "submitted": {"count": 99}})
    with pytest.raises(ParameterSnapshotConflict, match="Effective parameter content differs"):
        write({**component, "effective": {"count": 99}})
    assert saved.dag_json == original


@pytest.mark.db_test
@pytest.mark.parametrize("initial_status", ["pending", "failed"])
def test_retry_completes_json_without_changing_already_saved_input(
    session, create_task_instance, initial_status
):
    ti = create_task_instance(task_id="complete_instance_json", state=State.RUNNING)
    ti.try_number = 1
    identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)

    def write(component):
        payload = RayDashboardIngestionPayload.model_validate(
            {"try_number": ti.try_number, "parameter_snapshot": {**identity, "dag_json": component}}
        )
        return store_task_parameters(task_instance=ti, payload=payload, session=session)

    component = {
        "status": initial_status,
        "source": "submission",
        "collected_at": "2026-12-10T00:00:00Z",
        "submitted_present": True,
        "submitted": {"count": 2},
        "effective": None,
        "error": "interrupted",
    }
    first = write(component)
    ti.try_number = 2
    with pytest.raises(ParameterSnapshotConflict, match="Submitted parameter"):
        write({**component, "submitted": {"count": 99}, "status": "captured", "effective": {"count": 4}})
    completed = write({**component, "status": "captured", "effective": {"count": 4}, "error": None})
    assert completed is first
    assert completed.dag_json["status"] == "captured"
    assert completed.dag_json["submitted"] == {"count": 2}
    assert completed.dag_json["effective"] == {"count": 4}
    assert completed.dag_json["error"] is None


@pytest.mark.db_test
def test_instance_snapshot_is_created_by_runtime_upload_not_by_trigger(session, create_task_instance):
    ti = create_task_instance(task_id="runtime_capture_only", state=State.RUNNING)
    identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)
    assert session.scalar(select(TaskParameterSnapshot).filter_by(**identity)) is None
    payload = RayDashboardIngestionPayload.model_validate(
        {
            "try_number": ti.try_number,
            "parameter_snapshot": {
                **identity,
                "dag_json": {
                    "status": "captured",
                    "source": "submission",
                    "collected_at": "2026-12-10T00:00:00Z",
                    "submitted_present": True,
                    "submitted": {"count": 2},
                    "effective": {"count": 4},
                },
            },
        }
    )
    saved = store_task_parameters(task_instance=ti, payload=payload, session=session)
    assert saved.dag_json["effective"] == {"count": 4}
    ti.dag_run.conf = {"json_conf": {"count": 99}}
    ti.try_number += 1
    session.flush()
    session.expire(saved)
    assert saved.dag_json["submitted"] == {"count": 2}
    assert "try_number" not in TaskParameterSnapshot.__table__.columns


@pytest.mark.db_test
@pytest.mark.parametrize("initial_status", ["pending", "failed", "captured"])
@pytest.mark.parametrize("submitted", [{"count": 1}, {}, [], False, 0, ""])
def test_saved_submitted_without_presence_flag_cannot_be_replaced(
    session, create_task_instance, initial_status, submitted
):
    ti = create_task_instance(task_id="omitted_presence", state=State.RUNNING)
    ti.try_number = 1
    identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)
    component = {
        "status": initial_status,
        "source": "runtime",
        "collected_at": "2026-12-11T00:00:00Z",
        "submitted": submitted,
        "effective": {"count": 2} if initial_status == "captured" else None,
    }

    def write(value):
        payload = RayDashboardIngestionPayload.model_validate(
            {"try_number": ti.try_number, "parameter_snapshot": {**identity, "dag_json": value}}
        )
        return store_task_parameters(task_instance=ti, payload=payload, session=session)

    saved = write(component)
    session.commit()
    session.expire(saved)
    original_fingerprint = saved.dag_json["fingerprint"]
    ti.try_number = 2
    for replacement in (
        {"submitted": {"count": 99}},
        {"submitted_present": True, "submitted": {"count": 99}},
        {"submitted_present": False, "submitted": submitted},
    ):
        with pytest.raises(ParameterSnapshotConflict, match="Submitted parameter"):
            write({**component, **replacement, "status": "captured", "effective": {"count": 2}})
        assert saved.dag_json["submitted"] == submitted
        assert saved.dag_json["fingerprint"] == original_fingerprint
    completed = write(
        {**component, "status": "captured", "effective": {"count": 2}, "submitted_present": True}
    )
    session.flush()
    session.expire(completed)
    assert completed.dag_json["status"] == "captured"
    assert completed.dag_json["submitted"] == submitted
    assert type(completed.dag_json["submitted"]) is type(submitted)
    assert completed.dag_json["effective"] == {"count": 2}


@pytest.mark.db_test
@pytest.mark.parametrize("initial_status", ["pending", "failed"])
@pytest.mark.parametrize("effective", [{"count": 1}, {}])
def test_yaml_component_effective_cannot_be_replaced_during_completion(
    session, create_task_instance, initial_status, effective
):
    ti = create_task_instance(task_id="yaml_component_effective", state=State.RUNNING)
    ti.try_number = 1
    identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)
    file = {"path": "first.yaml", "source": "package", "source_yaml": "count: 1", "effective": {"count": 1}}
    component = {
        "status": initial_status,
        "source": "runtime",
        "collected_at": "2026-12-11T00:00:00Z",
        "effective": effective,
        "files": [file],
    }

    def write(value):
        payload = RayDashboardIngestionPayload.model_validate(
            {"try_number": ti.try_number, "parameter_snapshot": {**identity, "operator_yaml": value}}
        )
        return store_task_parameters(task_instance=ti, payload=payload, session=session)

    saved = write(component)
    session.commit()
    ti.try_number = 2
    with pytest.raises(ParameterSnapshotConflict, match="Effective parameter"):
        write({**component, "status": "captured", "effective": {"count": 99}})
    session.expire(saved)
    assert saved.operator_yaml["effective"] == effective
    completed = write(
        {
            **component,
            "status": "captured",
            "effective": None,
            "files": [
                {**file, "effective": {"count": 99}},
                {**file, "path": "second.yaml", "source_yaml": "count: 2", "effective": {"count": 2}},
            ],
        }
    )
    session.flush()
    session.expire(completed)
    assert completed.operator_yaml["status"] == "captured"
    assert completed.operator_yaml["effective"] == effective
    assert [entry["effective"]["count"] for entry in completed.operator_yaml["files"]] == [1, 2]


@pytest.mark.db_test
@pytest.mark.parametrize("initial_status", ["pending", "failed"])
def test_duplicate_yaml_files_can_fill_missing_component_effective(
    session, create_task_instance, initial_status
):
    ti = create_task_instance(task_id="yaml_fill_effective", state=State.RUNNING)
    identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)
    component = {
        "status": initial_status,
        "source": "runtime",
        "collected_at": "2026-12-11T00:00:00Z",
        "files": [
            {"path": "first.yaml", "source": "package", "source_yaml": "count: 1", "effective": {"count": 1}}
        ],
    }

    def write(value):
        payload = RayDashboardIngestionPayload.model_validate(
            {"try_number": ti.try_number, "parameter_snapshot": {**identity, "operator_yaml": value}}
        )
        return store_task_parameters(task_instance=ti, payload=payload, session=session)

    saved = write(component)
    ti.try_number += 1
    completed = write({**component, "status": "pending", "effective": {"count": 2}})
    assert completed is saved
    assert completed.operator_yaml["effective"] == {"count": 2}
    assert completed.operator_yaml["files"][0]["effective"] == {"count": 1}
