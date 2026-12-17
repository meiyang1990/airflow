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

import asyncio
import json
import socket
import time
from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from unittest import mock
from uuid import UUID, uuid4

import httpx
import pytest
import uuid6
import uvicorn
from fastapi import Request
from opentelemetry import trace as otel_trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from sqlalchemy import func, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session
from sqlalchemy.orm.exc import StaleDataError

from airflow._shared.observability.traces import OverrideableRandomIdGenerator
from airflow._shared.timezones import timezone
from airflow.api_fastapi.app import create_app
from airflow.api_fastapi.auth.tokens import JWTValidator
from airflow.api_fastapi.execution_api import app as execution_api_app, ray_dashboard_session
from airflow.api_fastapi.execution_api.app import lifespan
from airflow.api_fastapi.execution_api.datamodels.ray_dashboard import RayDashboardIngestionPayload
from airflow.api_fastapi.execution_api.datamodels.token import TIToken
from airflow.api_fastapi.execution_api.routes.task_instances import _emit_task_span
from airflow.api_fastapi.execution_api.security import _jwt_bearer
from airflow.exceptions import AirflowSkipException
from airflow.models import RenderedTaskInstanceFields, TaskReschedule, Trigger
from airflow.models.asset import AssetActive, AssetAliasModel, AssetEvent, AssetModel
from airflow.models.log import Log
from airflow.models.ray_dashboard import (
    RAY_DASHBOARD_PROGRESS_MAX_STAGE_SUMMARIES,
    RayDashboardMetricSample,
    RayDashboardSnapshot,
    get_ray_dashboard_task_instance,
)
from airflow.models.task_parameters import TaskParameterSnapshot, store_task_parameters
from airflow.models.taskinstance import TaskInstance
from airflow.models.taskinstancehistory import TaskInstanceHistory
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, TaskGroup, TriggerRule, task, task_group
from airflow.utils.state import DagRunState, State, TaskInstanceState, TerminalTIState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_dags,
    clear_db_logs,
    clear_db_runs,
    clear_db_serialized_dags,
    clear_rendered_ti_fields,
)

if TYPE_CHECKING:
    from airflow.sdk.api.client import Client

    from tests_common.pytest_plugin import DagMaker

pytestmark = pytest.mark.db_test


DEFAULT_START_DATE = timezone.parse("2024-10-31T11:00:00Z")
DEFAULT_END_DATE = timezone.parse("2024-10-31T12:00:00Z")
DEFAULT_RENDERED_MAP_INDEX = "test rendered map index"


def _where_column_keys(statement) -> set[str]:
    whereclause = getattr(statement, "whereclause", None)
    if whereclause is None:
        return set()

    keys: set[str] = set()
    stack = [whereclause]
    while stack:
        clause = stack.pop()
        left = getattr(clause, "left", None)
        if left is not None and getattr(left, "key", None) is not None:
            keys.add(left.key)
        stack.extend(clause.get_children())
    return keys


def _is_task_instance_update(statement) -> bool:
    return getattr(statement, "is_update", False) and statement.table.name == TaskInstance.__table__.name


def _is_select_for_update(statement) -> bool:
    return getattr(statement, "is_select", False) and "FOR UPDATE" in str(statement.compile()).upper()


def _create_asset_aliases(session, num: int = 2) -> None:
    asset_aliases = [
        AssetAliasModel(
            id=i,
            name=f"simple{i}",
            group="alias",
        )
        for i in range(1, 1 + num)
    ]
    session.add_all(asset_aliases)
    session.commit()


@pytest.fixture
def _use_real_jwt_bearer(exec_app):
    """Remove the mock jwt_bearer override so the real JWTBearer.__call__ runs."""
    from airflow.api_fastapi.execution_api.security import _jwt_bearer

    exec_app.dependency_overrides.pop(_jwt_bearer, None)


@pytest.mark.usefixtures("_use_real_jwt_bearer")
def test_id_matches_sub_claim(client, session, create_task_instance):
    """Test that scope validation (ti:self) is enforced at the router level."""
    ti = create_task_instance(
        task_id="test_ti_run_state_conflict_if_not_queued",
        state="queued",
    )
    session.commit()

    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": str(ti.id),
        "scope": "execution",
    }
    lifespan.registry.register_value(JWTValidator, validator)

    payload = {
        "state": "running",
        "hostname": "random-hostname",
        "unixname": "random-unixname",
        "pid": 100,
        "start_date": "2024-10-31T12:00:00Z",
    }

    resp = client.patch("/execution/task-instances/9c230b40-da03-451d-8bd7-be30471be383/run", json=payload)
    assert resp.status_code == 403
    validator.avalidated_claims.reset_mock()

    resp = client.patch(f"/execution/task-instances/{ti.id}/run", json=payload)
    assert resp.status_code == 200, resp.json()
    validator.avalidated_claims.assert_awaited()


def _set_ray_dashboard_ingestion_token(exec_app, ti, **claim_overrides):
    async def mock_jwt_bearer(request: Request):
        claims = {
            "sub": str(ti.id),
            "scope": "execution",
            "ray_dashboard_ingestion": True,
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
            "try_number": ti.try_number,
        }
        claims.update(claim_overrides)
        return TIToken(id=ti.id, claims=claims)

    exec_app.dependency_overrides[_jwt_bearer] = mock_jwt_bearer


@pytest.fixture
def fixed_dashboard_token():
    with conf_vars({("api_auth", "ray_dashboard_ingestion_token"): "fixed-test-token"}):
        yield


class TestRayDashboardIngestion:
    @pytest.mark.usefixtures("fixed_dashboard_token", "_use_real_jwt_bearer")
    @pytest.mark.parametrize("api_version", ["2026-12-10", "2026-12-12"])
    def test_one_report_uses_one_write_slot(self, client, session, create_task_instance, api_version):
        ti = create_task_instance(task_id="single_slot", state=State.RUNNING)
        session.commit()
        slots = ray_dashboard_session._write_slots
        assert slots.acquire(blocking=False)
        try:
            with mock.patch.object(
                ray_dashboard_session,
                "_create_dashboard_session",
                wraps=ray_dashboard_session._create_dashboard_session,
            ) as opened:
                response = client.post(
                    f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
                    headers={"Authorization": "Bearer fixed-test-token", "Airflow-API-Version": api_version},
                    json={"try_number": ti.try_number, "sections": []},
                )
                assert response.status_code == 201, response.text
                opened.assert_called_once_with()
        finally:
            slots.release()

    @pytest.mark.parametrize("streaming", [False, True])
    def test_ray_report_limit_precedes_json_parsing(self, client, monkeypatch, streaming):
        monkeypatch.setattr(execution_api_app, "RAY_REPORT_MAX_BYTES", 32)
        url = f"/execution/task-instances/{uuid4()}/ray-dashboard/ingest"
        headers = {"Content-Type": "application/json"}
        # Invalid JSON distinguishes a parser response from an early size rejection.
        for size, expected in ((32, 422), (33, 413)):
            chunks = [b"x" * 16, b"x" * (size - 16)]
            content = iter(chunks) if streaming else b"".join(chunks)
            assert client.post(url, content=content, headers=headers).status_code == expected

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("fixed_dashboard_token")
    async def test_liveness_during_actor_reports(self, session, create_task_instance):
        ti = create_task_instance(task_id="actor_probe", state=State.RUNNING)
        session.commit()
        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
        payload = {
            "try_number": ti.try_number,
            "parameter_snapshot": {
                "dag_id": ti.dag_id,
                "run_id": ti.run_id,
                "task_id": ti.task_id,
                "map_index": ti.map_index,
                "operator_yaml": {
                    "status": "pending",
                    "source": "ray_runtime",
                    "files": [],
                    "collected_at": "2026-12-11T00:00:00Z",
                },
            },
        }
        # Real HTTP connections share one server event loop, as in one production worker.
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            server = uvicorn.Server(uvicorn.Config(create_app(), access_log=False))
            serving = asyncio.create_task(server.serve(sockets=[sock]))
            try:
                async with asyncio.timeout(30):
                    while not server.started:
                        await asyncio.sleep(0.01)
                base = f"http://127.0.0.1:{sock.getsockname()[1]}"
                async with httpx.AsyncClient(base_url=base, timeout=10, trust_env=False) as http:

                    async def actor():
                        return [
                            (
                                await http.post(
                                    url, json=payload, headers={"Authorization": "Bearer fixed-test-token"}
                                )
                            ).status_code
                            for _ in range(4)
                        ]

                    reports = asyncio.gather(*(actor() for _ in range(32)))
                    probes = []
                    while not reports.done():
                        start = time.monotonic()
                        response = await http.get("/livez", timeout=5)
                        probes.append(time.monotonic() - start)
                        assert response.status_code == 204
                        await asyncio.sleep(0.02)
                    codes = [code for actor_codes in await reports for code in actor_codes]
                    assert set(codes) == {201, 503}
                    assert len(probes) >= 2
                    assert max(probes) < 5
                    print(
                        f"actor reports: {codes.count(201)} accepted, {codes.count(503)} busy; "
                        f"probes: {len(probes)}, max {max(probes):.3f}s"
                    )
            finally:
                server.should_exit = True
                await serving

    def teardown_method(self):
        clear_db_runs()

    @pytest.mark.backend("postgres")
    @pytest.mark.usefixtures("fixed_dashboard_token")
    @pytest.mark.parametrize("api_version", ["2026-12-10", "2026-12-11"])
    def test_dashboard_lock_wait_is_bounded_for_all_writers(
        self, client, exec_app, session, create_task_instance, api_version
    ):
        ti = create_task_instance(task_id="dashboard_lock_timeout", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        url = f"/execution/task-instances/{ti.id}/ray-dashboard"
        headers = {"Airflow-API-Version": api_version, "Authorization": "Bearer fixed-test-token"}
        body = {"try_number": ti.try_number, "sections": [{"section": "progress", "payload": {"done": 1}}]}
        response = client.post(url + "/ingest", json=body, headers=headers)
        assert response.status_code == 201, response.json()
        dashboard_id = UUID(response.json()["dashboard_id"])
        from airflow.models.ray_dashboard import RayDashboardTaskInstance

        with Session(bind=session.get_bind()) as holder:
            holder.scalar(
                select(RayDashboardTaskInstance)
                .where(RayDashboardTaskInstance.id == dashboard_id)
                .with_for_update()
            )
            for method, suffix, payload in (
                ("post", "/ingest", body),
                ("put", "", {"status": "RUNNING"}),
                ("post", "/snapshots", {"section": "progress", "payload": {"done": 2}}),
                ("post", "/metrics", {"samples": []}),
            ):
                started = time.monotonic()
                response = getattr(client, method)(
                    url + suffix, json=payload, headers=headers if suffix == "/ingest" else {}
                )
                assert response.status_code == 503, response.json()
                assert time.monotonic() - started < 2
                assert response.headers["Retry-After"] == "1"
            holder.rollback()
        assert client.post(url + "/ingest", json=body, headers=headers).status_code == 201

    @pytest.mark.usefixtures("fixed_dashboard_token", "_use_real_jwt_bearer")
    @pytest.mark.parametrize("api_version", ["2026-12-10", "2026-12-11"])
    @pytest.mark.parametrize("yaml_status", [None, "pending", "captured", "failed"])
    def test_admission_rejects_before_opening_a_database_session(
        self, client, exec_app, session, create_task_instance, api_version, yaml_status
    ):
        ti = create_task_instance(task_id="ingestion_admission", state=State.RUNNING)
        session.commit()
        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
        body = {"try_number": ti.try_number, "sections": []}
        headers = {"Airflow-API-Version": api_version, "Authorization": "Bearer fixed-test-token"}
        if yaml_status is not None:
            body["parameter_snapshot"] = {
                "dag_id": ti.dag_id,
                "run_id": ti.run_id,
                "task_id": ti.task_id,
                "map_index": ti.map_index,
                "operator_yaml": {
                    "status": yaml_status,
                    "source": "ray_runtime",
                    "collected_at": "2026-12-11T00:00:00Z",
                    "files": [],
                },
            }
        slots = ray_dashboard_session._write_slots
        assert slots.acquire(blocking=False)
        assert slots.acquire(blocking=False)
        try:
            with mock.patch.object(
                ray_dashboard_session, "_create_dashboard_session", autospec=True
            ) as create_session:
                response = client.post(url, json=body, headers=headers)
                assert response.status_code == 503, response.json()
                assert response.headers["Retry-After"] == "1"
            create_session.assert_not_called()
        finally:
            slots.release()
            slots.release()
        assert client.post(url, json=body, headers=headers).status_code == 201

    @pytest.mark.parametrize("status", ["pending", "captured", "failed"])
    def test_complete_yaml_is_idempotent_and_obeys_admission(
        self, client, exec_app, session, create_task_instance, status
    ):
        ti = create_task_instance(task_id="shared_yaml_actor", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)
        body = {
            "try_number": ti.try_number,
            "parameter_snapshot": {
                **identity,
                "operator_yaml": {
                    "status": "captured",
                    "source": "ray_runtime",
                    "collected_at": "2026-12-11T00:00:00Z",
                    "files": [
                        {
                            "source": "package",
                            "path": "first.yaml",
                            "source_yaml": "count: 1",
                            "effective": {},
                        }
                    ],
                },
            },
        }
        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
        assert client.post(url, json=body).status_code == 201
        stored = session.scalar(select(TaskParameterSnapshot).filter_by(**identity))
        original, updated_at = stored.operator_yaml, stored.updated_at
        body["parameter_snapshot"]["operator_yaml"].update(
            status=status, error="another actor failed", files=[]
        )
        slots = ray_dashboard_session._write_slots
        assert slots.acquire(blocking=False)
        assert slots.acquire(blocking=False)
        try:
            with mock.patch.object(
                ray_dashboard_session, "_create_dashboard_session", autospec=True
            ) as create_session:
                response = client.post(url, json=body)
                assert response.status_code == 503, response.json()
                assert response.headers["Retry-After"] == "1"
                create_session.assert_not_called()
        finally:
            slots.release()
            slots.release()
        with mock.patch("airflow.models.task_parameters.sanitize_parameters", autospec=True) as sanitize:
            response = client.post(url, json=body)
            assert response.status_code == 201, response.json()
            sanitize.assert_not_called()
        # A completed snapshot must still enforce the current attempt and identity.
        assert client.post(url, json={**body, "try_number": ti.try_number + 1}).status_code == 403
        body["parameter_snapshot"]["task_id"] = "other-task"
        assert client.post(url, json=body).status_code == 403
        session.expire_all()
        assert stored.operator_yaml == original
        assert stored.updated_at == updated_at

    def test_parameter_cas_retries_preserve_concurrent_files(
        self, client, exec_app, session, create_task_instance
    ):
        ti = create_task_instance(task_id="parameter_cas", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)

        def body(path):
            return {
                "try_number": ti.try_number,
                "parameter_snapshot": {
                    **identity,
                    "operator_yaml": {
                        "status": "pending",
                        "source": "ray_runtime",
                        "collected_at": "2026-12-11T00:00:00Z",
                        "files": [
                            {
                                "source": "package",
                                "path": path,
                                "source_yaml": "count: 1",
                                "effective": {"count": 1},
                            }
                        ],
                    },
                },
            }

        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
        assert client.post(url, json=body("initial.yaml")).status_code == 201
        # Also exercise a clock that is behind the stored CAS version.
        future_version = timezone.utcnow() + timedelta(days=1)
        initial = session.scalar(select(TaskParameterSnapshot).filter_by(**identity))
        initial.updated_at = future_version
        session.commit()
        with Session(bind=session.get_bind()) as stale, Session(bind=session.get_bind()) as winner:
            old = stale.scalar(select(TaskParameterSnapshot).filter_by(**identity))
            assert old is not None
            store_task_parameters(
                task_instance=ti, payload=RayDashboardIngestionPayload(**body("winner.yaml")), session=winner
            )
            winner.commit()
            with pytest.raises(StaleDataError):
                store_task_parameters(
                    task_instance=ti,
                    payload=RayDashboardIngestionPayload(**body("retry.yaml")),
                    session=stale,
                )
            stale.rollback()
        with mock.patch(
            "airflow.api_fastapi.execution_api.routes.task_instances.store_task_parameters",
            side_effect=StaleDataError("Concurrent parameter update"),
        ):
            response = client.post(url, json=body("retry.yaml"))
            assert response.status_code == 503, response.json()
            assert response.headers["Retry-After"] == "1"
        assert client.post(url, json=body("retry.yaml")).status_code == 201
        session.expire_all()
        stored = session.scalar(select(TaskParameterSnapshot).filter_by(**identity))
        assert stored.updated_at > future_version
        assert {file["path"] for file in stored.operator_yaml["files"]} == {
            "initial.yaml",
            "winner.yaml",
            "retry.yaml",
        }

    @pytest.mark.backend("postgres")
    def test_duplicate_parameters_do_not_lock_the_task_row(
        self, client, exec_app, session, create_task_instance
    ):
        ti = create_task_instance(task_id="parameter_no_task_lock", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        body = {
            "try_number": ti.try_number,
            "parameter_snapshot": {
                "dag_id": ti.dag_id,
                "run_id": ti.run_id,
                "task_id": ti.task_id,
                "map_index": ti.map_index,
                "operator_yaml": {
                    "status": "pending",
                    "source": "ray_runtime",
                    "collected_at": "2026-12-11T00:00:00Z",
                    "files": [
                        {
                            "source": "package",
                            "path": "same.yaml",
                            "source_yaml": "count: 1",
                            "effective": {"count": 1},
                        }
                    ],
                },
            },
        }
        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
        first = client.post(url, json=body)
        assert first.status_code == 201, first.json()
        with Session(bind=session.get_bind()) as holder:
            holder.scalar(select(TaskInstance).where(TaskInstance.id == ti.id).with_for_update())
            response = client.post(url, json=body)
            assert response.status_code == 201, response.json()
            assert response.json() == first.json()
            holder.rollback()

    @pytest.mark.backend("postgres")
    def test_attempt_change_before_commit_rolls_back_parameter_writes(
        self, client, exec_app, session, create_task_instance
    ):
        ti = create_task_instance(task_id="attempt_changes_while_ingesting", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        ti_id, old_try = ti.id, ti.try_number
        identity = dict(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index)

        def advance_attempt(**kwargs):
            result = store_task_parameters(**kwargs)
            with Session(bind=session.get_bind()) as advance:
                advance.execute(
                    update(TaskInstance).where(TaskInstance.id == ti_id).values(try_number=old_try + 1)
                )
                advance.commit()
            return result

        with mock.patch(
            "airflow.api_fastapi.execution_api.routes.task_instances.store_task_parameters",
            side_effect=advance_attempt,
        ):
            response = client.post(
                f"/execution/task-instances/{ti_id}/ray-dashboard/ingest",
                json={
                    "try_number": old_try,
                    "parameter_snapshot": {
                        **identity,
                        "dag_json": {
                            "status": "captured",
                            "source": "submission",
                            "collected_at": "2026-12-11T00:00:00Z",
                            "effective": {"count": 1},
                        },
                    },
                },
            )
        assert response.status_code == 403, response.json()
        session.expire_all()
        assert session.scalar(select(TaskParameterSnapshot).filter_by(**identity)) is None

    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.usefixtures("_use_real_jwt_bearer")
    @pytest.mark.parametrize("api_version", ["2026-12-10", "2026-12-11"])
    def test_busy_task_does_not_queue_ingestion_or_block_other_tasks(
        self, client, session, create_task_instance, api_version
    ):
        busy = create_task_instance(task_id="busy_ingestion", state=State.RUNNING)
        other = create_task_instance(dag_id="other_dag", task_id="other_ingestion", state=State.RUNNING)
        session.commit()
        busy_id, other_id = busy.id, other.id
        body = {"try_number": busy.try_number, "sections": [{"section": "progress", "payload": {"done": 1}}]}
        other_body = {**body, "try_number": other.try_number}
        headers = {"Airflow-API-Version": api_version, "Authorization": "Bearer fixed-test-token"}
        url = f"/execution/task-instances/{busy_id}/ray-dashboard/ingest"
        with conf_vars({("api_auth", "ray_dashboard_ingestion_token"): "fixed-test-token"}):
            with Session(bind=session.get_bind()) as lock_session:
                lock_session.scalar(select(TaskInstance).where(TaskInstance.id == busy_id).with_for_update())
                started = time.monotonic()
                response = client.post(url, json=body, headers=headers)
                assert response.status_code == 503, response.json()
                assert response.headers["Retry-After"] == "1"
                assert time.monotonic() - started < 5
                response = client.post(
                    f"/execution/task-instances/{other_id}/ray-dashboard/ingest",
                    json=other_body,
                    headers=headers,
                )
                assert response.status_code == 201, response.json()
                lock_session.rollback()
            response = client.post(url, json=body, headers=headers)
            assert response.status_code == 201, response.json()
            body["try_number"] += 1
            assert client.post(url, json=body, headers=headers).status_code == 403

    def test_parameter_snapshot_is_immutable_and_does_not_create_dashboard(
        self, client, exec_app, session, create_task_instance
    ):
        ti = create_task_instance(task_id="parameter_snapshot", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        identity = {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
        }
        component = {
            "status": "captured",
            "collected_at": "2026-12-10T00:00:00Z",
            "source": "submission",
            "submitted_present": True,
            "submitted": {"password": "hidden-secret", "count": 2},
            "effective": {"count": 2},
        }
        body = {"try_number": ti.try_number, "parameter_snapshot": {**identity, "dag_json": component}}
        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
        for _ in range(2):
            response = client.post(url, json=body)
            assert response.status_code == 201, response.json()
        snapshot = session.scalar(select(TaskParameterSnapshot).filter_by(**identity))
        assert snapshot.dag_json["submitted"]["password"] == "***"
        assert snapshot.dag_json["effective"] == {"count": 2}
        assert get_ray_dashboard_task_instance(**identity, try_number=ti.try_number, session=session) is None
        component["collected_at"] = "2026-12-10T01:00:00Z"
        assert client.post(url, json=body).status_code == 201
        component["effective"]["count"] = 3
        assert client.post(url, json=body).status_code == 409
        session.expire_all()
        assert session.scalar(select(TaskParameterSnapshot).filter_by(**identity)).dag_json["effective"] == {
            "count": 2
        }

    @pytest.mark.parametrize("invalid", ["identity", "attempt", "size"])
    def test_parameter_snapshot_rejects_invalid_input(
        self, client, exec_app, session, create_task_instance, invalid
    ):
        ti = create_task_instance(task_id="invalid_parameters", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        identity = {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
        }
        component = {
            "status": "captured",
            "collected_at": "2026-12-10T00:00:00Z",
            "source": "submission",
            "effective": {},
        }
        body = {"try_number": ti.try_number, "parameter_snapshot": {**identity, "dag_json": component}}
        if invalid == "identity":
            body["parameter_snapshot"]["task_id"] = "another_task"
        elif invalid == "attempt":
            body["try_number"] += 1
        else:
            component["effective"] = {"oversized": "x" * (1024 * 1024)}
        response = client.post(f"/execution/task-instances/{ti.id}/ray-dashboard/ingest", json=body)
        assert response.status_code == (422 if invalid == "size" else 403), response.json()

    @pytest.mark.usefixtures("_use_real_jwt_bearer")
    def test_fixed_token_ingests_parameters_without_jwt_secret(self, client, session, create_task_instance):
        ti = create_task_instance(task_id="fixed_token_parameters", state=State.RUNNING)
        session.commit()
        identity = {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
        }
        with conf_vars(
            {
                ("api_auth", "ray_dashboard_ingestion_token"): "fixed-test-token",
                ("api_auth", "jwt_secret"): "",
                ("api_auth", "jwt_private_key_path"): "",
            }
        ):
            response = client.post(
                f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
                headers={"Authorization": "Bearer fixed-test-token"},
                json={
                    "try_number": ti.try_number,
                    "parameter_snapshot": {
                        **identity,
                        "dag_json": {
                            "status": "captured",
                            "collected_at": "2026-12-10T00:00:00Z",
                            "source": "submission",
                            "effective": {"count": 2},
                        },
                    },
                },
            )
        assert response.status_code == 201, response.json()
        assert session.scalar(select(TaskParameterSnapshot).filter_by(**identity)).dag_json["effective"] == {
            "count": 2
        }

    @pytest.mark.usefixtures("_use_real_jwt_bearer")
    @pytest.mark.parametrize("api_version", ["2026-12-10", "2026-12-11"])
    @pytest.mark.parametrize("initial_status", ["pending", "failed"])
    def test_parameter_snapshot_retries_complete_one_instance_record(
        self, client, session, create_task_instance, api_version, initial_status
    ):
        with conf_vars(
            {
                ("api_auth", "ray_dashboard_ingestion_token"): "fixed-test-token",
                ("api_auth", "jwt_secret"): "",
                ("api_auth", "jwt_private_key_path"): "",
            }
        ):
            ti = create_task_instance(task_id="instance_capture_retry", state=State.RUNNING)
            ti.try_number = 1
            session.commit()
            identity = {
                "dag_id": ti.dag_id,
                "run_id": ti.run_id,
                "task_id": ti.task_id,
                "map_index": ti.map_index,
            }
            file = {
                "source": "package",
                "path": "first.yaml",
                "source_yaml": "count: 1",
                "effective": {"count": 1},
            }
            component = {
                "status": initial_status,
                "collected_at": "2026-12-10T00:00:00Z",
                "source": "runtime",
                "files": [file],
            }
            url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
            body = {"try_number": 1, "parameter_snapshot": {**identity, "operator_yaml": component}}
            headers = {"Airflow-API-Version": api_version, "Authorization": "Bearer fixed-test-token"}
            first = client.post(url, json=body, headers=headers)
            assert first.status_code == 201, first.json()
            ti.try_number = 2
            session.commit()
            body["try_number"] = 2
            body["parameter_snapshot"]["operator_yaml"] = {
                **component,
                "status": "captured",
                "files": [
                    {**file, "source_yaml": "count: 99", "effective": {"count": 99}},
                    {**file, "path": "second.yaml", "source_yaml": "count: 2", "effective": {"count": 2}},
                ],
            }
            completed = client.post(url, json=body, headers=headers)
            assert completed.status_code == 201, completed.json()
            session.expire_all()
            records = session.scalars(select(TaskParameterSnapshot).filter_by(**identity)).all()
            assert len(records) == 1
            assert records[0].operator_yaml["status"] == "captured"
            assert [file["effective"]["count"] for file in records[0].operator_yaml["files"]] == [1, 2]
            body["try_number"] = 1
            assert client.post(url, json=body, headers=headers).status_code == 403

    @pytest.mark.usefixtures("_use_real_jwt_bearer")
    @pytest.mark.parametrize("api_version", ["2026-12-10", "2026-12-11"])
    @pytest.mark.parametrize(
        ("component_key", "field"), [("dag_json", "submitted"), ("operator_yaml", "effective")]
    )
    def test_retry_cannot_overwrite_saved_component_values(
        self, client, session, create_task_instance, api_version, component_key, field
    ):
        with conf_vars(
            {
                ("api_auth", "ray_dashboard_ingestion_token"): "fixed-test-token",
                ("api_auth", "jwt_secret"): "",
                ("api_auth", "jwt_private_key_path"): "",
            }
        ):
            ti = create_task_instance(task_id="component_field_protection", state=State.RUNNING)
            ti.try_number = 1
            session.commit()
            identity = {
                "dag_id": ti.dag_id,
                "run_id": ti.run_id,
                "task_id": ti.task_id,
                "map_index": ti.map_index,
            }
            component = {
                "status": "failed",
                "source": "runtime",
                "collected_at": "2026-12-11T00:00:00Z",
                field: {"count": 1},
            }
            headers = {"Airflow-API-Version": api_version, "Authorization": "Bearer fixed-test-token"}
            url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
            body = {"try_number": 1, "parameter_snapshot": {**identity, component_key: component}}
            first = client.post(url, json=body, headers=headers)
            assert first.status_code == 201, first.json()
            ti.try_number = 2
            session.commit()
            body["try_number"] = 2
            body["parameter_snapshot"][component_key] = {
                **component,
                "status": "captured",
                field: {"count": 99},
            }
            rejected = client.post(url, json=body, headers=headers)
            assert rejected.status_code == 409, rejected.json()
            session.expire_all()
            snapshot = session.scalar(select(TaskParameterSnapshot).filter_by(**identity))
            assert getattr(snapshot, component_key)[field] == {"count": 1}
            assert getattr(snapshot, component_key)["status"] == "failed"
            completion = {"status": "captured", "source": "runtime", "collected_at": "2026-12-11T00:00:00Z"}
            if component_key == "dag_json":
                completion["effective"] = {"count": 4}
            else:
                completion["files"] = [
                    {
                        "path": "new.yaml",
                        "source": "package",
                        "source_yaml": "count: 2",
                        "effective": {"count": 2},
                    }
                ]
            body["parameter_snapshot"][component_key] = completion
            completed = client.post(url, json=body, headers=headers)
            assert completed.status_code == 201, completed.json()
            session.expire_all()
            snapshot = session.scalar(select(TaskParameterSnapshot).filter_by(**identity))
            saved = getattr(snapshot, component_key)
            assert saved[field] == {"count": 1}
            assert saved["status"] == "captured"
            if component_key == "dag_json":
                assert saved["effective"] == {"count": 4}
            else:
                assert saved["files"][0]["effective"] == {"count": 2}
            assert len(session.scalars(select(TaskParameterSnapshot).filter_by(**identity)).all()) == 1

    def test_previous_ingestion_version_accepts_legacy_payload(
        self, client, exec_app, session, create_task_instance
    ):
        ti = create_task_instance(task_id="legacy_parameter_ingestion", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        with conf_vars({("api_auth", "ray_dashboard_ingestion_token"): "fixed-test-token"}):
            response = client.post(
                f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
                headers={"Airflow-API-Version": "2026-12-08", "Authorization": "Bearer fixed-test-token"},
                json={"try_number": ti.try_number, "sections": []},
            )
        assert response.status_code == 201, response.json()

    @pytest.mark.parametrize("different_content", [False, True])
    def test_actor_yaml_requests_return_existing_snapshot_without_processing(
        self, client, exec_app, session, create_task_instance, different_content
    ):
        ti = create_task_instance(task_id="existing_actor_yaml", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        file = {
            "path": "config.yaml",
            "source": "package",
            "source_yaml": "count: 1",
            "effective": {"count": 1},
        }
        body = {
            "try_number": ti.try_number,
            "parameter_snapshot": {
                "dag_id": ti.dag_id,
                "run_id": ti.run_id,
                "task_id": ti.task_id,
                "map_index": ti.map_index,
                "operator_yaml": {
                    "status": "pending",
                    "source": "ray_runtime",
                    "collected_at": "2026-12-10T00:00:00Z",
                    "files": [file],
                },
            },
        }
        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
        initial = client.post(url, json=body)
        assert initial.status_code == 201, initial.json()
        if different_content:
            file.update(source_yaml="count: 999", effective={"count": 999}, fingerprint="0" * 64)
        with (
            mock.patch("airflow.models.task_parameters.sanitize_parameters", autospec=True) as sanitize,
            mock.patch("airflow.models.task_parameters.parameter_fingerprint", autospec=True) as fingerprint,
        ):
            for _ in range(10):
                duplicate = client.post(url, json=body)
                assert duplicate.status_code == 201, duplicate.json()
                assert duplicate.json() == initial.json()
            sanitize.assert_not_called()
            fingerprint.assert_not_called()
        session.expire_all()
        stored = session.scalar(
            select(TaskParameterSnapshot).filter_by(
                dag_id=ti.dag_id,
                run_id=ti.run_id,
                task_id=ti.task_id,
                map_index=ti.map_index,
            )
        )
        assert len(stored.operator_yaml["files"]) == 1
        assert stored.operator_yaml["files"][0]["effective"] == {"count": 1}

    def test_parameter_yaml_is_persisted_before_actor_result_and_survives_failure(
        self, client, exec_app, session, create_task_instance
    ):
        ti = create_task_instance(task_id="pre_execution_parameters", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        identity = {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
        }
        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
        for path in ("stage1.yaml", "stage2.yaml"):
            component = {
                "status": "pending",
                "source": "ray_runtime",
                "collected_at": "2026-12-10T00:00:00Z",
                "files": [
                    {"path": path, "source": "package", "source_yaml": "count: 1", "effective": {"count": 1}}
                ],
            }
            response = client.post(
                url,
                json={
                    "try_number": ti.try_number,
                    "parameter_snapshot": {**identity, "operator_yaml": component},
                },
            )
            assert response.status_code == 201, response.json()
        # The driver reports failure without needing a live Actor or repeating its files.
        terminal = {
            "status": "failed",
            "source": "ray_runtime",
            "collected_at": "2026-12-10T00:00:01Z",
            "files": [],
            "error": "Actor exited",
        }
        response = client.post(
            url,
            json={"try_number": ti.try_number, "parameter_snapshot": {**identity, "operator_yaml": terminal}},
        )
        assert response.status_code == 201, response.json()
        session.expire_all()
        snapshot = session.scalar(select(TaskParameterSnapshot).filter_by(**identity))
        assert snapshot.operator_yaml["status"] == "failed"
        assert [file["path"] for file in snapshot.operator_yaml["files"]] == ["stage1.yaml", "stage2.yaml"]

    def test_parameter_fragment_limits_and_late_delivery_preserve_failure(
        self, client, exec_app, session, create_task_instance
    ):
        ti = create_task_instance(task_id="parameter_fragment_limits", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        identity = {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index,
        }
        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"
        files = [
            {
                "path": f"{index}.yaml",
                "source": "package",
                "source_yaml": "count: 1",
                "effective": {"count": 1},
            }
            for index in range(21)
        ]

        def post(chunk, state="pending"):
            component = {
                "status": state,
                "source": "ray_runtime",
                "collected_at": "2026-12-10T00:00:00Z",
                "files": chunk,
                "error": "Actor exited" if state == "failed" else None,
            }
            return client.post(
                url,
                json={
                    "try_number": ti.try_number,
                    "parameter_snapshot": {**identity, "operator_yaml": component},
                },
            )

        assert post(files[:20]).status_code == 201
        rejected = post(files[20:])
        assert rejected.status_code == 422, rejected.json()
        assert post([], "failed").status_code == 201
        assert post(files[:1]).status_code == 201
        session.expire_all()
        stored = session.scalar(select(TaskParameterSnapshot).filter_by(**identity)).operator_yaml
        assert len(stored["files"]) == 20
        assert stored["status"] == "failed"
        assert stored["error"] == "Actor exited"

    @pytest.mark.parametrize("field", ["source_yaml", "effective_yaml", "submitted"])
    @pytest.mark.parametrize("depth", [28, 30, 31])
    def test_parameter_embedded_document_depth(
        self, client, exec_app, session, create_task_instance, field, depth
    ):
        ti = create_task_instance(task_id="parameter_document_depth", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        document = "leaf"
        for _ in range(depth):
            document = {"child": document}
        component = {"status": "captured", "source": "runtime", "collected_at": "2026-12-10T00:00:00Z"}
        if field in {"source_yaml", "effective_yaml"}:
            component["files"] = [
                {
                    "path": "nested.yaml",
                    "source": "package",
                    "source_yaml": json.dumps(document) if field == "source_yaml" else "count: 1",
                    **({"effective_yaml": json.dumps(document)} if field == "effective_yaml" else {}),
                    "effective": {},
                }
            ]
        else:
            component["submitted"] = json.dumps(document)
        response = client.post(
            f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
            json={
                "try_number": ti.try_number,
                "parameter_snapshot": {
                    "dag_id": ti.dag_id,
                    "run_id": ti.run_id,
                    "task_id": ti.task_id,
                    "map_index": ti.map_index,
                    "operator_yaml" if field in {"source_yaml", "effective_yaml"} else "dag_json": component,
                },
            },
        )
        assert response.status_code == (422 if depth > 30 else 201), response.json()

    @pytest.mark.usefixtures("_use_real_jwt_bearer")
    @pytest.mark.parametrize("api_version", ["2026-12-11", "2026-12-12"])
    def test_effective_yaml_preserves_overrides_with_fixed_token(
        self, client, session, create_task_instance, api_version
    ):
        with conf_vars(
            {
                ("api_auth", "ray_dashboard_ingestion_token"): "fixed-test-token",
                ("api_auth", "jwt_secret"): "",
                ("api_auth", "jwt_private_key_path"): "",
            }
        ):
            ti = create_task_instance(task_id="effective_yaml", state=State.RUNNING)
            session.commit()
            identity = {
                "dag_id": ti.dag_id,
                "run_id": ti.run_id,
                "task_id": ti.task_id,
                "map_index": ti.map_index,
            }
            file = {
                "source": "package",
                "path": "operator.yaml",
                "source_yaml": "count: 1",
                "effective": {"count": 4},
            }
            if api_version == "2026-12-12":
                file["effective_yaml"] = "count: 4\npassword: hidden-secret"
            response = client.post(
                f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
                json={
                    "try_number": ti.try_number,
                    "parameter_snapshot": {
                        **identity,
                        "operator_yaml": {
                            "status": "captured",
                            "source": "ray_runtime",
                            "collected_at": "2026-12-12T00:00:00Z",
                            "files": [file],
                        },
                    },
                },
                headers={"Airflow-API-Version": api_version, "Authorization": "Bearer fixed-test-token"},
            )
            assert response.status_code == 201, response.json()
            session.expire_all()
            saved = session.scalar(select(TaskParameterSnapshot).filter_by(**identity)).operator_yaml[
                "files"
            ][0]
            assert saved["source_yaml"].strip() == "count: 1"
            assert saved["effective"] == {"count": 4}
            if api_version == "2026-12-12":
                assert "count: 4" in saved["effective_yaml"]
                assert "hidden-secret" not in saved["effective_yaml"]
            else:
                assert saved.get("effective_yaml") is None

    def test_metric_post_retries_do_not_duplicate_samples(self, client, session, create_task_instance):
        ti = create_task_instance(task_id="retry_ray_metrics", state=State.RUNNING)
        session.commit()
        payload = {
            "samples": [
                {
                    "metric_name": "ray_tasks",
                    "value": 19,
                    "sampled_at": "2026-12-07T08:25:24Z",
                    "labels": {"Name": f"worker-{index}", "State": "RUNNING"},
                }
                for index in range(802)
            ]
        }
        for _ in range(5):
            response = client.post(f"/execution/task-instances/{ti.id}/ray-dashboard/metrics", json=payload)
            assert response.status_code == 201, response.json()
        assert session.scalar(select(func.count()).select_from(RayDashboardMetricSample)) == 802

    @pytest.mark.usefixtures("_use_real_jwt_bearer")
    @pytest.mark.parametrize("section", ["jobs", "progress"])
    @pytest.mark.parametrize(("attempt_offset", "expected_status"), [(0, 201), (1, 403)])
    def test_fixed_token_ingests_dashboard_and_progress_without_jwt_secret(
        self, client, session, create_task_instance, attempt_offset, expected_status, section
    ):
        ti = create_task_instance(task_id="fixed_token_progress", state=State.RUNNING)
        session.commit()
        payload = (
            {
                "stage_summaries": [
                    {
                        "phase": "processing",
                        "processed_units": 3,
                        "stage_name": "transform",
                        "stage_position": 1,
                        "total_units": 10,
                    }
                ]
            }
            if section == "progress"
            else {"jobs": [{"status": "RUNNING"}]}
        )
        with conf_vars(
            {
                ("api_auth", "ray_dashboard_ingestion_token"): "fixed-test-token",
                ("api_auth", "jwt_secret"): "",
                ("api_auth", "jwt_private_key_path"): "",
            }
        ):
            response = client.post(
                f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
                headers={"Authorization": "Bearer fixed-test-token"},
                json={
                    "try_number": ti.try_number + attempt_offset,
                    "sections": [{"section": section, "payload": payload}],
                },
            )
        assert response.status_code == expected_status, response.json()
        assert "Refreshed-API-Token" not in response.headers
        dashboard = get_ray_dashboard_task_instance(
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            map_index=ti.map_index,
            try_number=ti.try_number,
            session=session,
        )
        if expected_status == 201:
            snapshot = session.scalar(
                select(RayDashboardSnapshot).where(RayDashboardSnapshot.dashboard_id == dashboard.id)
            )
            assert snapshot.section == section
            assert snapshot.payload == payload
        else:
            assert dashboard is None

    @pytest.mark.usefixtures("_use_real_jwt_bearer")
    @pytest.mark.parametrize(
        ("configured", "supplied", "endpoint"),
        [
            ("fixed-test-token", "wrong-token", "ingest"),
            ("", "fixed-test-token", "ingest"),
            ("fixed-test-token", "fixed-test-token", "snapshots"),
        ],
    )
    def test_fixed_token_rejects_invalid_credentials_and_other_endpoints(
        self, client, session, create_task_instance, configured, supplied, endpoint
    ):
        ti = create_task_instance(task_id="fixed_token_rejected", state=State.RUNNING)
        session.commit()
        with conf_vars({("api_auth", "ray_dashboard_ingestion_token"): configured}):
            response = client.post(
                f"/execution/task-instances/{ti.id}/ray-dashboard/{endpoint}",
                headers={"Authorization": f"Bearer {supplied}"},
                json={"try_number": ti.try_number, "sections": []}
                if endpoint == "ingest"
                else {"section": "progress", "payload": {}},
            )
        assert response.status_code == 403, response.json()

    def test_ingest_ray_dashboard_snapshots(self, client, exec_app, session, create_task_instance):
        ti = create_task_instance(task_id="ray_dashboard_ingest", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)

        resp = client.post(
            f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
            json={
                "try_number": ti.try_number,
                "ray_cluster_name": "raycluster-a",
                "ray_namespace": "default",
                "ray_job_id": "ray-job-a",
                "status": "RUNNING",
                "collector_status": "ok",
                "collector_metadata": {"collector": "ray-driver"},
                "sections": [
                    {
                        "section": "jobs",
                        "payload": {"jobs": [{"job_id": "ray-job-a", "status": "RUNNING"}]},
                        "source_status": "ok",
                    },
                    {
                        "section": "actors",
                        "payload": {"actors": [], "total": 0},
                        "source_status": "error",
                        "source_error": "state api unavailable",
                    },
                ],
            },
        )

        assert resp.status_code == 201, resp.json()
        assert resp.json()["snapshots"] == 2
        dashboard = get_ray_dashboard_task_instance(
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            map_index=ti.map_index,
            try_number=ti.try_number,
            session=session,
        )
        assert dashboard is not None
        assert dashboard.ray_cluster_name == "raycluster-a"
        assert dashboard.ray_job_id == "ray-job-a"
        snapshots = session.scalars(
            select(RayDashboardSnapshot)
            .where(RayDashboardSnapshot.dashboard_id == dashboard.id)
            .order_by(RayDashboardSnapshot.section)
        ).all()
        assert [snapshot.section for snapshot in snapshots] == ["actors", "jobs"]
        assert snapshots[0].source_status == "error"
        assert snapshots[0].source_error == "state api unavailable"

    def test_ingest_rejects_token_identity_mismatch(self, client, exec_app, session, create_task_instance):
        ti = create_task_instance(task_id="ray_dashboard_claim_mismatch", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti, dag_id="other-dag")

        resp = client.post(
            f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
            json={"try_number": ti.try_number, "sections": [{"section": "jobs", "payload": {}}]},
        )

        assert resp.status_code == 403
        assert (
            get_ray_dashboard_task_instance(
                dag_id=ti.dag_id,
                run_id=ti.run_id,
                task_id=ti.task_id,
                map_index=ti.map_index,
                try_number=ti.try_number,
                session=session,
            )
            is None
        )

    def test_ingest_progress_rejects_unbounded_actor_summaries(
        self, client, exec_app, session, create_task_instance
    ):
        ti = create_task_instance(task_id="ray_dashboard_progress_bounds", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)

        resp = client.post(
            f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
            json={
                "try_number": ti.try_number,
                "sections": [
                    {"section": "progress", "payload": {"actor_summaries": [{} for _ in range(21)]}}
                ],
            },
        )

        assert resp.status_code == 422, resp.json()

    @pytest.mark.parametrize(
        "stage_summaries",
        [
            [
                {
                    "phase": "completed",
                    "processed_units": 10,
                    "stage_name": "extract",
                    "stage_position": 1,
                    "total_units": 10,
                },
                {
                    "phase": "processing",
                    "processed_units": 2,
                    "stage_name": "transform",
                    "stage_position": 1,
                    "total_units": 10,
                },
            ],
            [
                {
                    "phase": "processing",
                    "processed_units": 2,
                    "stage_name": "transform",
                    "stage_position": 0,
                    "total_units": 10,
                }
            ],
            [
                {
                    "phase": "processing",
                    "processed_units": 2,
                    "stage_name": "",
                    "stage_position": 1,
                    "total_units": 10,
                }
            ],
            [
                {
                    "phase": "processing",
                    "processed_units": 2,
                    "stage_name": "transform",
                    "stage_position": position,
                    "total_units": 10,
                }
                for position in range(1, RAY_DASHBOARD_PROGRESS_MAX_STAGE_SUMMARIES + 2)
            ],
        ],
    )
    def test_ingest_progress_rejects_invalid_stage_summaries(
        self, client, exec_app, session, create_task_instance, stage_summaries
    ):
        ti = create_task_instance(task_id="ray_dashboard_invalid_stage_summaries", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)

        resp = client.post(
            f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
            json={
                "try_number": ti.try_number,
                "sections": [{"section": "progress", "payload": {"stage_summaries": stage_summaries}}],
            },
        )

        assert resp.status_code == 422, resp.json()

    def test_ingest_progress_updates_the_latest_snapshot(
        self, client, exec_app, session, create_task_instance
    ):
        ti = create_task_instance(task_id="ray_dashboard_progress_upsert", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        url = f"/execution/task-instances/{ti.id}/ray-dashboard/ingest"

        for processed_units in (3, 7):
            resp = client.post(
                url,
                json={
                    "try_number": ti.try_number,
                    "sections": [
                        {
                            "section": "progress",
                            "payload": {"processed_units": processed_units, "total_units": 10},
                        }
                    ],
                },
            )
            assert resp.status_code == 201, resp.json()

        dashboard = get_ray_dashboard_task_instance(
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            map_index=ti.map_index,
            try_number=ti.try_number,
            session=session,
        )
        assert dashboard is not None
        snapshots = session.scalars(
            select(RayDashboardSnapshot).where(
                RayDashboardSnapshot.dashboard_id == dashboard.id,
                RayDashboardSnapshot.section == "progress",
            )
        ).all()
        assert len(snapshots) == 1
        assert snapshots[0].payload["processed_units"] == 7

    @pytest.mark.parametrize(
        "payload",
        [
            {"try_number": 1, "sections": [{"section": "not-a-section", "payload": {}}]},
            {"try_number": 1, "sections": [{"section": "jobs", "payload": "x" * (1024 * 1024 + 1)}]},
        ],
    )
    def test_ingest_rejects_invalid_section_payload(
        self, client, exec_app, session, create_task_instance, payload
    ):
        ti = create_task_instance(task_id="ray_dashboard_invalid_payload", state=State.RUNNING)
        session.commit()
        _set_ray_dashboard_ingestion_token(exec_app, ti)
        payload["try_number"] = ti.try_number

        resp = client.post(f"/execution/task-instances/{ti.id}/ray-dashboard/ingest", json=payload)

        assert resp.status_code == 422

    @pytest.mark.usefixtures("_use_real_jwt_bearer")
    def test_ingest_rejects_expired_token(self, client, session, create_task_instance):
        ti = create_task_instance(task_id="ray_dashboard_expired_token", state=State.RUNNING)
        session.commit()
        validator = mock.AsyncMock(spec=JWTValidator)
        validator.avalidated_claims.side_effect = Exception("Signature has expired")
        lifespan.registry.register_value(JWTValidator, validator)

        resp = client.post(
            f"/execution/task-instances/{ti.id}/ray-dashboard/ingest",
            json={"try_number": ti.try_number, "sections": [{"section": "jobs", "payload": {}}]},
        )

        assert resp.status_code == 403


class TestTIRunState:
    def setup_method(self):
        clear_db_logs()
        clear_db_runs()
        clear_db_serialized_dags()
        clear_db_dags()

    def teardown_method(self):
        clear_db_logs()
        clear_db_runs()
        clear_db_serialized_dags()
        clear_db_dags()

    @pytest.mark.parametrize(
        ("max_tries", "should_retry"),
        [
            pytest.param(0, False, id="max_retries=0"),
            pytest.param(3, True, id="should_retry"),
        ],
    )
    def test_ti_run_state_to_running(
        self,
        client,
        session,
        create_task_instance,
        time_machine,
        max_tries,
        should_retry,
    ):
        """
        Test that the Task Instance state is updated to running when the Task Instance is in a state where it can be
        marked as running.
        """
        instant_str = "2024-09-30T12:00:00Z"
        instant = timezone.parse(instant_str)
        time_machine.move_to(instant, tick=False)

        ti = create_task_instance(
            task_id="test_ti_run_state_to_running",
            state=State.QUEUED,
            dagrun_state=DagRunState.RUNNING,
            session=session,
            start_date=instant,
            dag_id=str(uuid4()),
        )
        ti.max_tries = max_tries
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 100,
                "start_date": instant_str,
            },
        )

        assert response.status_code == 200
        result = response.json()
        assert result == {
            "dag_run": {
                "dag_id": ti.dag_id,
                "run_id": "test",
                "clear_number": 0,
                "logical_date": instant_str,
                "data_interval_start": instant.subtract(days=1).to_iso8601_string(),
                "data_interval_end": instant_str,
                "run_after": instant_str,
                "start_date": instant_str,
                "state": "running",
                "end_date": None,
                "run_type": "manual",
                "conf": {},
                "triggering_user_name": None,
                "consumed_asset_events": [],
                "partition_key": None,
                "note": None,
            },
            "task_reschedule_count": 0,
            "max_tries": max_tries,
            "should_retry": should_retry,
            "variables": [],
            "connections": [],
            "xcom_keys_to_clear": [],
        }
        # upstream_map_indexes is now computed by Task SDK, not returned by the server in HEAD version
        assert "upstream_map_indexes" not in result

        # Refresh the Task Instance from the database so that we can check the updated values
        session.refresh(ti)
        assert ti.state == State.RUNNING
        assert ti.hostname == "random-hostname"
        assert ti.unixname == "random-unixname"
        assert ti.pid == 100

        response1 = response.json()

        # Test that if we make a second request (simulating a network glitch so the client issues a retry)
        # that it is accepted and we get the same info back

        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 100,
                "start_date": instant_str,
            },
        )
        assert response.status_code == 200
        assert response.json() == response1

        # But that for a different pid on the same host (etc) it fails
        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 101,
                "start_date": instant_str,
            },
        )
        assert response.status_code == 409

    def test_dynamic_task_mapping_with_parse_time_value(self, client, dag_maker):
        """Test that dynamic task mapping works correctly with parse-time values."""
        with dag_maker("test_dynamic_task_mapping_with_parse_time_value", serialized=True):

            @task_group
            def task_group_1(arg1):
                @task
                def group1_task_1(arg1):
                    return {"a": arg1}

                @task
                def group1_task_2(arg2):
                    return arg2

                group1_task_2(group1_task_1(arg1))

            @task
            def task2():
                return None

            task_group_1.expand(arg1=[0, 1]) >> task2()

        dr = dag_maker.create_dagrun()
        for ti in dr.get_task_instances():
            ti.set_state(State.QUEUED)
        dag_maker.session.flush()

        for ti in dr.get_task_instances():
            response = client.patch(
                f"/execution/task-instances/{ti.id}/run",
                json={
                    "state": "running",
                    "hostname": "random-hostname",
                    "unixname": "random-unixname",
                    "pid": 100,
                    "start_date": "2024-09-30T12:00:00Z",
                },
            )

            assert response.status_code == 200

    def test_nested_mapped_task_group(self, client, dag_maker):
        """Test that nested mapped task groups work correctly."""
        with dag_maker("test_nested_mapped_tg", serialized=True):

            @task
            def alter_input(inp: str) -> str:
                return f"{inp}_Altered"

            @task
            def print_task(orig_input: str, altered_input: str) -> str:
                return f"orig:{orig_input},altered:{altered_input}"

            @task_group
            def inner_task_group(orig_input: str) -> None:
                altered_input = alter_input(orig_input)
                print_task(orig_input, altered_input)

            @task_group
            def expandable_task_group(param: str) -> None:
                inner_task_group(param)

            expandable_task_group.expand(param=["One", "Two", "Three"])

        dr = dag_maker.create_dagrun()

        # Set all alter_input tasks to success so print_task can run
        for ti in dr.get_task_instances():
            if "alter_input" in ti.task_id and ti.map_index >= 0:
                ti.state = State.SUCCESS
            elif "print_task" in ti.task_id and ti.map_index >= 0:
                ti.set_state(State.QUEUED)
        dag_maker.session.flush()

        # Get only the expanded print_task instances (not the template)
        print_task_tis = [
            ti for ti in dr.get_task_instances() if "print_task" in ti.task_id and ti.map_index >= 0
        ]

        for ti in print_task_tis:
            response = client.patch(
                f"/execution/task-instances/{ti.id}/run",
                json={
                    "state": "running",
                    "hostname": "random-hostname",
                    "unixname": "random-unixname",
                    "pid": 100,
                    "start_date": "2024-09-30T12:00:00Z",
                },
            )

            assert response.status_code == 200

    def test_dynamic_task_mapping_with_xcom(self, client: Client, dag_maker: DagMaker, session: Session):
        """Test that dynamic task mapping works correctly with XCom values."""
        from airflow.models.taskmap import TaskMap

        with dag_maker(session=session, serialized=True):

            @task
            def task_1():
                return [0, 1]

            @task_group
            def tg(x, y):
                @task
                def task_2():
                    pass

                task_2()

            @task
            def task_3():
                pass

            tg.expand(x=task_1(), y=[1, 2, 3]) >> task_3()

        dr = dag_maker.create_dagrun()

        decision = dr.task_instance_scheduling_decisions(session=session)

        # Simulate task_1 execution to produce TaskMap.
        (ti_1,) = decision.schedulable_tis
        ti_1.state = TaskInstanceState.SUCCESS
        session.add(TaskMap.from_task_instance_xcom(ti_1, [0, 1]))
        session.flush()

        # Now task_2 in mapped tagk group is expanded.
        decision = dr.task_instance_scheduling_decisions(session=session)
        for ti in decision.schedulable_tis:
            ti.state = TaskInstanceState.SUCCESS
        session.flush()

        decision = dr.task_instance_scheduling_decisions(session=session)
        (task_3_ti,) = decision.schedulable_tis
        task_3_ti.set_state(State.QUEUED)

        response = client.patch(
            f"/execution/task-instances/{task_3_ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 100,
                "start_date": "2024-09-30T12:00:00Z",
            },
        )
        assert response.status_code == 200

    def test_dynamic_task_mapping_with_all_success_trigger_rule(self, dag_maker: DagMaker, session: Session):
        """Test that with ALL_SUCCESS trigger rule and skipped upstream, downstream should not run."""

        with dag_maker(session=session, serialized=True):

            @task
            def task_1():
                raise AirflowSkipException()

            @task_group
            def tg(x):
                @task
                def task_2():
                    raise AirflowSkipException()

                task_2()

            @task(trigger_rule=TriggerRule.ALL_SUCCESS)
            def task_3():
                pass

            @task
            def task_4():
                pass

            tg.expand(x=task_1()) >> [task_3(), task_4()]

        dr = dag_maker.create_dagrun()

        decision = dr.task_instance_scheduling_decisions(session=session)

        # Simulate task_1 skipped
        (ti_1,) = decision.schedulable_tis
        ti_1.state = TaskInstanceState.SKIPPED
        session.flush()

        # Now task_2 in mapped task group is not expanded and also skipped.
        decision = dr.task_instance_scheduling_decisions(session=session)
        for ti in decision.schedulable_tis:
            ti.state = TaskInstanceState.SKIPPED
        session.flush()

        decision = dr.task_instance_scheduling_decisions(session=session)
        assert decision.schedulable_tis == []

    @pytest.mark.parametrize(
        "trigger_rule",
        [
            TriggerRule.ALL_DONE,
            TriggerRule.ALL_DONE_SETUP_SUCCESS,
            TriggerRule.NONE_FAILED,
            TriggerRule.ALL_SKIPPED,
        ],
    )
    def test_dynamic_task_mapping_with_non_all_success_trigger_rule(
        self, client: Client, dag_maker: DagMaker, session: Session, trigger_rule: TriggerRule
    ):
        """Test that with non-ALL_SUCCESS trigger rule, downstream task should still run."""

        with dag_maker(session=session, serialized=True):

            @task
            def task_1():
                raise AirflowSkipException()

            @task_group
            def tg(x):
                @task
                def task_2():
                    raise AirflowSkipException()

                task_2()

            @task(trigger_rule=trigger_rule)
            def task_3():
                pass

            @task
            def task_4():
                pass

            tg.expand(x=task_1()) >> [task_3(), task_4()]

        dr = dag_maker.create_dagrun()

        decision = dr.task_instance_scheduling_decisions(session=session)

        # Simulate task_1 skipped
        (ti_1,) = decision.schedulable_tis
        ti_1.state = TaskInstanceState.SKIPPED
        session.flush()

        # Now task_2 in mapped tagk group is not expanded and also skipped..
        decision = dr.task_instance_scheduling_decisions(session=session)
        for ti in decision.schedulable_tis:
            ti.state = TaskInstanceState.SKIPPED
        session.flush()

        decision = dr.task_instance_scheduling_decisions(session=session)
        # only task_3 is schedulable
        (task_3_ti,) = decision.schedulable_tis
        assert task_3_ti.task_id == "task_3"
        task_3_ti.set_state(State.QUEUED)

        response = client.patch(
            f"/execution/task-instances/{task_3_ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 100,
                "start_date": "2024-09-30T12:00:00Z",
            },
        )
        assert response.status_code == 200

    def test_next_kwargs_still_encoded(self, client, session, create_task_instance, time_machine):
        instant_str = "2024-09-30T12:00:00Z"
        instant = timezone.parse(instant_str)
        time_machine.move_to(instant, tick=False)

        ti = create_task_instance(
            task_id="test_next_kwargs_still_encoded",
            state=State.QUEUED,
            session=session,
            start_date=instant,
            dag_id=str(uuid4()),
        )

        ti.next_method = "execute_complete"
        # explicitly use serde serialized value before assigning since we use JSON/JSONB now
        # that this value comes serde serialized from the worker
        expected_next_kwargs = {
            "moment": {
                "__classname__": "pendulum.datetime.DateTime",
                "__version__": 2,
                "__data__": {
                    "timestamp": 1727697600.0,
                    "tz": {
                        "__classname__": "builtins.tuple",
                        "__version__": 1,
                        "__data__": ["UTC", "pendulum.tz.timezone.Timezone", 1, True],
                    },
                },
            }
        }
        ti.next_kwargs = expected_next_kwargs

        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 100,
                "start_date": instant_str,
            },
        )

        assert response.status_code == 200
        assert response.json() == {
            "dag_run": mock.ANY,
            "task_reschedule_count": 0,
            "max_tries": 0,
            "should_retry": False,
            "variables": [],
            "connections": [],
            "xcom_keys_to_clear": [],
            "next_method": "execute_complete",
            "next_kwargs": expected_next_kwargs,
        }

    @pytest.mark.parametrize("resume", [True, False])
    def test_next_kwargs_determines_start_date_update(self, client, session, create_task_instance, resume):
        dag_start_time_str = "2024-09-30T12:00:00Z"
        dag_start_time = timezone.parse(dag_start_time_str)
        orig_task_start_time = dag_start_time.add(seconds=5)

        ti = create_task_instance(
            task_id="test_next_kwargs_still_encoded",
            state=State.QUEUED,
            session=session,
            start_date=orig_task_start_time,
            dag_id=str(uuid4()),
        )

        ti.start_date = orig_task_start_time
        ti.next_method = "execute_complete"

        second_start_time = orig_task_start_time.add(seconds=30)
        second_start_time_str = second_start_time.isoformat()

        # explicitly serialize using serde before assigning since we use JSON/JSONB now
        # this value comes serde serialized from the worker
        if resume:
            # expected format is now in serde serialized format
            expected_next_kwargs = {
                "moment": {
                    "__classname__": "pendulum.datetime.DateTime",
                    "__version__": 2,
                    "__data__": {
                        "timestamp": 1727697635.0,
                        "tz": {
                            "__classname__": "builtins.tuple",
                            "__version__": 1,
                            "__data__": ["UTC", "pendulum.tz.timezone.Timezone", 1, True],
                        },
                    },
                }
            }
            ti.next_kwargs = expected_next_kwargs
            expected_start_date = orig_task_start_time
        else:
            expected_start_date = second_start_time
            expected_next_kwargs = None

        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 100,
                "start_date": second_start_time_str,
            },
        )
        session.commit()

        assert response.status_code == 200
        assert response.json() == {
            "dag_run": mock.ANY,
            "task_reschedule_count": 0,
            "max_tries": 0,
            "should_retry": False,
            "variables": [],
            "connections": [],
            "xcom_keys_to_clear": [],
            "next_method": "execute_complete",
            "next_kwargs": expected_next_kwargs,
        }
        session.expunge_all()
        ti = session.get(TaskInstance, ti.id)
        assert ti.start_date == expected_start_date

    @pytest.mark.parametrize(
        "initial_ti_state",
        [s for s in TaskInstanceState if s not in (TaskInstanceState.QUEUED, TaskInstanceState.RESTARTING)],
    )
    def test_ti_run_state_conflict_if_not_queued(
        self, client, session, create_task_instance, initial_ti_state
    ):
        """
        Test that a 409 error is returned when the Task Instance is not in a state where it can be marked as
        running. In this case, the Task Instance is first in NONE state so it cannot be marked as running.
        """
        ti = create_task_instance(
            task_id="test_ti_run_state_conflict_if_not_queued",
            state=initial_ti_state,
        )
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 100,
                "start_date": "2024-10-31T12:00:00Z",
            },
        )

        assert response.status_code == 409
        assert response.json() == {
            "detail": {
                "message": "TI was not in a state where it could be marked as running",
                "previous_state": initial_ti_state,
                "reason": "invalid_state",
            }
        }

        assert session.scalar(select(TaskInstance.state).where(TaskInstance.id == ti.id)) == initial_ti_state

    def test_xcom_not_cleared_for_deferral(self, client, session, create_task_instance, time_machine):
        """
        Test that the xcoms are not cleared when the Task Instance state is re-running after deferral.
        """
        instant_str = "2024-09-30T12:00:00Z"
        instant = timezone.parse(instant_str)
        time_machine.move_to(instant, tick=False)

        ti = create_task_instance(
            task_id="test_xcom_not_cleared_for_deferral",
            state=State.RUNNING,
            session=session,
            start_date=instant,
            dag_id=str(uuid4()),
        )
        session.commit()

        # Move this task to deferred
        payload = {
            "state": "deferred",
            "trigger_kwargs": {"key": "value", "moment": "2024-12-18T00:00:00Z"},
            "trigger_timeout": "P1D",  # 1 day
            "classpath": "my-classpath",
            "next_method": "execute_callback",
        }

        response = client.patch(f"/execution/task-instances/{ti.id}/state", json=payload)
        assert response.status_code == 204
        assert response.text == ""
        session.expire_all()

        # Deferred -> Queued so that we can run it again
        query = update(TaskInstance).where(TaskInstance.id == ti.id).values(state="queued")
        session.execute(query)
        session.commit()

        # Lets stage a xcom push
        ti.xcom_push(key="key", value="value")

        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 100,
                "start_date": instant_str,
            },
        )

        assert response.status_code == 200
        assert ti.xcom_pull(task_ids="test_xcom_not_cleared_for_deferral", key="key") == "value"

    def test_ti_run_with_triggering_user_name(
        self,
        client,
        session,
        dag_maker,
        time_machine,
    ):
        """
        Test that the triggering_user_name field is correctly returned when it has a non-None value.
        """
        instant_str = "2024-09-30T12:00:00Z"
        instant = timezone.parse(instant_str)
        time_machine.move_to(instant, tick=False)

        with dag_maker(dag_id=str(uuid4()), session=session):
            EmptyOperator(task_id="test_ti_run_with_triggering_user_name")

        # Create DagRun with triggering_user_name set to a specific value
        dr = dag_maker.create_dagrun(
            run_id="test",
            logical_date=instant,
            state=DagRunState.RUNNING,
            start_date=instant,
            triggering_user_name="test_user",
        )

        ti = dr.get_task_instance(task_id="test_ti_run_with_triggering_user_name")
        ti.set_state(State.QUEUED)
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "hostname": "test-hostname",
                "unixname": "test-unixname",
                "pid": 12345,
                "start_date": instant_str,
            },
        )

        assert response.status_code == 200
        json_response = response.json()

        # Verify the dag_run is present
        assert "dag_run" in json_response
        dag_run = json_response["dag_run"]

        # The triggering_user_name field should be present with the correct value
        assert dag_run["triggering_user_name"] == "test_user"

        # Verify other expected fields are still present
        assert dag_run["dag_id"] == ti.dag_id
        assert dag_run["run_id"] == "test"
        assert dag_run["state"] == "running"

    def test_ti_run_creates_audit_log(self, client, session, create_task_instance, time_machine):
        """Test that transitioning to RUNNING creates an audit log record."""
        instant_str = "2024-09-30T12:00:00Z"
        instant = timezone.parse(instant_str)
        time_machine.move_to(instant, tick=False)

        ti = create_task_instance(
            task_id="test_ti_run_creates_audit_log",
            state=State.QUEUED,
            dagrun_state=DagRunState.RUNNING,
            session=session,
            start_date=instant,
            dag_id=str(uuid4()),
        )
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "hostname": "random-hostname",
                "unixname": "random-unixname",
                "pid": 100,
                "start_date": instant_str,
            },
        )

        assert response.status_code == 200

        logs = session.scalars(select(Log).where(Log.dag_id == ti.dag_id)).all()
        assert len(logs) == 1
        assert logs[0].event == TaskInstanceState.RUNNING.value
        assert logs[0].task_id == ti.task_id
        assert logs[0].dag_id == ti.dag_id
        assert logs[0].run_id == ti.run_id
        assert logs[0].map_index == ti.map_index
        assert logs[0].try_number == ti.try_number
        assert logs[0].logical_date == instant
        assert logs[0].owner == ti.task.owner
        assert logs[0].extra == '{"host_name": "random-hostname"}'


class TestTIUpdateState:
    def setup_method(self):
        clear_db_assets()
        clear_db_logs()
        clear_db_runs()

    def teardown_method(self):
        clear_db_assets()
        clear_db_logs()
        clear_db_runs()

    @pytest.mark.parametrize(
        ("state", "end_date", "expected_state"),
        [
            (State.SUCCESS, DEFAULT_END_DATE, State.SUCCESS),
            (State.FAILED, DEFAULT_END_DATE, State.FAILED),
            (State.SKIPPED, DEFAULT_END_DATE, State.SKIPPED),
        ],
    )
    def test_ti_update_state_to_terminal(
        self, client, session, create_task_instance, state, end_date, expected_state
    ):
        ti = create_task_instance(
            task_id="test_ti_update_state_to_terminal",
            start_date=DEFAULT_START_DATE,
            state=State.RUNNING,
        )
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={
                "state": state,
                "end_date": end_date.isoformat(),
            },
        )

        assert response.status_code == 204
        assert response.text == ""

        session.expire_all()

        ti = session.get(TaskInstance, ti.id)
        assert ti.state == expected_state
        assert ti.end_date == end_date

    @pytest.mark.parametrize(
        ("payload", "expected_event"),
        [
            pytest.param(
                {"state": State.SUCCESS, "end_date": DEFAULT_END_DATE.isoformat()},
                State.SUCCESS,
                id="success",
            ),
            pytest.param(
                {"state": State.FAILED, "end_date": DEFAULT_END_DATE.isoformat()},
                State.FAILED,
                id="failed",
            ),
            pytest.param(
                {"state": State.SKIPPED, "end_date": DEFAULT_END_DATE.isoformat()},
                State.SKIPPED,
                id="skipped",
            ),
            pytest.param(
                {"state": State.UP_FOR_RETRY, "end_date": DEFAULT_END_DATE.isoformat()},
                TaskInstanceState.UP_FOR_RETRY.value,
                id="up_for_retry",
            ),
            pytest.param(
                {
                    "state": "deferred",
                    "trigger_kwargs": {"key": "value", "moment": "2026-02-18T00:00:00Z"},
                    "trigger_timeout": "P1D",
                    "classpath": "my-classpath",
                    "next_method": "execute_callback",
                },
                TaskInstanceState.DEFERRED.value,
                id="deferred",
            ),
            pytest.param(
                {
                    "state": "up_for_reschedule",
                    "reschedule_date": "2026-02-18T11:03:00+00:00",
                    "end_date": DEFAULT_END_DATE.isoformat(),
                },
                TaskInstanceState.UP_FOR_RESCHEDULE.value,
                id="up_for_reschedule",
            ),
        ],
    )
    def test_ti_update_state_creates_audit_log(
        self, client, session, create_task_instance, payload, expected_event
    ):
        """Test that state transition creates an audit log record."""
        ti = create_task_instance(
            task_id="test_ti_update_state_creates_audit_log",
            start_date=DEFAULT_START_DATE,
            state=State.RUNNING,
            hostname="random-hostname",
        )
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json=payload,
        )

        assert response.status_code == 204

        logs = session.scalars(select(Log).where(Log.dag_id == ti.dag_id)).all()
        assert len(logs) == 1
        assert logs[0].event == expected_event
        assert logs[0].task_id == ti.task_id
        assert logs[0].dag_id == ti.dag_id
        assert logs[0].run_id == ti.run_id
        assert logs[0].map_index == ti.map_index
        assert logs[0].try_number == ti.try_number
        assert logs[0].logical_date == ti.dag_run.logical_date
        assert logs[0].owner == ti.task.owner
        assert logs[0].extra == '{"host_name": "random-hostname"}'

    @pytest.mark.parametrize(
        ("state", "end_date", "expected_state", "rendered_map_index"),
        [
            (State.SUCCESS, DEFAULT_END_DATE, State.SUCCESS, DEFAULT_RENDERED_MAP_INDEX),
            (State.FAILED, DEFAULT_END_DATE, State.FAILED, DEFAULT_RENDERED_MAP_INDEX),
            (State.SKIPPED, DEFAULT_END_DATE, State.SKIPPED, DEFAULT_RENDERED_MAP_INDEX),
        ],
    )
    def test_ti_update_state_to_terminal_with_rendered_map_index(
        self, client, session, create_task_instance, state, end_date, expected_state, rendered_map_index
    ):
        ti = create_task_instance(
            task_id="test_ti_update_state_to_terminal_with_rendered_map_index",
            start_date=DEFAULT_START_DATE,
            state=State.RUNNING,
        )
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={"state": state, "end_date": end_date.isoformat(), "rendered_map_index": rendered_map_index},
        )

        assert response.status_code == 204
        assert response.text == ""

        session.expire_all()

        ti = session.get(TaskInstance, ti.id)
        assert ti.state == expected_state
        assert ti.end_date == end_date
        assert ti.rendered_map_index == rendered_map_index

    @pytest.mark.parametrize(
        "task_outlets",
        [
            pytest.param([{"name": "my-task", "uri": "s3://bucket/my-task", "type": "Asset"}], id="asset"),
            pytest.param([{"name": "my-task", "type": "AssetNameRef"}], id="name-ref"),
            pytest.param([{"uri": "s3://bucket/my-task", "type": "AssetUriRef"}], id="uri-ref"),
        ],
    )
    @pytest.mark.parametrize(
        ("outlet_events", "expected_extra"),
        [
            pytest.param([], {}, id="default"),
            pytest.param(
                [
                    {
                        "dest_asset_key": {"name": "my-task", "uri": "s3://bucket/my-task"},
                        "extra": {"foo": 1},
                    },
                    {
                        "dest_asset_key": {"name": "my-task-2", "uri": "s3://bucket/my-task-2"},
                        "extra": {"foo": 2},
                    },
                ],
                {"foo": 1},
                id="extra",
            ),
        ],
    )
    def test_ti_update_state_to_success_with_asset_events(
        self, client, session, create_task_instance, task_outlets, outlet_events, expected_extra
    ):
        asset = AssetModel(
            id=1,
            name="my-task",
            uri="s3://bucket/my-task",
            group="asset",
            extra={},
        )
        asset_active = AssetActive.for_asset(asset)
        session.add_all([asset, asset_active])

        ti = create_task_instance(
            task_id="test_ti_update_state_to_success_with_asset_events",
            start_date=DEFAULT_START_DATE,
            state=State.RUNNING,
        )
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={
                "state": "success",
                "end_date": DEFAULT_END_DATE.isoformat(),
                "task_outlets": task_outlets,
                "outlet_events": outlet_events,
            },
        )

        assert response.status_code == 204
        assert response.text == ""
        session.expire_all()

        event = session.scalars(select(AssetEvent)).all()
        assert len(event) == 1
        assert event[0].asset == AssetModel(name="my-task", uri="s3://bucket/my-task", extra={})
        assert event[0].extra == expected_extra

    @pytest.mark.parametrize(
        ("outlet_events", "expected_extra"),
        [
            pytest.param([], None, id="default"),
            pytest.param(
                [
                    {
                        "dest_asset_key": {"name": "my-task", "uri": "s3://bucket/my-task"},
                        "source_alias_name": "simple1",
                        "extra": {"foo": 1},
                    },
                    {
                        "dest_asset_key": {"name": "my-task-2", "uri": "s3://bucket/my-task-2"},
                        "extra": {"foo": 2},
                    },
                    {
                        "dest_asset_key": {"name": "my-task-2", "uri": "s3://bucket/my-task-2"},
                        "source_alias_name": "simple2",
                        "extra": {"foo": 3},
                    },
                ],
                {"foo": 1},
                id="extra",
            ),
        ],
    )
    def test_ti_update_state_to_success_with_asset_alias_events(
        self, client, session, create_task_instance, outlet_events, expected_extra
    ):
        asset = AssetModel(
            id=1,
            name="my-task",
            uri="s3://bucket/my-task",
            group="asset",
            extra={},
        )
        asset_active = AssetActive.for_asset(asset)
        session.add_all([asset, asset_active])

        _create_asset_aliases(session, num=2)

        ti = create_task_instance(
            task_id="test_ti_update_state_to_success_with_asset_events",
            start_date=DEFAULT_START_DATE,
            state=State.RUNNING,
        )
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={
                "state": "success",
                "end_date": DEFAULT_END_DATE.isoformat(),
                "task_outlets": [{"name": "simple1", "type": "AssetAlias"}],
                "outlet_events": outlet_events,
            },
        )

        assert response.status_code == 204
        assert response.text == ""
        session.expire_all()

        events = session.scalars(select(AssetEvent)).all()
        if expected_extra is None:
            assert events == []
        else:
            assert len(events) == 1
            assert events[0].asset == AssetModel(name="my-task", uri="s3://bucket/my-task", extra={})
            assert events[0].extra == expected_extra

    def test_ti_update_state_not_found(self, client, session):
        """
        Test that a 404 error is returned when the Task Instance does not exist.
        """
        task_instance_id = UUID("0182e924-0f1e-77e6-ab50-e977118bc139")

        # Pre-condition: the Task Instance does not exist
        assert session.get(TaskInstance, task_instance_id) is None

        payload = {"state": "success", "end_date": "2024-10-31T12:30:00Z"}

        response = client.patch(f"/execution/task-instances/{task_instance_id}/state", json=payload)
        assert response.status_code == 404
        assert response.json()["detail"] == {
            "reason": "not_found",
            "message": "Task Instance not found",
        }

    def test_ti_update_state_running_errors(self, client, session, create_task_instance, time_machine):
        """
        Test that a 422 error is returned when the Task Instance state is RUNNING in the payload.

        Task should be set to Running state via the /execution/task-instances/{task_instance_id}/run endpoint.
        """
        ti = create_task_instance(
            task_id="test_ti_update_state_running_errors",
            state=State.QUEUED,
            session=session,
            start_date=DEFAULT_START_DATE,
        )

        session.commit()

        response = client.patch(f"/execution/task-instances/{ti.id}/state", json={"state": "running"})

        assert response.status_code == 422

    def test_ti_update_state_database_error(self, client, session, create_task_instance):
        """
        Test that a database error is handled correctly when updating the Task Instance state.
        """
        ti = create_task_instance(
            task_id="test_ti_update_state_database_error",
            state=State.QUEUED,
        )
        session.commit()
        payload = {
            "state": "success",
            "end_date": "2024-10-31T12:00:00Z",
        }

        with (
            mock.patch(
                "airflow.api_fastapi.common.db.common.Session.execute",
                side_effect=[
                    mock.Mock(
                        one=lambda: (
                            "running",
                            1,
                            0,
                            "dag",
                            "task",
                            "run",
                            -1,
                            "localhost",
                            timezone.utcnow(),
                            "test_owner",
                        )
                    ),  # First call returns "queued"
                    mock.Mock(
                        one=lambda: (
                            "running",
                            1,
                            0,
                            "dag",
                            "task",
                            "run",
                            -1,
                            "localhost",
                            timezone.utcnow(),
                            "test_owner",
                        )
                    ),  # Second call returns "queued"
                    SQLAlchemyError("Database error"),  # Last call raises an error
                ],
            ),
            mock.patch(
                "airflow.models.taskinstance.TaskInstance.register_asset_changes_in_db",
            ) as mock_register_asset_changes_in_db,
        ):
            mock_register_asset_changes_in_db.return_value = None
            response = client.patch(f"/execution/task-instances/{ti.id}/state", json=payload)
            assert response.status_code == 500
            assert response.json()["detail"] == "Database error occurred"

    @pytest.mark.parametrize("queues_enabled", [False, True])
    def test_ti_update_state_to_deferred(
        self, client, session, create_task_instance, time_machine, queues_enabled: bool
    ):
        """
        Test that tests if the transition to deferred state is handled correctly.
        """
        with conf_vars({("triggerer", "queues_enabled"): str(queues_enabled)}):
            ti = create_task_instance(
                task_id="test_ti_update_state_to_deferred",
                state=State.RUNNING,
                session=session,
            )
            session.commit()

            instant = timezone.datetime(2024, 11, 22)
            time_machine.move_to(instant, tick=False)

            payload = {
                "state": "deferred",
                # expected format is now in serde serialized format
                "trigger_kwargs": {
                    "key": "value",
                    "moment": {
                        "__classname__": "datetime.datetime",
                        "__version__": 2,
                        "__data__": {
                            "timestamp": 1734480001.0,
                            "tz": {
                                "__classname__": "builtins.tuple",
                                "__version__": 1,
                                "__data__": ["UTC", "pendulum.tz.timezone.Timezone", 1, True],
                            },
                        },
                    },
                },
                "trigger_timeout": "P1D",  # 1 day
                "queue": "default" if queues_enabled else None,
                "classpath": "my-classpath",
                "next_method": "execute_callback",
                # expected format is now in serde serialized format
                "next_kwargs": {
                    "foo": {
                        "__classname__": "datetime.datetime",
                        "__version__": 2,
                        "__data__": {
                            "timestamp": 1734480000.0,
                            "tz": {
                                "__classname__": "builtins.tuple",
                                "__version__": 1,
                                "__data__": ["UTC", "pendulum.tz.timezone.Timezone", 1, True],
                            },
                        },
                    },
                    "bar": "abc",
                },
            }

            response = client.patch(f"/execution/task-instances/{ti.id}/state", json=payload)

            assert response.status_code == 204
            assert response.text == ""

            session.expire_all()

            tis = session.scalars(select(TaskInstance)).all()
            assert len(tis) == 1

            assert tis[0].state == TaskInstanceState.DEFERRED
            assert tis[0].next_method == "execute_callback"

            assert tis[0].next_kwargs == {
                "foo": {
                    "__classname__": "datetime.datetime",
                    "__version__": 2,
                    "__data__": {
                        "timestamp": 1734480000.0,
                        "tz": {
                            "__classname__": "builtins.tuple",
                            "__version__": 1,
                            "__data__": ["UTC", "pendulum.tz.timezone.Timezone", 1, True],
                        },
                    },
                },
                "bar": "abc",
            }
            assert tis[0].trigger_timeout == timezone.make_aware(
                datetime(2024, 11, 23), timezone=timezone.utc
            )

            t = session.scalars(select(Trigger)).all()
            assert len(t) == 1
            assert t[0].created_date == instant
            assert t[0].classpath == "my-classpath"
            assert t[0].kwargs == {
                "key": "value",
                "moment": datetime(2024, 12, 18, 00, 00, 1, tzinfo=timezone.utc),
            }
            if queues_enabled:
                assert t[0].queue == "default"
            else:
                assert t[0].queue is None

    def test_ti_update_state_to_reschedule(self, client, session, create_task_instance, time_machine):
        """
        Test that tests if the transition to reschedule state is handled correctly.
        """
        instant = timezone.datetime(2024, 10, 30)
        time_machine.move_to(instant, tick=False)

        ti = create_task_instance(
            task_id="test_ti_update_state_to_reschedule",
            state=State.RUNNING,
            session=session,
        )
        ti.start_date = instant
        session.commit()

        payload = {
            "state": "up_for_reschedule",
            "reschedule_date": "2024-10-31T11:03:00+00:00",
            "end_date": DEFAULT_END_DATE.isoformat(),
        }

        response = client.patch(f"/execution/task-instances/{ti.id}/state", json=payload)

        assert response.status_code == 204
        assert response.text == ""

        session.expire_all()

        tis = session.scalars(select(TaskInstance)).all()
        assert len(tis) == 1
        assert tis[0].state == TaskInstanceState.UP_FOR_RESCHEDULE
        assert tis[0].next_method is None
        assert tis[0].next_kwargs is None
        assert tis[0].duration == 129600

        trs = session.scalars(select(TaskReschedule)).all()
        assert len(trs) == 1
        assert trs[0].task_instance.dag_id == "dag"
        assert trs[0].task_instance.task_id == "test_ti_update_state_to_reschedule"
        assert trs[0].task_instance.run_id == "test"
        assert trs[0].ti_id == tis[0].id
        assert trs[0].start_date == instant
        assert trs[0].end_date == DEFAULT_END_DATE
        assert trs[0].reschedule_date == timezone.parse("2024-10-31T11:03:00+00:00")
        assert trs[0].task_instance.map_index == -1
        assert trs[0].duration == 129600

    @pytest.mark.backend("mysql")
    def test_ti_update_state_reschedule_mysql_limit(
        self, client, session, create_task_instance, time_machine
    ):
        """Test that the reschedule date is validated against MySQL's TIMESTAMP limit."""
        instant = timezone.datetime(2024, 10, 30)
        time_machine.move_to(instant, tick=False)

        ti = create_task_instance(
            task_id="test_ti_update_state_reschedule_mysql_limit",
            state=State.RUNNING,
            session=session,
        )
        ti.start_date = instant
        session.commit()

        # Date beyond MySQL's TIMESTAMP limit (2038-01-19 03:14:07)
        future_date = timezone.datetime(2038, 1, 19, 3, 14, 8)

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={
                "state": TaskInstanceState.UP_FOR_RESCHEDULE,
                "reschedule_date": future_date.isoformat(),
                "end_date": DEFAULT_END_DATE.isoformat(),
            },
        )

        assert response.status_code == 204
        assert response.text == ""

        session.expire_all()

        ti = session.get(TaskInstance, ti.id)
        assert ti.state == State.FAILED

    def test_ti_update_state_handle_retry(self, client, session, create_task_instance):
        ti = create_task_instance(
            task_id="test_ti_update_state_to_retry",
            state=State.RUNNING,
        )
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={
                "state": State.UP_FOR_RETRY,
                "end_date": DEFAULT_END_DATE.isoformat(),
            },
        )

        assert response.status_code == 204
        assert response.text == ""

        ti = session.scalar(
            select(TaskInstance).filter_by(task_id=ti.task_id, run_id=ti.run_id, dag_id=ti.dag_id)
        )
        # ti = session.get(TaskInstance, ti.id)
        assert ti.state == State.UP_FOR_RETRY
        assert ti.next_method is None
        assert ti.next_kwargs is None

        tih = session.scalars(
            select(TaskInstanceHistory).where(
                TaskInstanceHistory.task_id == ti.task_id, TaskInstanceHistory.run_id == ti.run_id
            )
        ).one()
        assert tih.task_instance_id
        assert tih.task_instance_id != ti.id

    @pytest.mark.parametrize(
        "target_state",
        [
            State.UP_FOR_RETRY,
            TerminalTIState.FAILED,
            TerminalTIState.SUCCESS,
        ],
    )
    def test_ti_update_state_clears_deferred_fields(
        self, client, session, create_task_instance, target_state
    ):
        """Test that next_method and next_kwargs are cleared when transitioning to terminal/retry states."""
        ti = create_task_instance(
            task_id="test_ti_update_state_clears_deferred_fields",
            state=State.RUNNING,
        )
        # Simulate a task that resumed from deferred state with next_method/next_kwargs set
        ti.next_method = "execute_complete"
        ti.next_kwargs = {"event": "test_event", "data": "test_data"}
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={
                "state": target_state,
                "end_date": DEFAULT_END_DATE.isoformat(),
            },
        )

        assert response.status_code == 204

        if target_state == State.UP_FOR_RETRY:
            # Retry creates a new TI ID, so we need to fetch by unique key
            ti = session.scalar(
                select(TaskInstance).filter_by(task_id=ti.task_id, run_id=ti.run_id, dag_id=ti.dag_id)
            )
        else:
            session.expire_all()
            ti = session.get(TaskInstance, ti.id)

        assert ti.state == target_state
        assert ti.next_method is None
        assert ti.next_kwargs is None

    def test_ti_update_state_to_failed_table_check(self, client, session, create_task_instance):
        # we just want to fail in this test, no need to retry
        ti = create_task_instance(
            task_id="test_ti_update_state_to_failed_table_check",
            state=State.RUNNING,
        )
        ti.start_date = DEFAULT_START_DATE
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={
                "state": TerminalTIState.FAILED,
                "end_date": DEFAULT_END_DATE.isoformat(),
            },
        )

        assert response.status_code == 204
        assert response.text == ""

        session.expire_all()

        ti = session.get(TaskInstance, ti.id)
        assert ti.state == State.FAILED
        assert ti.next_method is None
        assert ti.next_kwargs is None
        assert ti.duration == 3600.00

    def test_ti_update_state_not_running(self, client, session, create_task_instance):
        """Test that a 409 error is returned when attempting to update a TI that is not in RUNNING state."""
        ti = create_task_instance(
            task_id="test_ti_update_state_not_running",
            state=State.SUCCESS,
            session=session,
            start_date=DEFAULT_START_DATE,
        )
        session.commit()

        payload = {
            "state": "failed",
            "end_date": DEFAULT_END_DATE.isoformat(),
        }

        response = client.patch(f"/execution/task-instances/{ti.id}/state", json=payload)
        assert response.status_code == 409
        assert response.json()["detail"] == {
            "reason": "invalid_state",
            "message": "TI was not in the running state so it cannot be updated",
            "previous_state": State.SUCCESS,
        }

        # Verify the task instance state hasn't changed
        session.refresh(ti)
        assert ti.state == State.SUCCESS

    def test_ti_update_state_to_failed_without_fail_fast(self, client, session, dag_maker):
        """Test that SerializedDAG is NOT loaded when fail_fast=False (default)."""
        with dag_maker(dag_id="test_dag_no_fail_fast", serialized=True):
            EmptyOperator(task_id="task1")
            EmptyOperator(task_id="task2")

        dr = dag_maker.create_dagrun()
        ti = dr.get_task_instance(task_id="task1", session=session)
        ti.state = State.RUNNING
        ti.start_date = DEFAULT_START_DATE
        session.commit()
        session.refresh(ti)

        with mock.patch("airflow.models.dagbag.DBDagBag.get_dag_for_run", autospec=True) as mock_get_dag:
            response = client.patch(
                f"/execution/task-instances/{ti.id}/state",
                json={
                    "state": TerminalTIState.FAILED,
                    "end_date": DEFAULT_END_DATE.isoformat(),
                },
            )

            assert response.status_code == 204
            # Verify SerializedDAG was NOT loaded (memory optimization)
            mock_get_dag.assert_not_called()

        session.expire_all()
        ti = session.get(TaskInstance, ti.id)
        assert ti.state == State.FAILED

    def test_ti_update_state_to_failed_with_fail_fast(self, client, session, dag_maker):
        """Test that SerializedDAG IS loaded and other tasks stopped when fail_fast=True."""
        with dag_maker(dag_id="test_dag_with_fail_fast", fail_fast=True, serialized=True):
            EmptyOperator(task_id="task1")
            EmptyOperator(task_id="task2")

        dr = dag_maker.create_dagrun()
        ti1 = dr.get_task_instance(task_id="task1", session=session)
        ti1.state = State.RUNNING
        ti1.start_date = DEFAULT_START_DATE

        ti2 = dr.get_task_instance(task_id="task2", session=session)
        ti2.state = State.QUEUED
        session.commit()
        session.refresh(ti1)
        session.refresh(ti2)

        with mock.patch(
            "airflow.api_fastapi.execution_api.routes.task_instances._stop_remaining_tasks", autospec=True
        ) as mock_stop:
            response = client.patch(
                f"/execution/task-instances/{ti1.id}/state",
                json={
                    "state": TerminalTIState.FAILED,
                    "end_date": DEFAULT_END_DATE.isoformat(),
                },
            )

            assert response.status_code == 204
            mock_stop.assert_called_once()

        session.expire_all()
        ti1 = session.get(TaskInstance, ti1.id)
        assert ti1.state == State.FAILED


class TestTISkipDownstream:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.mark.parametrize("_json", (({"tasks": ["t1"]}), ({"tasks": [("t1", -1)]})))
    def test_ti_skip_downstream(self, client, session, create_task_instance, dag_maker, _json):
        with dag_maker("skip_downstream_dag", session=session):
            t0 = EmptyOperator(task_id="t0")
            t1 = EmptyOperator(task_id="t1")
            t0 >> t1
        dr = dag_maker.create_dagrun(run_id="run")

        ti0 = dr.get_task_instance("t0")
        ti0.set_state(State.SUCCESS)

        response = client.patch(
            f"/execution/task-instances/{ti0.id}/skip-downstream",
            json=_json,
        )
        ti1 = dr.get_task_instance("t1")

        assert response.status_code == 204
        assert ti1.state == State.SKIPPED


class TestTISkipDownstreamRaceCondition:
    """Regression tests for #59378: state guard in ti_skip_downstream()."""

    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.mark.parametrize(
        "initial_state",
        [
            State.RUNNING,
            State.SUCCESS,
            State.FAILED,
        ],
    )
    def test_skip_downstream_does_not_overwrite_terminal_or_running_ti(
        self, client, session, dag_maker, initial_state
    ):
        with dag_maker(f"skip_race_dag_{initial_state}", session=session):
            branch = EmptyOperator(task_id="branch")
            downstream = EmptyOperator(task_id="downstream")
            branch >> downstream
        dr = dag_maker.create_dagrun(run_id="run")

        ti_branch = dr.get_task_instance("branch")
        ti_branch.set_state(State.SUCCESS)

        ti_downstream = dr.get_task_instance("downstream")
        ti_downstream.set_state(initial_state)
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti_branch.id}/skip-downstream",
            json={"tasks": ["downstream"]},
        )
        assert response.status_code == 204

        session.expire_all()
        ti_downstream = dr.get_task_instance("downstream")
        assert ti_downstream.state == initial_state

    def test_skip_downstream_does_skip_queued_ti(self, client, session, dag_maker):
        with dag_maker("skip_race_dag_queued", session=session):
            branch = EmptyOperator(task_id="branch")
            downstream = EmptyOperator(task_id="downstream")
            branch >> downstream
        dr = dag_maker.create_dagrun(run_id="run")

        ti_branch = dr.get_task_instance("branch")
        ti_branch.set_state(State.SUCCESS)

        ti_downstream = dr.get_task_instance("downstream")
        ti_downstream.set_state(TaskInstanceState.QUEUED)
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti_branch.id}/skip-downstream",
            json={"tasks": ["downstream"]},
        )
        assert response.status_code == 204

        session.expire_all()
        ti_downstream = dr.get_task_instance("downstream")
        assert ti_downstream.state == State.SKIPPED

    def test_skip_downstream_still_skips_none_state_ti(self, client, session, dag_maker):
        with dag_maker("skip_race_dag_normal", session=session):
            branch = EmptyOperator(task_id="branch")
            downstream = EmptyOperator(task_id="downstream")
            branch >> downstream
        dr = dag_maker.create_dagrun(run_id="run")

        ti_branch = dr.get_task_instance("branch")
        ti_branch.set_state(State.SUCCESS)
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti_branch.id}/skip-downstream",
            json={"tasks": ["downstream"]},
        )
        assert response.status_code == 204

        session.expire_all()
        ti_downstream = dr.get_task_instance("downstream")
        assert ti_downstream.state == State.SKIPPED


class TestTIHealthEndpoint:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.mark.parametrize(
        ("hostname", "pid", "expected_status_code", "expected_detail"),
        [
            # Case: Successful heartbeat
            ("random-hostname", 1789, 204, None),
            # Case: Conflict due to hostname mismatch
            (
                "wrong-hostname",
                1789,
                409,
                {
                    "reason": "running_elsewhere",
                    "message": "TI is already running elsewhere",
                    "current_hostname": "random-hostname",
                    "current_pid": 1789,
                },
            ),
            # Case: Conflict due to pid mismatch
            (
                "random-hostname",
                1054,
                409,
                {
                    "reason": "running_elsewhere",
                    "message": "TI is already running elsewhere",
                    "current_hostname": "random-hostname",
                    "current_pid": 1789,
                },
            ),
        ],
    )
    def test_ti_heartbeat(
        self,
        client,
        session,
        create_task_instance,
        hostname,
        pid,
        expected_status_code,
        expected_detail,
        time_machine,
    ):
        """Test the TI heartbeat endpoint for various scenarios including conflicts."""
        time_now = timezone.parse("2024-10-31T12:00:00Z")

        # Freeze time to a specific time
        time_machine.move_to(time_now, tick=False)

        ti = create_task_instance(
            task_id="test_ti_heartbeat",
            state=State.RUNNING,
            hostname="random-hostname",
            pid=1789,
            session=session,
        )
        session.commit()
        task_instance_id = ti.id

        # Pre-condition: TI heartbeat is NONE
        assert ti.last_heartbeat_at is None

        response = client.put(
            f"/execution/task-instances/{task_instance_id}/heartbeat",
            json={"hostname": hostname, "pid": pid},
        )

        assert response.status_code == expected_status_code

        if expected_status_code == 204:
            # If successful, ensure last_heartbeat_at is updated
            session.refresh(ti)
            assert ti.last_heartbeat_at == time_now
            assert response.text == ""
        else:
            # If there's an error, check the error detail
            assert response.json()["detail"] == expected_detail

    def test_ti_heartbeat_non_existent_task(self, client, session, create_task_instance):
        """Test that a 404 error is returned when the Task Instance does not exist."""
        task_instance_id = UUID("0182e924-0f1e-77e6-ab50-e977118bc139")

        # Pre-condition: the Task Instance does not exist
        assert session.get(TaskInstance, task_instance_id) is None

        response = client.put(
            f"/execution/task-instances/{task_instance_id}/heartbeat",
            json={"hostname": "random-hostname", "pid": 1547},
        )

        assert response.status_code == 404
        assert response.json()["detail"] == {
            "reason": "not_found",
            "message": "Task Instance not found",
        }

    def test_ti_heartbeat_cleared_task_returns_410(self, client, session, create_task_instance):
        """Test that a 410 error is returned when a TI was cleared and moved to TIH."""
        ti = create_task_instance(
            task_id="test_ti_heartbeat_cleared",
            state=State.RUNNING,
            hostname="random-hostname",
            pid=1547,
            session=session,
        )
        session.commit()
        old_ti_id = ti.id

        # Simulate task being cleared: this archives the current try to TIH
        # and assigns a new UUID to the TI, mirroring prepare_db_for_next_try().
        ti.prepare_db_for_next_try(session)
        session.commit()

        assert session.get(TaskInstance, old_ti_id) is None
        tih = session.scalar(
            select(TaskInstanceHistory).where(TaskInstanceHistory.task_instance_id == old_ti_id)
        )
        assert tih is not None

        response = client.put(
            f"/execution/task-instances/{old_ti_id}/heartbeat",
            json={"hostname": "random-hostname", "pid": 1547},
        )

        assert response.status_code == 410
        assert response.json()["detail"] == {
            "reason": "not_found",
            "message": "Task Instance not found, it may have been moved to the Task Instance History table",
        }

    @pytest.mark.parametrize(
        "ti_state",
        [State.SUCCESS, State.FAILED],
    )
    def test_ti_heartbeat_when_task_not_running(self, client, session, create_task_instance, ti_state):
        """Test that a 409 error is returned when the Task Instance is not in RUNNING state."""
        ti = create_task_instance(
            task_id="test_ti_heartbeat_when_task_not_running",
            state=ti_state,
            hostname="random-hostname",
            pid=1547,
            session=session,
        )
        session.commit()
        task_instance_id = ti.id

        response = client.put(
            f"/execution/task-instances/{task_instance_id}/heartbeat",
            json={"hostname": "random-hostname", "pid": 1547},
        )

        assert response.status_code == 409
        assert response.json()["detail"] == {
            "reason": "not_running",
            "message": "TI is no longer in the running state and task should terminate",
            "current_state": ti_state,
        }

    def test_ti_heartbeat_update(self, client, session, create_task_instance, time_machine):
        """Test that the Task Instance heartbeat is updated when the Task Instance is running."""
        # Set initial time for the test
        time_now = timezone.parse("2024-10-31T12:00:00Z")
        time_machine.move_to(time_now, tick=False)

        ti = create_task_instance(
            task_id="test_ti_heartbeat_update",
            state=State.RUNNING,
            hostname="random-hostname",
            pid=1547,
            last_heartbeat_at=time_now,
            session=session,
        )
        session.commit()
        task_instance_id = ti.id

        # Pre-condition: TI heartbeat is set
        assert ti.last_heartbeat_at == time_now, "Initial last_heartbeat_at should match time_now"

        # Move time forward by 10 minutes
        new_time = time_now.add(minutes=10)
        time_machine.move_to(new_time, tick=False)

        response = client.put(
            f"/execution/task-instances/{task_instance_id}/heartbeat",
            json={"hostname": "random-hostname", "pid": 1547},
        )

        assert response.status_code == 204

        # If successful, ensure last_heartbeat_at is updated
        session.refresh(ti)
        assert ti.last_heartbeat_at == time_now.add(minutes=10)

    def test_ti_heartbeat_fast_path_skips_fallback(
        self, client, session, create_task_instance, monkeypatch, time_machine
    ):
        """When the fast-path UPDATE succeeds, the fallback path does not run."""
        time_now = timezone.parse("2024-10-31T12:00:00Z")
        time_machine.move_to(time_now, tick=False)

        ti = create_task_instance(
            task_id="test_ti_heartbeat_fast_path_skips_fallback",
            state=State.RUNNING,
            hostname="random-hostname",
            pid=1547,
            last_heartbeat_at=time_now,
            session=session,
        )
        session.commit()

        new_time = time_now.add(minutes=10)
        time_machine.move_to(new_time, tick=False)

        original_execute = Session.execute
        task_instance_updates = []
        for_update_selects = []

        def counting_execute(session_obj, statement, *args, **kwargs):
            if _is_task_instance_update(statement):
                task_instance_updates.append(statement)
            if _is_select_for_update(statement):
                for_update_selects.append(statement)
            return original_execute(session_obj, statement, *args, **kwargs)

        monkeypatch.setattr(Session, "execute", counting_execute)

        response = client.put(
            f"/execution/task-instances/{ti.id}/heartbeat",
            json={"hostname": "random-hostname", "pid": 1547},
        )

        assert response.status_code == 204
        assert len(task_instance_updates) == 1
        assert _where_column_keys(task_instance_updates[0]) == {"id", "state", "hostname", "pid"}
        assert len(for_update_selects) == 0
        session.refresh(ti)
        assert ti.last_heartbeat_at == new_time

    def test_ti_heartbeat_fallback_updates_on_fast_path_miss(
        self, client, session, create_task_instance, monkeypatch, time_machine
    ):
        """When the fast-path UPDATE returns rowcount=0 the fallback path should
        still update last_heartbeat_at."""
        time_now = timezone.parse("2024-10-31T12:00:00Z")
        time_machine.move_to(time_now, tick=False)

        ti = create_task_instance(
            task_id="test_ti_heartbeat_fallback_updates_on_fast_path_miss",
            state=State.RUNNING,
            hostname="random-hostname",
            pid=1547,
            last_heartbeat_at=time_now,
            session=session,
        )
        session.commit()

        new_time = time_now.add(minutes=10)
        time_machine.move_to(new_time, tick=False)

        original_execute = Session.execute
        fast_path_intercepted = False

        def execute_with_fast_path_miss(session_obj, statement, *args, **kwargs):
            nonlocal fast_path_intercepted
            if (
                not fast_path_intercepted
                and getattr(statement, "is_update", False)
                and statement.table.name == TaskInstance.__table__.name
            ):
                fast_path_intercepted = True
                return mock.MagicMock(rowcount=0)
            return original_execute(session_obj, statement, *args, **kwargs)

        monkeypatch.setattr(Session, "execute", execute_with_fast_path_miss)

        response = client.put(
            f"/execution/task-instances/{ti.id}/heartbeat",
            json={"hostname": "random-hostname", "pid": 1547},
        )

        assert response.status_code == 204
        assert fast_path_intercepted
        session.refresh(ti)
        assert ti.last_heartbeat_at == new_time

    def test_ti_heartbeat_fallback_updates_on_unknown_fast_path_rowcount(
        self, client, session, create_task_instance, monkeypatch, time_machine
    ):
        """A truthy-but-unknown rowcount must not be treated as fast-path success."""
        time_now = timezone.parse("2024-10-31T12:00:00Z")
        time_machine.move_to(time_now, tick=False)

        ti = create_task_instance(
            task_id="test_ti_heartbeat_fallback_updates_on_unknown_fast_path_rowcount",
            state=State.RUNNING,
            hostname="random-hostname",
            pid=1547,
            last_heartbeat_at=time_now,
            session=session,
        )
        session.commit()

        new_time = time_now.add(minutes=10)
        time_machine.move_to(new_time, tick=False)

        original_execute = Session.execute
        fast_path_intercepted = False

        def execute_with_unknown_fast_path_rowcount(session_obj, statement, *args, **kwargs):
            nonlocal fast_path_intercepted
            if (
                not fast_path_intercepted
                and getattr(statement, "is_update", False)
                and statement.table.name == TaskInstance.__table__.name
            ):
                fast_path_intercepted = True
                return mock.MagicMock(rowcount=-1)
            return original_execute(session_obj, statement, *args, **kwargs)

        monkeypatch.setattr(Session, "execute", execute_with_unknown_fast_path_rowcount)

        response = client.put(
            f"/execution/task-instances/{ti.id}/heartbeat",
            json={"hostname": "random-hostname", "pid": 1547},
        )

        assert response.status_code == 204
        assert fast_path_intercepted
        session.refresh(ti)
        assert ti.last_heartbeat_at == new_time


class TestTIPutRTIF:
    def setup_method(self):
        clear_db_runs()
        clear_rendered_ti_fields()

    def teardown_method(self):
        clear_db_runs()
        clear_rendered_ti_fields()

    @pytest.mark.parametrize(
        "payload",
        [
            # string value
            {"field1": "string_value", "field2": "another_string"},
            # dictionary value
            {"field1": {"nested_key": "nested_value"}},
            # string lists value
            {"field1": ["123"], "field2": ["a", "b", "c"]},
            # list of JSON values
            {"field1": [1, "string", 3.14, True, None, {"nested": "dict"}]},
            # nested dictionary with mixed types in lists
            {
                "field1": {"nested_dict": {"key1": 123, "key2": "value"}},
                "field2": [3.14, {"sub_key": "sub_value"}, [1, 2]],
            },
        ],
    )
    def test_ti_put_rtif_success(self, client, session, create_task_instance, payload):
        ti = create_task_instance(
            task_id="test_ti_put_rtif_success",
            state=State.RUNNING,
            session=session,
        )
        session.commit()
        response = client.put(f"/execution/task-instances/{ti.id}/rtif", json=payload)
        assert response.status_code == 201
        assert response.json() == {"message": "Rendered task instance fields successfully set"}

        session.expire_all()

        rtifs = session.scalars(select(RenderedTaskInstanceFields)).all()
        assert len(rtifs) == 1

        assert rtifs[0].dag_id == "dag"
        assert rtifs[0].run_id == "test"
        assert rtifs[0].task_id == "test_ti_put_rtif_success"
        assert rtifs[0].map_index == -1
        assert rtifs[0].rendered_fields == payload

    def test_ti_put_rtif_missing_ti(self, client, session, create_task_instance):
        create_task_instance(
            task_id="test_ti_put_rtif_missing_ti",
            state=State.RUNNING,
            session=session,
        )
        session.commit()

        payload = {"field1": "rendered_value1", "field2": "rendered_value2"}

        random_id = uuid6.uuid7()
        response = client.put(f"/execution/task-instances/{random_id}/rtif", json=payload)
        assert response.status_code == 404
        assert response.json()["detail"] == "Not Found"


class TestPreviousDagRun:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_ti_previous_dag_run(self, client, session, create_task_instance, dag_maker):
        """Test that the previous dag run is returned correctly for a task instance."""
        ti = create_task_instance(
            task_id="test_ti_previous_dag_run",
            dag_id="test_dag",
            logical_date=timezone.datetime(2025, 1, 19),
            state=State.RUNNING,
            start_date=timezone.datetime(2024, 1, 17),
            session=session,
        )
        session.commit()

        # Create 2 DagRuns for the same DAG to verify that the correct DagRun (last) is returned
        dr1 = dag_maker.create_dagrun(
            run_id="test_run_id_1",
            logical_date=timezone.datetime(2025, 1, 17),
            run_type="scheduled",
            state=State.SUCCESS,
            session=session,
        )
        dr1.end_date = timezone.datetime(2025, 1, 17, 1, 0, 0)

        dr2 = dag_maker.create_dagrun(
            run_id="test_run_id_2",
            logical_date=timezone.datetime(2025, 1, 18),
            run_type="scheduled",
            state=State.SUCCESS,
            session=session,
        )

        dr2.end_date = timezone.datetime(2025, 1, 18, 1, 0, 0)

        session.commit()

        response = client.get(f"/execution/task-instances/{ti.id}/previous-successful-dagrun")
        assert response.status_code == 200
        assert response.json() == {
            "data_interval_start": "2025-01-18T00:00:00Z",
            "data_interval_end": "2025-01-19T00:00:00Z",
            "start_date": "2024-01-17T00:00:00Z",
            "end_date": "2025-01-18T01:00:00Z",
        }

    def test_ti_previous_dag_run_not_found(self, client, session):
        ti_id = UUID("0182e924-0f1e-77e6-ab50-e977118bc139")

        assert session.get(TaskInstance, ti_id) is None

        response = client.get(f"/execution/task-instances/{ti_id}/previous-successful-dagrun")
        assert response.status_code == 200
        assert response.json() == {
            "data_interval_start": None,
            "data_interval_end": None,
            "start_date": None,
            "end_date": None,
        }

    def test_ti_with_none_as_logical_date(self, client, session, create_task_instance, dag_maker):
        ti = create_task_instance(
            task_id="test_ti_with_none_as_logical_date",
            dag_id="test_dag",
            logical_date=None,
            state=State.RUNNING,
            start_date=timezone.datetime(2024, 1, 17),
            session=session,
        )
        session.commit()

        assert ti.logical_date is None

        dr1 = dag_maker.create_dagrun(
            run_id="test_ti_with_none_as_logical_date",
            logical_date=timezone.datetime(2025, 1, 17),
            run_type="scheduled",
            state=State.SUCCESS,
            session=session,
        )
        dr1.end_date = timezone.datetime(2025, 1, 17, 1, 0, 0)

        session.commit()

        response = client.get(f"/execution/task-instances/{ti.id}/previous-successful-dagrun")
        assert response.status_code == 200
        assert response.json() == {
            "data_interval_start": None,
            "data_interval_end": None,
            "start_date": None,
            "end_date": None,
        }


class TestGetRescheduleStartDate:
    def test_get_start_date(self, client, session, create_task_instance):
        ti = create_task_instance(
            task_id="test_ti_update_state_reschedule_mysql_limit",
            state=State.RUNNING,
            start_date=timezone.datetime(2024, 1, 1),
            session=session,
        )
        tr = TaskReschedule(
            ti_id=ti.id,
            start_date=timezone.datetime(2024, 1, 1),
            end_date=timezone.datetime(2024, 1, 1, 1),
            reschedule_date=timezone.datetime(2024, 1, 1, 2),
        )
        session.add(tr)
        session.commit()

        response = client.get(f"/execution/task-reschedules/{ti.id}/start_date")
        assert response.status_code == 200
        assert response.json() == "2024-01-01T00:00:00Z"

    def test_get_start_date_not_found(self, client):
        ti_id = "0182e924-0f1e-77e6-ab50-e977118bc139"
        response = client.get(f"/execution/task-reschedules/{ti_id}/start_date")
        assert response.json() is None


class TestGetCount:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_get_count_basic(self, client, session, create_task_instance):
        create_task_instance(task_id="test_task", state=State.SUCCESS)
        session.commit()

        response = client.get("/execution/task-instances/count", params={"dag_id": "dag"})
        assert response.status_code == 200
        assert response.json() == 1

    def test_get_count_with_task_ids(self, client, session, create_task_instance):
        for i in range(3):
            create_task_instance(
                task_id=f"task{i}",
                state=State.SUCCESS,
                dag_id="test_get_count_with_task_ids",
                run_id=f"test_run_id{i}",
            )
        session.commit()

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "test_get_count_with_task_ids", "task_ids": ["task1", "task2"]},
        )
        assert response.status_code == 200
        assert response.json() == 2

    def test_get_count_with_states(self, client, session, dag_maker):
        """Test counting tasks in specific states."""
        with dag_maker("test_get_count_with_states"):
            EmptyOperator(task_id="task1")
            EmptyOperator(task_id="task2")
            EmptyOperator(task_id="task3")

        dr = dag_maker.create_dagrun()

        tis = dr.get_task_instances()

        # Set different states for the task instances
        for ti, state in zip(tis, [State.SUCCESS, State.FAILED, State.SKIPPED]):
            ti.state = state
            session.merge(ti)
        session.commit()

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "test_get_count_with_states", "states": [State.SUCCESS, State.FAILED]},
        )
        assert response.status_code == 200
        assert response.json() == 2

    def test_get_count_with_logical_dates(self, client, session, dag_maker):
        with dag_maker("test_get_count_with_logical_dates"):
            EmptyOperator(task_id="task1")

        date1 = timezone.datetime(2025, 1, 1)
        date2 = timezone.datetime(2025, 1, 2)

        dag_maker.create_dagrun(run_id="test_run_id1", logical_date=date1)
        dag_maker.create_dagrun(run_id="test_run_id2", logical_date=date2)

        session.commit()

        response = client.get(
            "/execution/task-instances/count",
            params={
                "dag_id": "test_get_count_with_logical_dates",
                "logical_dates": [date1.isoformat(), date2.isoformat()],
            },
        )
        assert response.status_code == 200
        assert response.json() == 2

    def test_get_count_with_run_ids(self, client, session, dag_maker):
        with dag_maker("test_get_count_with_run_ids"):
            EmptyOperator(task_id="task1")

        dag_maker.create_dagrun(run_id="run1", logical_date=timezone.datetime(2025, 1, 1))
        dag_maker.create_dagrun(run_id="run2", logical_date=timezone.datetime(2025, 1, 2))

        session.commit()

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "test_get_count_with_run_ids", "run_ids": ["run1", "run2"]},
        )
        assert response.status_code == 200
        assert response.json() == 2

    def test_get_count_with_task_group(self, client, session, dag_maker):
        with dag_maker(dag_id="test_dag", serialized=True):
            with TaskGroup("group1"):
                EmptyOperator(task_id="task1")
                EmptyOperator(task_id="task2")

            with TaskGroup("group2"):
                EmptyOperator(task_id="task3")

        dag_maker.create_dagrun(session=session)
        session.commit()

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "test_dag", "task_group_id": "group1"},
        )
        assert response.status_code == 200
        assert response.json() == 2

    def test_get_count_task_group_not_found(self, client, session, dag_maker):
        with dag_maker(dag_id="test_get_count_task_group_not_found", serialized=True):
            with TaskGroup("group1"):
                EmptyOperator(task_id="task1")
        dag_maker.create_dagrun(session=session)

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "test_get_count_task_group_not_found", "task_group_id": "non_existent_group"},
        )
        assert response.status_code == 404
        assert response.json()["detail"] == {
            "reason": "not_found",
            "message": "Task group non_existent_group not found in DAG test_get_count_task_group_not_found",
        }

    def test_get_count_dag_not_found(self, client, session):
        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "non_existent_dag", "task_group_id": "group1"},
        )
        assert response.status_code == 404
        assert response.json()["detail"] == {
            "reason": "not_found",
            "message": "The Dag with ID: `non_existent_dag` was not found",
        }

    def test_get_count_with_none_state(self, client, session, create_task_instance):
        create_task_instance(task_id="task1", dag_id="get_count_with_none", state=None)
        session.commit()

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "get_count_with_none", "states": ["null"]},
        )
        assert response.status_code == 200
        assert response.json() == 1

    def test_get_count_with_mixed_states(self, client, session, create_task_instance):
        create_task_instance(task_id="task1", state=State.SUCCESS, run_id="runid1", dag_id="mixed_states")
        create_task_instance(task_id="task2", state=None, run_id="runid2", dag_id="mixed_states")
        session.commit()

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "mixed_states", "states": [State.SUCCESS, "null"]},
        )
        assert response.status_code == 200
        assert response.json() == 2

    def test_get_count_with_map_index_less_than_zero(self, client, session, create_task_instance):
        create_task_instance(task_id="task1", state=State.SUCCESS, run_id="runid1", dag_id="map_index_test")
        session.commit()

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": "map_index_test", "states": [State.SUCCESS], "map_index": -1},
        )
        assert response.status_code == 200
        assert response.json() == 1

    def test_get_count_with_multiple_tasks_and_map_index_less_than_zero(
        self, dag_maker, client, session, create_task_instance
    ):
        with dag_maker("test_get_count_with_multiple_tasks_and_map_index_less_than_zero"):
            EmptyOperator(task_id="task1")
            EmptyOperator(task_id="task2")
            EmptyOperator(task_id="task3")

        dr = dag_maker.create_dagrun()

        tis = dr.get_task_instances()

        # Set different states for the task instances
        for ti, state in zip(tis, [State.SUCCESS, State.FAILED, State.SKIPPED]):
            ti.state = state
            session.merge(ti)
        session.commit()

        response = client.get(
            "/execution/task-instances/count",
            params={
                "dag_id": "test_get_count_with_multiple_tasks_and_map_index_less_than_zero",
                "map_index": -1,
            },
        )
        assert response.status_code == 200
        assert response.json() == 3

    @pytest.mark.parametrize(
        ("map_index", "dynamic_task_args", "expected_count"),
        (
            pytest.param(None, [1, 2, 3], 4, id="use-default-map-index"),
            pytest.param(-1, [1, 2, 3], 1, id="map-index-(-1)"),
            pytest.param(0, [1, 2, 3], 1, id="map-index-0"),
            pytest.param(1, [1, 2, 3], 1, id="map-index-1"),
            pytest.param(2, [1, 2, 3], 1, id="map-index-2"),
        ),
    )
    def test_get_count_for_dynamic_task_mapping(
        self, dag_maker, client, session, map_index, dynamic_task_args, expected_count
    ):
        """
        case 1: map_index is None, it should fetch all the tasks
        other cases: when map index is provided, it should return the count of tasks that falls under the map index
        """
        with dag_maker(session=session) as dag:
            EmptyOperator(task_id="op1")

            @dag.task()
            def add_one(x):
                return [x + 1]

            add_one.expand(x=dynamic_task_args)

        dr = dag_maker.create_dagrun()

        tis = dr.get_task_instances()

        for ti in tis:
            ti.state = State.SUCCESS
            session.merge(ti)
        session.commit()

        map_index = {} if map_index is None else {"map_index": map_index}

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": dr.dag_id, "run_ids": [dr.run_id], **map_index},
        )
        assert response.status_code == 200
        assert response.json() == expected_count

    @pytest.mark.parametrize(
        ("map_index", "dynamic_task_args", "task_ids", "task_group_name", "expected_count"),
        (
            pytest.param(None, [1, 2, 3], None, None, 5, id="use-default-map-index-None"),
            pytest.param(0, [1, 2, 3], None, None, 1, id="with-map-index-0-no-task-group"),
            pytest.param(-1, [1, 2, 3], ["task1"], None, 1, id="with-task-ids-and-map-index-(-1)"),
            pytest.param(None, [1, 2, 3], None, "group1", 4, id="with-task-group-id-and-map-index-None"),
            pytest.param(0, [1, 2, 3], None, "group1", 1, id="with-task-group-id-and-map-index-0"),
            pytest.param(-1, [1, 2, 3], None, "group1", 1, id="with-task-group-id-and-map-index-(-1)"),
        ),
    )
    def test_get_count_mix_of_task_and_task_group_dynamic_task_mapping(
        self,
        dag_maker,
        client,
        session,
        map_index,
        dynamic_task_args,
        task_ids,
        task_group_name,
        expected_count,
    ):
        """
        case 1: map_index is None, task_ids is None, task_group_name is None, it should fetch all the tasks
        case 2: when map index -1 and provided task_ids, it should return the count of task_ids
        case 3: when map index is None and provided task_group_id, it should return the count of tasks under the task group
        case 4: when map index is 0 and provided task_group_id, it should return the count of tasks under the task group that falls map index =0
        case 5: when map index is -1 and provided task_group_id, it should return the count of tasks under the task group that falls map index =-1 i.e this task is not mapped
        """

        with dag_maker(session=session, serialized=True) as dag:
            EmptyOperator(task_id="task1")

            with TaskGroup("group1"):

                @dag.task()
                def add_one(x):
                    return [x + 1]

                add_one.expand(x=dynamic_task_args)

                EmptyOperator(task_id="task2")

        dr = dag_maker.create_dagrun(session=session)

        session.commit()
        params = {}

        if task_ids:
            params["task_ids"] = task_ids
        if task_group_name:
            params["task_group_id"] = task_group_name
        if map_index is not None:
            params["map_index"] = map_index

        response = client.get(
            "/execution/task-instances/count",
            params={"dag_id": dr.dag_id, "run_ids": [dr.run_id], **params},
        )
        assert response.status_code == 200
        assert response.json() == expected_count


class TestGetPreviousTI:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_get_previous_ti_basic(self, client, session, create_task_instance):
        """Test basic get_previous_ti without filters."""
        # Create TIs with different logical dates
        create_task_instance(
            task_id="test_task",
            state=State.SUCCESS,
            logical_date=timezone.datetime(2025, 1, 1),
            run_id="run1",
        )
        create_task_instance(
            task_id="test_task",
            state=State.SUCCESS,
            logical_date=timezone.datetime(2025, 1, 2),
            run_id="run2",
        )
        session.commit()

        response = client.get(
            "/execution/task-instances/previous/dag/test_task",
            params={
                "logical_date": "2025-01-02T00:00:00Z",
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert data["task_id"] == "test_task"
        assert data["dag_id"] == "dag"
        assert data["run_id"] == "run1"
        assert data["state"] == State.SUCCESS

    def test_get_previous_ti_with_state_filter(self, client, session, create_task_instance):
        """Test get_previous_ti with state filter."""
        # Create TIs with different states
        create_task_instance(
            task_id="test_task",
            state=State.FAILED,
            logical_date=timezone.datetime(2025, 1, 1),
            run_id="run1",
        )
        create_task_instance(
            task_id="test_task",
            state=State.SUCCESS,
            logical_date=timezone.datetime(2025, 1, 2),
            run_id="run2",
        )
        create_task_instance(
            task_id="test_task",
            state=State.FAILED,
            logical_date=timezone.datetime(2025, 1, 3),
            run_id="run3",
        )
        session.commit()

        # Query for previous successful TI before 2025-01-03
        response = client.get(
            "/execution/task-instances/previous/dag/test_task",
            params={
                "logical_date": "2025-01-03T00:00:00Z",
                "state": State.SUCCESS,
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert data["task_id"] == "test_task"
        assert data["run_id"] == "run2"
        assert data["state"] == State.SUCCESS

    def test_get_previous_ti_with_map_index_filter(self, client, session, create_task_instance):
        """Test get_previous_ti with map_index filter for mapped tasks."""
        # Create TIs with different map_index values
        # map_index=0 in run1
        create_task_instance(
            task_id="test_task",
            state=State.SUCCESS,
            logical_date=timezone.datetime(2025, 1, 1),
            run_id="run1",
            map_index=0,
        )
        # map_index=1 in run1_alt (different logical date to avoid constraint)
        create_task_instance(
            task_id="test_task",
            state=State.SUCCESS,
            logical_date=timezone.datetime(2025, 1, 1, 12, 0, 0),
            run_id="run1_alt",
            map_index=1,
        )
        # map_index=0 in run2
        create_task_instance(
            task_id="test_task",
            state=State.SUCCESS,
            logical_date=timezone.datetime(2025, 1, 2),
            run_id="run2",
            map_index=0,
        )
        session.commit()

        # Query for previous TI with map_index=0 before 2025-01-02
        response = client.get(
            "/execution/task-instances/previous/dag/test_task",
            params={
                "logical_date": "2025-01-02T00:00:00Z",
                "map_index": 0,
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert data["run_id"] == "run1"
        assert data["map_index"] == 0

    def test_get_previous_ti_not_found(self, client, session):
        """Test get_previous_ti when no previous TI exists."""
        response = client.get(
            "/execution/task-instances/previous/dag/test_task",
        )
        assert response.status_code == 200
        assert response.json() is None

    def test_get_previous_ti_returns_most_recent(self, client, session, create_task_instance):
        """Test that get_previous_ti returns the most recent matching TI."""
        # Create multiple TIs
        for i in range(5):
            create_task_instance(
                task_id="test_task",
                state=State.SUCCESS,
                logical_date=timezone.datetime(2025, 1, i + 1),
                run_id=f"run{i + 1}",
            )
        session.commit()

        # Query for TI before 2025-01-05
        response = client.get(
            "/execution/task-instances/previous/dag/test_task",
            params={
                "logical_date": "2025-01-05T00:00:00Z",
            },
        )
        assert response.status_code == 200
        data = response.json()
        # Should return the most recent one (2025-01-04)
        assert data["run_id"] == "run4"

    def test_get_previous_ti_with_all_filters(self, client, session, create_task_instance):
        """Test get_previous_ti with all filters combined."""
        # Create TIs with different states and map_index values
        create_task_instance(
            task_id="test_task",
            state=State.SUCCESS,
            logical_date=timezone.datetime(2025, 1, 1),
            run_id="target_run_1",
            map_index=0,
        )
        create_task_instance(
            task_id="test_task",
            state=State.FAILED,
            logical_date=timezone.datetime(2025, 1, 2),
            run_id="target_run_2",
            map_index=0,
        )
        create_task_instance(
            task_id="test_task",
            state=State.SUCCESS,
            logical_date=timezone.datetime(2025, 1, 3),
            run_id="target_run_3",
            map_index=1,
        )
        session.commit()

        # Query for previous successful TI before 2025-01-03 with map_index=0
        response = client.get(
            "/execution/task-instances/previous/dag/test_task",
            params={
                "logical_date": "2025-01-03T00:00:00Z",
                "state": State.SUCCESS,
                "map_index": 0,
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert data["run_id"] == "target_run_1"
        assert data["state"] == State.SUCCESS


class TestClaimRayJobExecution:
    def teardown_method(self):
        clear_db_runs()

    def test_target_is_frozen_across_retries_and_generation_changes(
        self, client, session, create_task_instance
    ):
        ti = create_task_instance(task_id="submit", state=State.RUNNING, dagrun_state=DagRunState.RUNNING)
        ti.try_number = 1
        session.commit()
        path = f"/execution/task-instances/{ti.id}/claim-rayjob-execution"
        params = {"source_try_number": 1, "execution_key": "a" * 64, "target_fingerprint": "b" * 64}
        assert client.post(path, params=params).status_code == 204
        assert client.post(path, params=params).status_code == 204
        session.refresh(ti)
        ti.try_number = 2
        session.commit()
        assert client.post(path, params=params).status_code == 409
        params["source_try_number"] = 2
        assert client.post(path, params=params).status_code == 204
        assert client.post(path, params={**params, "target_fingerprint": "c" * 64}).status_code == 409
        assert client.post(path, params={**params, "execution_key": "c" * 64}).status_code == 409
        session.expire_all()
        assert ti.dag_run.conf["_rayjob_recovery_targets"][json.dumps([ti.task_id, ti.map_index])] == {
            "execution_key": "a" * 64,
            "target_fingerprint": "b" * 64,
        }


class TestCancelChildDagRun:
    def teardown_method(self):
        clear_db_runs()

    @pytest.mark.parametrize(
        ("parent_state", "requested_try", "related", "expected"),
        [
            (DagRunState.FAILED, 2, True, 204),
            (DagRunState.RUNNING, 2, True, 409),
            (DagRunState.FAILED, 1, True, 409),
            (DagRunState.FAILED, 2, False, 403),
        ],
    )
    def test_api_owns_cancellation_state_transitions(
        self, client, session, create_task_instance, dag_maker, parent_state, requested_try, related, expected
    ):
        source = create_task_instance(
            dag_id="parent", task_id="node", state=State.RUNNING, dagrun_state=parent_state
        )
        source.try_number = 2
        with dag_maker(dag_id="child", serialized=True, session=session):
            EmptyOperator(task_id="running")
            EmptyOperator(task_id="pending")
            EmptyOperator(task_id="done")
        child = dag_maker.create_dagrun(
            run_id="child_run",
            state=DagRunState.RUNNING,
            conf={
                "workflow_context": {
                    "source_workflow_dag_id": source.dag_id if related else "unrelated",
                    "source_workflow_run_id": source.run_id,
                }
            },
            session=session,
        )
        original = {"running": State.RUNNING, "pending": State.QUEUED, "done": State.SUCCESS}
        for ti in child.get_task_instances(session=session):
            ti.state = original[ti.task_id]
        session.commit()
        response = client.post(
            f"/execution/task-instances/{source.id}/cancel-child-run",
            params={
                "source_try_number": requested_try,
                "dag_id": "child",
                "run_id": "child_run",
            },
        )
        assert response.status_code == expected
        session.expire_all()
        actual = {ti.task_id: ti.state for ti in child.get_task_instances(session=session)}
        if expected == 204:
            assert actual == {"running": State.RESTARTING, "pending": State.FAILED, "done": State.SUCCESS}
            assert child.state == DagRunState.FAILED
        else:
            assert actual == original
            assert child.state == DagRunState.RUNNING


class TestGetTaskExecutionState:
    def test_successful_submit_can_reclaim_after_run_failure_and_clear(
        self, client, session, create_task_instance
    ):
        from airflow.api_fastapi.core_api.services.public.rayjob_cancel import cancel_after_commit
        from airflow.models.taskinstance import clear_task_instances

        ti = create_task_instance(
            task_id="submit_ray_job", state=State.SUCCESS, dagrun_state=DagRunState.FAILED
        )
        session.commit()
        cancel_after_commit(session, ti.dag_id, ti.run_id, "operator")
        session.commit()
        clear_task_instances([ti], session)
        ti.dag_run.state = DagRunState.RUNNING
        ti.state = State.RUNNING
        ti.try_number += 1
        session.commit()
        response = client.get(
            "/execution/task-instances/execution-state",
            params={"dag_id": ti.dag_id, "run_id": ti.run_id, "task_id": ti.task_id},
        )
        assert response.status_code == 200
        assert "rayjob_cancel_generation" not in response.json()
        response = client.post(
            f"/execution/task-instances/{ti.id}/claim-rayjob-execution",
            params={
                "source_try_number": ti.try_number,
                "execution_key": "a" * 64,
                "target_fingerprint": "b" * 64,
            },
        )
        assert response.status_code == 204

    @pytest.mark.parametrize("scope", ["run", "node", "sibling", "rollback", "automatic"])
    def test_manual_cancel_survives_missing_binding(self, client, session, create_task_instance, scope):
        from airflow.api_fastapi.core_api.services.public.rayjob_cancel import _child_id, cancel_after_commit
        from airflow.utils.types import DagRunTriggeredByType

        parent = create_task_instance(
            dag_id="parent", task_id="run_a", state=State.RUNNING, dagrun_state=DagRunState.RUNNING
        )
        child = create_task_instance(
            dag_id="child",
            task_id="submit_ray_job",
            state=State.RUNNING,
            dagrun_state=DagRunState.RUNNING,
            run_id=_child_id("parent", parent.run_id, "a"),
        )
        child.dag_run.triggered_by = DagRunTriggeredByType.OPERATOR
        child.dag_run.conf = {
            "workflow_context": {
                "source_workflow_dag_id": "parent",
                "source_workflow_run_id": parent.run_id,
                "node_id": "a",
            }
        }
        session.commit()
        if scope == "run":
            cancel_after_commit(session, "child", child.run_id, "operator")
        elif scope == "automatic":
            parent.state = State.FAILED
        else:
            task = "run_b" if scope == "sibling" else "run_a"
            cancel_after_commit(session, "parent", parent.run_id, "operator", {(task, -1)})
        if scope == "rollback":
            session.rollback()
        else:
            session.commit()
        response = client.get(
            "/execution/task-instances/execution-state",
            params={"dag_id": "child", "run_id": child.run_id, "task_id": child.task_id},
        )
        assert response.status_code == 200
        cancelled = scope in {"run", "node"}
        assert response.json().get("rayjob_cancel_generation") == ("0" if cancelled else None)
        response = client.post(
            f"/execution/task-instances/{child.id}/claim-rayjob-execution",
            params={
                "source_try_number": child.try_number,
                "execution_key": "a" * 64,
                "target_fingerprint": "b" * 64,
            },
        )
        assert response.status_code == (409 if cancelled else 204)

    def teardown_method(self):
        clear_db_runs()

    @pytest.mark.parametrize(
        "parent_state", [DagRunState.RUNNING, DagRunState.FAILED, DagRunState.SUCCESS, None]
    )
    def test_parent_state_is_available_for_reconciliation(
        self, client, session, create_task_instance, parent_state
    ):
        if parent_state is not None:
            parent = create_task_instance(
                dag_id="workflow_parent", task_id="node", state=State.RUNNING, dagrun_state=parent_state
            )
            parent_run_id = parent.run_id
        else:
            parent_run_id = "missing_parent"
        child = create_task_instance(
            dag_id="workflow_child", task_id="submit", state=State.RUNNING, dagrun_state=DagRunState.RUNNING
        )
        child.dag_run.conf = {
            "workflow_context": {
                "source_workflow_dag_id": "workflow_parent",
                "source_workflow_run_id": parent_run_id,
            }
        }
        session.commit()
        response = client.get(
            "/execution/task-instances/execution-state",
            params={
                "dag_id": child.dag_id,
                "run_id": child.run_id,
                "task_id": child.task_id,
                "map_index": -1,
            },
        )
        assert response.status_code == 200
        assert response.json()["parent_dag_run_state"] == parent_state
        assert response.json()["state"] == "running"
        assert response.json()["dag_run_state"] == "running"

    def test_parent_failure_remains_observable_after_early_cancel_was_rejected(
        self, client, session, create_task_instance
    ):
        source = create_task_instance(
            dag_id="workflow_parent", task_id="node", state=State.RUNNING, dagrun_state=DagRunState.RUNNING
        )
        child = create_task_instance(
            dag_id="workflow_child", task_id="submit", state=State.RUNNING, dagrun_state=DagRunState.RUNNING
        )
        child.dag_run.conf = {
            "workflow_context": {
                "source_workflow_dag_id": source.dag_id,
                "source_workflow_run_id": source.run_id,
            }
        }
        session.commit()
        response = client.post(
            f"/execution/task-instances/{source.id}/cancel-child-run",
            params={
                "source_try_number": source.try_number,
                "dag_id": child.dag_id,
                "run_id": child.run_id,
            },
        )
        assert response.status_code == 409
        session.refresh(source.dag_run)
        source.dag_run.state = DagRunState.FAILED
        session.commit()
        response = client.get(
            "/execution/task-instances/execution-state",
            params={
                "dag_id": child.dag_id,
                "run_id": child.run_id,
                "task_id": child.task_id,
            },
        )
        assert response.status_code == 200
        assert response.json()["parent_dag_run_state"] == "failed"
        assert response.json()["state"] == "running"
        assert response.json()["dag_run_state"] == "running"

    @pytest.mark.parametrize("map_index", [-1, 3])
    def test_exact_identity_and_current_attempt(self, client, session, create_task_instance, map_index):
        ti = create_task_instance(task_id="recover_ray", state=State.RUNNING, map_index=map_index)
        ti.try_number = 2
        ti.max_tries = 4
        ti.dag_run.state = DagRunState.RUNNING
        session.commit()
        response = client.get(
            "/execution/task-instances/execution-state",
            params={
                "dag_id": ti.dag_id,
                "run_id": ti.run_id,
                "task_id": ti.task_id,
                "map_index": map_index,
            },
        )
        assert response.status_code == 200
        assert response.json() == {
            "ti_id": str(ti.id),
            "try_number": 2,
            "state": "running",
            "dag_run_state": "running",
            "retry_eligible": True,
        }

    def test_missing_is_not_a_terminal_state(self, client):
        response = client.get(
            "/execution/task-instances/execution-state",
            params={
                "dag_id": "missing",
                "run_id": "missing",
                "task_id": "missing",
                "map_index": -1,
            },
        )
        assert response.status_code == 404

    def test_previous_api_version_does_not_expose_endpoint(self, client):
        response = client.get(
            "/execution/task-instances/execution-state",
            headers={"Airflow-API-Version": "2026-04-06"},
            params={"dag_id": "dag", "run_id": "test", "task_id": "task"},
        )
        assert response.status_code == 404

    @pytest.mark.usefixtures("_use_real_jwt_bearer")
    def test_ingestion_fixed_token_cannot_query_execution_state(self, client):
        with conf_vars({("api_auth", "ray_dashboard_ingestion_token"): "fixed-test-token"}):
            response = client.get(
                "/execution/task-instances/execution-state",
                headers={"Authorization": "Bearer fixed-test-token"},
                params={"dag_id": "dag", "run_id": "test", "task_id": "task"},
            )
        assert response.status_code == 403


class TestGetTaskStates:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_get_task_states_basic(self, client, session, create_task_instance):
        create_task_instance(task_id="test_task", state=State.SUCCESS)
        session.commit()

        response = client.get("/execution/task-instances/states", params={"dag_id": "dag"})
        assert response.status_code == 200
        assert response.json() == {"task_states": {"test": {"test_task": "success"}}}

    def test_get_task_states_group_id_basic(self, client, dag_maker, session):
        with dag_maker(dag_id="test_dag", serialized=True):
            with TaskGroup("group1"):
                EmptyOperator(task_id="task1")

        dag_maker.create_dagrun(session=session)
        session.commit()

        response = client.get(
            "/execution/task-instances/states",
            params={"dag_id": "test_dag", "task_group_id": "group1"},
        )
        assert response.status_code == 200
        assert response.json() == {
            "task_states": {
                "test": {
                    "group1.task1": None,
                },
            },
        }

    def test_get_task_states_with_task_group_id_and_task_id(self, client, session, dag_maker):
        with dag_maker("test_get_task_group_states_with_multiple_task_tasks", serialized=True):
            with TaskGroup("group1"):
                EmptyOperator(task_id="task1")
            EmptyOperator(task_id="task2")

        dr = dag_maker.create_dagrun()

        tis = dr.get_task_instances()

        # Set different states for the task instances
        for ti, state in zip(tis, [State.SUCCESS, State.FAILED]):
            ti.state = state
            session.merge(ti)
        session.commit()

        response = client.get(
            "/execution/task-instances/states",
            params={
                "dag_id": "test_get_task_group_states_with_multiple_task_tasks",
                "task_group_id": "group1",
            },
        )
        assert response.status_code == 200
        assert response.json() == {
            "task_states": {
                "test": {
                    "group1.task1": "success",
                },
            },
        }

    def test_get_task_group_states_with_multiple_task(self, client, session, dag_maker):
        with dag_maker("test_get_task_group_states_with_multiple_task_tasks", serialized=True):
            with TaskGroup("group1"):
                EmptyOperator(task_id="task1")
                EmptyOperator(task_id="task2")
                EmptyOperator(task_id="task3")

        dr = dag_maker.create_dagrun()

        tis = dr.get_task_instances()

        # Set different states for the task instances
        for ti, state in zip(tis, [State.SUCCESS, State.FAILED, State.SKIPPED]):
            ti.state = state
            session.merge(ti)
        session.commit()

        response = client.get(
            "/execution/task-instances/states",
            params={
                "dag_id": "test_get_task_group_states_with_multiple_task_tasks",
                "task_group_id": "group1",
            },
        )
        assert response.status_code == 200
        assert response.json() == {
            "task_states": {
                "test": {
                    "group1.task1": "success",
                    "group1.task2": "failed",
                    "group1.task3": "skipped",
                },
            },
        }

    def test_get_task_group_states_with_logical_dates(self, client, session, dag_maker):
        with dag_maker("test_get_task_group_states_with_logical_dates", serialized=True):
            with TaskGroup("group1"):
                EmptyOperator(task_id="task1")

        date1 = timezone.datetime(2025, 1, 1)
        date2 = timezone.datetime(2025, 1, 2)

        dag_maker.create_dagrun(run_id="test_run_id1", logical_date=date1)
        dag_maker.create_dagrun(run_id="test_run_id2", logical_date=date2)

        session.commit()

        response = client.get(
            "/execution/task-instances/states",
            params={
                "dag_id": "test_get_task_group_states_with_logical_dates",
                "logical_dates": [date1.isoformat(), date2.isoformat()],
                "task_group_id": "group1",
            },
        )
        assert response.status_code == 200
        assert response.json() == {
            "task_states": {
                "test_run_id1": {
                    "group1.task1": None,
                },
                "test_run_id2": {
                    "group1.task1": None,
                },
            },
        }

    def test_get_task_group_states_with_run_ids(self, client, session, dag_maker):
        with dag_maker("test_get_task_group_states_with_run_ids", serialized=True):
            with TaskGroup("group1"):
                EmptyOperator(task_id="task1")

        dag_maker.create_dagrun(run_id="run1", logical_date=timezone.datetime(2025, 1, 1))
        dag_maker.create_dagrun(run_id="run2", logical_date=timezone.datetime(2025, 1, 2))

        session.commit()

        response = client.get(
            "/execution/task-instances/states",
            params={
                "dag_id": "test_get_task_group_states_with_run_ids",
                "run_ids": ["run1", "run2"],
                "task_group_id": "group1",
            },
        )
        assert response.status_code == 200
        assert response.json() == {
            "task_states": {
                "run1": {
                    "group1.task1": None,
                },
                "run2": {
                    "group1.task1": None,
                },
            },
        }

    def test_get_task_states_task_group_not_found(self, client, session, dag_maker):
        with dag_maker(dag_id="test_get_task_states_task_group_not_found", serialized=True):
            with TaskGroup("group1"):
                EmptyOperator(task_id="task1")
        dag_maker.create_dagrun(session=session)

        response = client.get(
            "/execution/task-instances/states",
            params={
                "dag_id": "test_get_task_states_task_group_not_found",
                "task_group_id": "non_existent_group",
            },
        )
        assert response.status_code == 404
        assert response.json()["detail"] == {
            "reason": "not_found",
            "message": "Task group non_existent_group not found in DAG test_get_task_states_task_group_not_found",
        }

    def test_get_task_states_dag_not_found(self, client, session):
        response = client.get(
            "/execution/task-instances/states",
            params={"dag_id": "non_existent_dag", "task_group_id": "group1"},
        )
        assert response.status_code == 404
        assert response.json()["detail"] == {
            "reason": "not_found",
            "message": "The Dag with ID: `non_existent_dag` was not found",
        }

    @pytest.mark.parametrize(
        ("map_index", "dynamic_task_args", "states", "expected"),
        (
            pytest.param(
                None,
                [1, 2, 3],
                {"-1": State.SUCCESS, "0": State.SUCCESS, "1": State.SUCCESS, "2": State.SUCCESS},
                {"task1": "success", "add_one_0": "success", "add_one_1": "success", "add_one_2": "success"},
                id="with-default-map-index-None",
            ),
            pytest.param(
                0,
                [1, 2, 3],
                {"-1": State.SUCCESS, "0": State.FAILED, "1": State.SUCCESS, "2": State.SUCCESS},
                {"add_one_0": "failed"},
                id="with-map-index-0",
            ),
            pytest.param(
                1,
                [1, 2, 3],
                {"-1": State.SUCCESS, "0": State.SUCCESS, "1": State.FAILED, "2": State.SUCCESS},
                {"add_one_1": "failed"},
                id="with-map-index-1",
            ),
        ),
    )
    def test_get_task_states_for_dynamic_task_mapping(
        self, dag_maker, client, session, map_index, dynamic_task_args, states, expected
    ):
        """
        case 1: map_index is None, it should fetch all the tasks
        other cases: when map index is provided, it should return the count of tasks that falls under the map index
        """
        with dag_maker(session=session, serialized=True) as dag:
            EmptyOperator(task_id="task1")

            @dag.task()
            def add_one(x):
                return [x + 1]

            add_one.expand(x=dynamic_task_args)

        dr = dag_maker.create_dagrun()

        tis = dr.get_task_instances()
        for ti in tis:
            ti.state = states.get(str(ti.map_index))
            session.merge(ti)
        session.commit()

        map_index = {} if map_index is None else {"map_index": map_index}

        response = client.get("/execution/task-instances/states", params={"dag_id": dr.dag_id, **map_index})
        assert response.status_code == 200
        assert response.json() == {"task_states": {dr.run_id: expected}}

    @pytest.mark.parametrize(
        ("map_index", "dynamic_task_args", "task_ids", "task_group_name", "states", "expected"),
        (
            pytest.param(
                None,
                [1, 2, 3],
                None,
                None,
                {"-1": State.SUCCESS, "0": State.SUCCESS, "1": State.SUCCESS, "2": State.SUCCESS},
                {
                    "group1.add_one_0": "success",
                    "group1.add_one_1": "success",
                    "group1.add_one_2": "success",
                    "group1.task2": "success",
                    "task1": "success",
                },
                id="with-default-map-index-None",
            ),
            pytest.param(
                0,
                [1, 2, 3],
                None,
                None,
                {"-1": State.SUCCESS, "0": State.FAILED, "1": State.SUCCESS, "2": State.SUCCESS},
                {"group1.add_one_0": "failed"},
                id="with-map-index-0-no-task-group",
            ),
            pytest.param(
                -1,
                [1, 2, 3],
                ["task1"],
                None,
                {"-1": State.SUCCESS, "0": State.SUCCESS, "1": State.SUCCESS, "2": State.SUCCESS},
                {"task1": "success"},
                id="with-task-ids-map-index-(-1)",
            ),
            pytest.param(
                None,
                [1, 2, 3],
                None,
                "group1",
                {"-1": State.SUCCESS, "0": State.SUCCESS, "1": State.SUCCESS, "2": State.SUCCESS},
                {
                    "group1.task2": "success",
                    "group1.add_one_0": "success",
                    "group1.add_one_1": "success",
                    "group1.add_one_2": "success",
                },
                id="with-task-group-id-and-map-index-None",
            ),
            pytest.param(
                0,
                [1, 2, 3],
                None,
                "group1",
                {"-1": State.SUCCESS, "0": State.FAILED, "1": State.SUCCESS, "2": State.SUCCESS},
                {"group1.add_one_0": "failed"},
                id="with-task-group-id-and-map-index-0",
            ),
            pytest.param(
                -1,
                [1, 2, 3],
                ["task1"],
                "group1",
                {"-1": State.SUCCESS, "0": State.SUCCESS, "1": State.SUCCESS, "2": State.SUCCESS},
                {"task1": "success", "group1.task2": "success"},
                id="with-task-id-and-task-group-map-index-(-1)",
            ),
        ),
    )
    def test_get_task_states_mix_of_task_and_task_group_dynamic_task_mapping(
        self,
        dag_maker,
        client,
        session,
        map_index,
        dynamic_task_args,
        task_ids,
        task_group_name,
        states,
        expected,
    ):
        """
        case1: map_index is None, task_ids is None, task_group_name is None, it should fetch all the task states
        case2: when map index -1 and provided task_ids, it should return the task states of task_ids
        case3: when map index is None and provided task_group_id, it should return the task states of tasks under the task group and normal task states under task group
        case4: when map index is 0 and provided task_group_id, it should return the task states of tasks under the task group that falls under map index = 0
        case5: when map index is -1 and provided both task_id and task_group_id, it should return the task states of tasks under the task group that falls under map index = -1 and normal task_ids states
        """

        with dag_maker(session=session, serialized=True) as dag:
            EmptyOperator(task_id="task1")

            with TaskGroup("group1"):

                @dag.task()
                def add_one(x):
                    return [x + 1]

                add_one.expand(x=dynamic_task_args)

                EmptyOperator(task_id="task2")

        dr = dag_maker.create_dagrun(session=session)

        tis = dr.get_task_instances()
        for ti in tis:
            ti.state = states.get(str(ti.map_index))
            session.merge(ti)
        session.commit()
        params = {}

        if task_ids:
            params["task_ids"] = task_ids
        if task_group_name:
            params["task_group_id"] = task_group_name
        if map_index is not None:
            params["map_index"] = map_index

        response = client.get("/execution/task-instances/states", params={"dag_id": dr.dag_id, **params})
        assert response.status_code == 200
        assert response.json() == {"task_states": {dr.run_id: expected}}


class TestGetTaskInstanceBreadcrumbs:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.fixture(autouse=True)
    def dag_run(self, dag_maker, session):
        with dag_maker(session=session):
            for name in TaskInstanceState._member_names_:
                EmptyOperator(task_id=name)
        return dag_maker.create_dagrun(state="running")

    @pytest.fixture(autouse=True)
    def task_instances(self, dag_run, session):
        tis = {ti.task_id: ti for ti in dag_run.task_instances}
        for name, value in TaskInstanceState._member_map_.items():
            tis[name].state = value
        session.commit()
        return tis

    def test_get_breadcrumbs(self, client, dag_run):
        response = client.get(
            "/execution/task-instances/breadcrumbs",
            params={"dag_id": dag_run.dag_id, "run_id": dag_run.run_id},
        )
        assert response.status_code == 200
        assert response.json() == {  # Should find tis with terminal states.
            "breadcrumbs": [
                {
                    "duration": None,
                    "map_index": -1,
                    "operator": "EmptyOperator",
                    "state": "failed",
                    "task_id": "FAILED",
                },
                {
                    "duration": None,
                    "map_index": -1,
                    "operator": "EmptyOperator",
                    "state": "removed",
                    "task_id": "REMOVED",
                },
                {
                    "duration": None,
                    "map_index": -1,
                    "operator": "EmptyOperator",
                    "state": "skipped",
                    "task_id": "SKIPPED",
                },
                {
                    "duration": None,
                    "map_index": -1,
                    "operator": "EmptyOperator",
                    "state": "success",
                    "task_id": "SUCCESS",
                },
                {
                    "duration": None,
                    "map_index": -1,
                    "operator": "EmptyOperator",
                    "state": "upstream_failed",
                    "task_id": "UPSTREAM_FAILED",
                },
            ]
        }


class TestInvactiveInletsAndOutlets:
    @pytest.mark.parametrize(
        "logical_date",
        [
            datetime(2025, 6, 6, tzinfo=timezone.utc),
            None,
        ],
    )
    def test_ti_inactive_inlets_and_outlets(self, logical_date, client, dag_maker):
        """Test the inactive assets in inlets and outlets can be found."""
        with dag_maker("test_inlets_and_outlets"):
            EmptyOperator(
                task_id="task1",
                inlets=[Asset(name="inlet-name"), Asset(name="inlet-name", uri="but-different-uri")],
                outlets=[
                    Asset(name="outlet-name", uri="uri"),
                    Asset(name="outlet-name", uri="second-different-uri"),
                ],
            )

        dr = dag_maker.create_dagrun(logical_date=logical_date)

        task1_ti = dr.get_task_instance("task1")
        response = client.get(f"/execution/task-instances/{task1_ti.id}/validate-inlets-and-outlets")
        assert response.status_code == 200
        inactive_assets = response.json()["inactive_assets"]
        expected_inactive_assets = (
            {
                "name": "inlet-name",
                "type": "Asset",
                "uri": "but-different-uri",
            },
            {
                "name": "outlet-name",
                "type": "Asset",
                "uri": "second-different-uri",
            },
        )
        for asset in expected_inactive_assets:
            assert asset in inactive_assets

    @pytest.mark.parametrize(
        "logical_date",
        [
            datetime(2025, 6, 6, tzinfo=timezone.utc),
            None,
        ],
    )
    def test_ti_inactive_inlets_and_outlets_without_inactive_assets(self, logical_date, client, dag_maker):
        """Test the task without inactive assets in its inlets or outlets returns empty list."""
        with dag_maker("test_inlets_and_outlets_inactive"):
            EmptyOperator(
                task_id="inactive_task1",
                inlets=[Asset(name="inlet-name")],
                outlets=[Asset(name="outlet-name", uri="uri")],
            )

        dr = dag_maker.create_dagrun(logical_date=logical_date)

        task1_ti = dr.get_task_instance("inactive_task1")
        response = client.get(f"/execution/task-instances/{task1_ti.id}/validate-inlets-and-outlets")
        assert response.status_code == 200
        assert response.json() == {"inactive_assets": []}

    def test_ti_run_with_null_conf(self, client, session, create_task_instance):
        """Test that task instances can start when dag_run.conf is NULL."""
        ti = create_task_instance(
            task_id="test_ti_run_with_null_conf",
            state=State.QUEUED,
            dagrun_state=DagRunState.RUNNING,
            session=session,
        )
        # Set conf to NULL to simulate Airflow 2.x upgrade or offline migration
        ti.dag_run.conf = None
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/run",
            json={
                "state": "running",
                "pid": 100,
                "hostname": "test-hostname",
                "unixname": "test-user",
                "start_date": timezone.utcnow().isoformat(),
            },
        )

        assert response.status_code == 200, f"Response: {response.text}"
        context = response.json()
        assert context["dag_run"]["conf"] is None


class TestTIPatchRenderedMapIndex:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_ti_patch_rendered_map_index(self, client, session, create_task_instance):
        """Test updating rendered_map_index for a task instance."""
        ti = create_task_instance(
            task_id="test_ti_patch_rendered_map_index",
            state=State.RUNNING,
            session=session,
        )
        session.commit()

        rendered_map_index = "custom_label_123"
        response = client.patch(
            f"/execution/task-instances/{ti.id}/rendered-map-index",
            json=rendered_map_index,
        )

        assert response.status_code == 204
        assert response.text == ""

        session.expire_all()
        ti = session.get(TaskInstance, ti.id)
        assert ti.rendered_map_index == rendered_map_index

    def test_ti_patch_rendered_map_index_not_found(self, client, session):
        """Test 404 error when task instance does not exist."""
        fake_id = str(uuid4())
        response = client.patch(
            f"/execution/task-instances/{fake_id}/rendered-map-index",
            json="test",
        )

        assert response.status_code == 404

    def test_ti_patch_rendered_map_index_empty_string(self, client, session, create_task_instance):
        """Test that empty string is accepted (clears the rendered_map_index)."""
        ti = create_task_instance(
            task_id="test_ti_patch_rendered_map_index_empty",
            state=State.RUNNING,
            session=session,
        )
        session.commit()

        response = client.patch(
            f"/execution/task-instances/{ti.id}/rendered-map-index",
            json="",
        )

        assert response.status_code == 422


@pytest.mark.usefixtures("_use_real_jwt_bearer")
class TestTokenTypeValidation:
    """Test token scope enforcement (workload vs execution)."""

    def test_workload_scope_rejected_on_default_endpoints(self, client, session, create_task_instance):
        """workload scoped tokens should be rejected on endpoints without token:workload Security scope."""
        ti = create_task_instance(task_id="test_ti_run_heartbeat", state=State.RUNNING)
        session.commit()

        validator = mock.AsyncMock(spec=JWTValidator)
        validator.avalidated_claims.side_effect = lambda cred, validators: {
            "sub": str(ti.id),
            "scope": "workload",
            "exp": 9999999999,
            "iat": 1000000000,
        }
        lifespan.registry.register_value(JWTValidator, validator)

        payload = {"hostname": "test-host", "pid": 100}
        resp = client.put(f"/execution/task-instances/{ti.id}/heartbeat", json=payload)
        assert resp.status_code == 403
        assert "Token type 'workload' not allowed" in resp.json()["detail"]

    def test_execution_scope_accepted_on_all_endpoints(self, client, session, create_task_instance):
        """execution scoped tokens should be able to call all endpoints."""
        ti = create_task_instance(task_id="test_ti_star", state=State.RUNNING)
        session.commit()

        validator = mock.AsyncMock(spec=JWTValidator)
        validator.avalidated_claims.side_effect = lambda cred, validators: {
            "sub": str(ti.id),
            "scope": "execution",
            "exp": 9999999999,
            "iat": 1000000000,
        }
        lifespan.registry.register_value(JWTValidator, validator)

        payload = {"state": "success", "end_date": "2024-10-31T13:00:00Z"}
        resp = client.patch(f"/execution/task-instances/{ti.id}/state", json=payload)
        assert resp.status_code in [200, 204]

    def test_invalid_scope_value_rejected(self, client, session, create_task_instance):
        """Tokens with unrecognized scope values should be rejected."""
        ti = create_task_instance(task_id="test_invalid_scope", state=State.QUEUED)
        session.commit()

        validator = mock.AsyncMock(spec=JWTValidator)
        validator.avalidated_claims.side_effect = lambda cred, validators: {
            "sub": str(ti.id),
            "scope": "bogus:scope",
            "exp": 9999999999,
            "iat": 1000000000,
        }
        lifespan.registry.register_value(JWTValidator, validator)

        payload = {
            "state": "running",
            "hostname": "test-host",
            "unixname": "test-user",
            "pid": 100,
            "start_date": "2024-10-31T12:00:00Z",
        }

        resp = client.patch(f"/execution/task-instances/{ti.id}/run", json=payload)
        assert resp.status_code == 403
        assert "Invalid token scope" in resp.json()["detail"]

    def test_no_scope_defaults_to_execution(self, client, session, create_task_instance):
        """Tokens without scope claim should default to 'execution'."""
        ti = create_task_instance(task_id="test_no_scope", state=State.RUNNING)
        session.commit()

        validator = mock.AsyncMock(spec=JWTValidator)
        validator.avalidated_claims.side_effect = lambda cred, validators: {
            "sub": str(ti.id),
            "exp": 9999999999,
            "iat": 1000000000,
        }
        lifespan.registry.register_value(JWTValidator, validator)

        payload = {"state": "success", "end_date": "2024-10-31T13:00:00Z"}
        resp = client.patch(f"/execution/task-instances/{ti.id}/state", json=payload)
        assert resp.status_code in [200, 204]


class TestEmitTaskSpan:
    """Tests for the _emit_task_span function in the execution API task-instance route."""

    @pytest.fixture(autouse=True)
    def sdk_tracer_provider(self):
        self.exporter = InMemorySpanExporter()
        provider = TracerProvider(id_generator=OverrideableRandomIdGenerator())
        provider.add_span_processor(SimpleSpanProcessor(self.exporter))
        test_tracer = provider.get_tracer("test")
        with mock.patch("airflow.api_fastapi.execution_api.routes.task_instances.tracer", test_tracer):
            yield

    def _make_carriers(self):
        """Return a (dr_carrier, ti_carrier) pair built with a real SDK provider."""
        p = TracerProvider()
        t = p.get_tracer("setup")
        dr_span = t.start_span("dr")
        dr_ctx = otel_trace.set_span_in_context(dr_span)
        dr_carrier: dict = {}
        TraceContextTextMapPropagator().inject(dr_carrier, context=dr_ctx)
        ti_span = t.start_span("ti", context=dr_ctx)
        ti_ctx = otel_trace.set_span_in_context(ti_span)
        ti_carrier: dict = {}
        TraceContextTextMapPropagator().inject(ti_carrier, context=ti_ctx)
        return dr_carrier, ti_carrier

    def _make_ti(self, task_id="my_task", map_index=-1, queued_dttm=None, start_date=None):
        dr_carrier, ti_carrier = self._make_carriers()
        ti = mock.MagicMock()
        ti.dag_id = "test_dag"
        ti.task_id = task_id
        ti.run_id = "test_run"
        ti.try_number = 1
        ti.map_index = map_index
        ti.queued_dttm = queued_dttm
        ti.start_date = start_date or DEFAULT_START_DATE
        ti.dag_run.context_carrier = dr_carrier
        ti.context_carrier = ti_carrier
        return ti

    def test_emit_task_span_success_sets_ok_status(self):
        _emit_task_span(self._make_ti(), TaskInstanceState.SUCCESS)

        spans = self.exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].status.status_code == StatusCode.OK

    def test_emit_task_span_failed_sets_error_status(self):
        _emit_task_span(self._make_ti(), TaskInstanceState.FAILED)

        spans = self.exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].status.status_code == StatusCode.ERROR

    def test_emit_task_span_sets_attributes(self):
        ti = self._make_ti(task_id="my_task", map_index=2)
        _emit_task_span(ti, TaskInstanceState.SUCCESS)

        attrs = self.exporter.get_finished_spans()[0].attributes
        assert attrs["airflow.dag_id"] == "test_dag"
        assert attrs["airflow.task_id"] == "my_task"
        assert attrs["airflow.dag_run.run_id"] == "test_run"
        assert attrs["airflow.task_instance.try_number"] == 1
        assert attrs["airflow.task_instance.map_index"] == 2
        assert attrs["airflow.task_instance.state"] == TaskInstanceState.SUCCESS

    def test_emit_task_span_name_unmapped(self):
        _emit_task_span(self._make_ti(task_id="my_task", map_index=-1), TaskInstanceState.SUCCESS)
        assert self.exporter.get_finished_spans()[0].name == "task_run.my_task"

    def test_emit_task_span_name_mapped(self):
        _emit_task_span(self._make_ti(task_id="my_task", map_index=3), TaskInstanceState.SUCCESS)
        assert self.exporter.get_finished_spans()[0].name == "task_run.my_task[3]"

    def test_emit_task_span_start_time_uses_queued_dttm(self):
        queued_dttm = timezone.parse("2024-01-01T10:00:00Z")
        start_date = timezone.parse("2024-01-01T10:05:00Z")
        ti = self._make_ti(queued_dttm=queued_dttm, start_date=start_date)
        _emit_task_span(ti, TaskInstanceState.SUCCESS)

        assert self.exporter.get_finished_spans()[0].start_time == int(queued_dttm.timestamp() * 1e9)

    def test_emit_task_span_start_time_falls_back_to_start_date(self):
        start_date = timezone.parse("2024-01-01T10:05:00Z")
        ti = self._make_ti(queued_dttm=None, start_date=start_date)
        _emit_task_span(ti, TaskInstanceState.SUCCESS)

        assert self.exporter.get_finished_spans()[0].start_time == int(start_date.timestamp() * 1e9)

    def test_emit_task_span_skips_if_no_ti_carrier(self):
        ti = mock.MagicMock()
        ti.dag_run.context_carrier = {
            "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        }
        ti.context_carrier = None

        _emit_task_span(ti, TaskInstanceState.SUCCESS)
        assert len(self.exporter.get_finished_spans()) == 0

    def test_emit_task_span_skips_if_no_dagrun_carrier(self):
        ti = mock.MagicMock()
        ti.dag_run.context_carrier = None
        ti.context_carrier = {"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}

        _emit_task_span(ti, TaskInstanceState.SUCCESS)
        assert len(self.exporter.get_finished_spans()) == 0
