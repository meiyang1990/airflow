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
from unittest.mock import patch

import pytest
from sqlalchemy import delete, select

from airflow.dag_processing.collection import update_dag_parsing_results_in_db
from airflow.models import DagModel, DagRun
from airflow.models.dag_trigger_config import DagTriggerConfig
from airflow.models.errors import ParseImportError
from airflow.models.serialized_dag import SerializedDagModel
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG
from airflow.serialization.serialized_objects import LazyDeserializedDAG

from tests_common.test_utils.api_fastapi import _check_last_log
from tests_common.test_utils.db import (
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_import_errors,
    clear_db_logs,
    clear_db_runs,
    clear_db_serialized_dags,
)

pytestmark = pytest.mark.db_test

DAG_ID = "test_dag"
URL = f"/dags/{DAG_ID}/trigger-config"


class TestDagTriggerConfig:
    @pytest.fixture(autouse=True)
    def setup(self, dag_maker, session):
        session.execute(delete(DagTriggerConfig))
        session.commit()
        clear_db_runs()
        clear_db_import_errors()
        clear_db_dags()
        clear_db_dag_bundles()
        clear_db_serialized_dags()
        clear_db_logs()

        with dag_maker(DAG_ID, schedule=None, dag_id_config_prefix=""):
            EmptyOperator(task_id="task")
        dag_maker.sync_dagbag_to_db()
        yield
        session.rollback()
        clear_db_runs()
        clear_db_import_errors()
        clear_db_serialized_dags()
        clear_db_dags()

    def test_save_get_and_replace_configuration_without_dag_run(self, test_client, session):
        conf = {"json_conf": {"environment": "staging"}, "batch_size": 100}
        initial_response = test_client.put(URL, json={"conf": conf})

        assert initial_response.status_code == 200
        assert initial_response.json()["dag_id"] == DAG_ID
        assert initial_response.json()["conf"] == conf
        assert initial_response.json()["updated_at"]
        assert session.scalars(select(DagTriggerConfig).where(DagTriggerConfig.dag_id == DAG_ID)).all()
        assert session.scalar(select(DagTriggerConfig).where(DagTriggerConfig.dag_id == DAG_ID)).conf == conf
        assert not session.scalars(select(DagRun).where(DagRun.dag_id == DAG_ID)).all()
        _check_last_log(
            session,
            dag_id=DAG_ID,
            event="put_dag_trigger_config",
            logical_date=None,
            expected_extra={"method": "PUT"},
        )

    def test_replace_configuration(self, test_client, session):
        test_client.put(URL, json={"conf": {"json_conf": {"old": True}}})
        replacement_response = test_client.put(URL, json={"conf": {"json_conf": {}}})

        assert replacement_response.status_code == 200
        assert replacement_response.json()["conf"] == {"json_conf": {}}
        assert (
            len(session.scalars(select(DagTriggerConfig).where(DagTriggerConfig.dag_id == DAG_ID)).all()) == 1
        )
        get_response = test_client.get(URL)

        assert get_response.json()["conf"] == {"json_conf": {}}
        assert get_response.headers["cache-control"] == "no-store"

    @pytest.mark.parametrize("existing", [False, True])
    @pytest.mark.parametrize("as_string", [False, True])
    def test_conflicting_id_returns_details_without_saving(self, test_client, session, existing, as_string):
        source = session.get(DagModel, DAG_ID)
        session.add(
            DagModel(
                dag_id="occupied",
                bundle_name=source.bundle_name,
                relative_fileloc="other.py",
                fileloc="/dags/other.py",
            )
        )
        session.commit()
        original = {"json_conf": {"keep": True}}
        if existing:
            assert test_client.put(URL, json={"conf": original}).status_code == 200
        json_conf = {"dag": {"dag_id": "occupied"}}
        response = test_client.put(
            URL, json={"conf": {"json_conf": json.dumps(json_conf) if as_string else json_conf}}
        )

        assert response.status_code == 409
        detail = response.json()["detail"]
        assert "DAG_ID_CONFLICT" in detail
        assert "occupied" in detail
        assert f"{source.bundle_name}:other.py" in detail
        assert f"{source.bundle_name}:{source.relative_fileloc}" in detail
        session.expire_all()
        saved = session.get(DagTriggerConfig, DAG_ID)
        assert (saved.conf if saved else None) == (original if existing else None)
        assert not session.scalars(select(DagRun).where(DagRun.dag_id == DAG_ID)).all()

    @pytest.mark.parametrize("target_id", [DAG_ID, "unused_id", "same_file_alias"])
    def test_current_free_or_same_file_id_can_be_saved(self, test_client, session, target_id):
        source = session.get(DagModel, DAG_ID)
        session.add(
            DagModel(
                dag_id="same_file_alias",
                bundle_name=source.bundle_name,
                relative_fileloc=source.relative_fileloc,
                fileloc=source.fileloc,
            )
        )
        session.commit()
        conf = {"json_conf": {"dag": {"dag_id": target_id}}}
        response = test_client.put(URL, json={"conf": conf})

        assert response.status_code == 200
        assert response.json()["conf"] == conf

    @pytest.mark.parametrize("relative_fileloc", [None, "other.py"])
    @pytest.mark.parametrize("same_bundle", [True, False])
    def test_only_released_stale_id_can_be_reused(
        self, test_client, session, relative_fileloc, same_bundle, testing_dag_bundle
    ):
        source = session.get(DagModel, DAG_ID)
        session.add(
            DagModel(
                dag_id="old_id",
                bundle_name=source.bundle_name if same_bundle else "testing",
                relative_fileloc=relative_fileloc,
                is_stale=True,
            )
        )
        session.commit()
        response = test_client.put(URL, json={"conf": {"json_conf": {"dag": {"dag_id": "old_id"}}}})
        assert response.status_code == (200 if relative_fileloc is None and same_bundle else 409)

    @pytest.mark.parametrize("prefix", ["main_", "test_", "dev_", ""])
    @pytest.mark.parametrize("occupied", [False, True])
    @pytest.mark.parametrize("raw_id", [" occupied ", "main_occupied", 123])
    def test_conflict_check_uses_parsed_id_mapping(
        self, dag_maker, test_client, session, prefix, occupied, raw_id
    ):
        # A nonstandard bundle name prevents inferring policy from the name.
        # An unprefixed DAG whose raw ID starts with main_ must remain unprefixed.
        source_id = f"{prefix}source" if prefix else "main_source"
        with dag_maker(
            source_id,
            bundle_name="custom_bundle",
            relative_fileloc="source.py",
            dag_id_config_prefix=prefix,
            session=session,
        ):
            EmptyOperator(task_id="task")
        target_id = f"{prefix}{str(raw_id).strip()}"
        if occupied:
            session.add(DagModel(dag_id=target_id, bundle_name="custom_bundle", relative_fileloc="other.py"))
            session.commit()
        snapshot = session.scalar(SerializedDagModel.latest_item_select_object(source_id))
        assert snapshot.data["dag"]["dag_id_config_prefix"] == prefix
        conf = {"json_conf": {"dag": {"dag_id": raw_id}}}

        response = test_client.put(f"/dags/{source_id}/trigger-config", json={"conf": conf})

        assert response.status_code == (409 if occupied else 200)
        session.expire_all()
        saved = session.get(DagTriggerConfig, source_id)
        if occupied:
            assert f"DAG ID {target_id!r}" in response.json()["detail"]
            assert saved is None
        else:
            assert saved.conf == conf

        # The current registered ID must also resolve through the same mapping.
        current_raw_id = "source" if prefix else "main_source"
        same_id = test_client.put(
            f"/dags/{source_id}/trigger-config",
            json={"conf": {"json_conf": {"dag": {"dag_id": current_raw_id}}}},
        )
        assert same_id.status_code == 200

    @pytest.mark.parametrize(
        "invalid",
        [
            "missing_snapshot",
            "missing_mapping",
            "invalid_mapping",
            "wrong_dag",
            "empty_snapshot",
            "invalid_dag_shape",
            "invalid_compressed_snapshot",
        ],
    )
    def test_unknown_id_mapping_fails_without_replacing_config(self, test_client, session, invalid):
        original = {"json_conf": {"keep": True}}
        assert test_client.put(URL, json={"conf": original}).status_code == 200
        snapshot = session.scalar(SerializedDagModel.latest_item_select_object(DAG_ID))
        if invalid == "missing_snapshot":
            session.delete(snapshot)
        elif invalid in {"empty_snapshot", "invalid_compressed_snapshot"}:
            snapshot._data = None
            snapshot._data_compressed = (
                b"invalid compressed data" if invalid == "invalid_compressed_snapshot" else None
            )
        else:
            data = dict(snapshot.data)
            data["dag"] = dict(data["dag"])
            if invalid == "wrong_dag":
                data["dag"]["dag_id"] = "another_dag"
            elif invalid == "missing_mapping":
                data["dag"].pop("dag_id_config_prefix", None)
            elif invalid == "invalid_dag_shape":
                data["dag"] = None
            else:
                data["dag"]["dag_id_config_prefix"] = 123
            snapshot._data = data
            snapshot._data_compressed = None
        session.commit()

        response = test_client.put(URL, json={"conf": {"json_conf": {"dag": {"dag_id": "unused_id"}}}})

        assert response.status_code == 409
        assert "DAG_ID_RESOLUTION_FAILED" in response.json()["detail"]
        session.expire_all()
        assert session.get(DagTriggerConfig, DAG_ID).conf == original

    @pytest.mark.parametrize(
        "conf",
        [
            {"json_conf": {"json_conf": {"dag": {"dag_id": "occupied"}}}},
            {"json_conf": json.dumps({"json_conf": json.dumps({"dag": {"dag_id": "occupied"}})})},
            {"json_conf": {"dag": {"dag_id": "unused"}}, "dag": {"dag_id": "occupied"}},
            {"json_conf": {"json_conf": {"dag": {"dag_id": "unused"}}, "dag": {"dag_id": "occupied"}}},
        ],
    )
    def test_nested_or_sibling_id_override_cannot_bypass_conflict_check(self, test_client, session, conf):
        source = session.get(DagModel, DAG_ID)
        session.add(DagModel(dag_id="occupied", bundle_name=source.bundle_name, relative_fileloc="other.py"))
        session.commit()

        response = test_client.put(URL, json={"conf": conf})

        assert response.status_code == 409
        assert "DAG_ID_CONFLICT" in response.json()["detail"]
        session.expire_all()
        assert session.get(DagTriggerConfig, DAG_ID) is None

    def test_healthy_sibling_remains_triggerable_while_conflict_is_reported(self, test_client, session):
        source = session.get(DagModel, DAG_ID)
        conflict = DAG(DAG_ID, schedule=None)
        healthy = DAG("healthy_sibling", schedule=None, dag_id_config_prefix="")
        EmptyOperator(task_id="task", dag=healthy)
        for dag in (conflict, healthy):
            dag.fileloc = __file__
            dag.relative_fileloc = "later.py"
        errors = {}
        update_dag_parsing_results_in_db(
            source.bundle_name,
            None,
            [LazyDeserializedDAG.from_dag(dag) for dag in (conflict, healthy)],
            errors,
            None,
            set(),
            session,
        )
        session.commit()

        response = test_client.post(
            "/dags/healthy_sibling/dagRuns", json={"dag_run_id": "manual__healthy", "logical_date": None}
        )

        assert response.status_code == 200
        assert (
            session.scalar(select(ParseImportError).where(ParseImportError.filename == "later.py"))
            is not None
        )
        assert "DAG_ID_CONFLICT" in next(iter(errors.values()))

    def test_save_logs_json_conf_received_from_the_client(self, test_client):
        json_conf = {"dag": {"tags": ["staged_pipeline"]}}

        with patch("airflow.api_fastapi.core_api.routes.public.dag_trigger_config.log.info") as log_info:
            response = test_client.put(URL, json={"conf": {"json_conf": json_conf}})

        assert response.status_code == 200
        log_info.assert_called_once_with(
            "Received DAG trigger configuration", dag_id=DAG_ID, json_conf=json_conf
        )

    def test_get_unsaved_configuration_returns_not_found(self, test_client):
        response = test_client.get(URL)

        assert response.status_code == 404
        assert response.json()["detail"] == "No saved trigger configuration found"

    def test_missing_dag_returns_not_found(self, test_client):
        response = test_client.put("/dags/missing/trigger-config", json={"conf": {"json_conf": {}}})

        assert response.status_code == 404
        assert response.json()["detail"] == "DAG with dag_id: 'missing' not found"

    @pytest.mark.parametrize("client_fixture", ["unauthenticated_test_client", "unauthorized_test_client"])
    def test_save_requires_dag_run_access(self, request, client_fixture, session):
        client = request.getfixturevalue(client_fixture)

        response = client.put(URL, json={"conf": {"json_conf": {"environment": "production"}}})

        assert response.status_code in {401, 403}
        assert session.scalar(select(DagTriggerConfig).where(DagTriggerConfig.dag_id == DAG_ID)) is None

    @pytest.mark.parametrize("conf", [[], "value", 1, None])
    def test_save_requires_a_json_object(self, test_client, conf, session):
        response = test_client.put(URL, json={"conf": conf})

        assert response.status_code == 422
        assert session.scalar(select(DagTriggerConfig).where(DagTriggerConfig.dag_id == DAG_ID)) is None

    @pytest.mark.parametrize("body", [{}, {"conf": {}}, {"conf": {"workflow": {}}}])
    @pytest.mark.parametrize("existing", [False, True])
    def test_missing_required_fields_do_not_change_configuration(self, test_client, session, body, existing):
        original = {"json_conf": {"keep": True}, "batch_size": 100}
        if existing:
            assert test_client.put(URL, json={"conf": original}).status_code == 200

        response = test_client.put(URL, json=body)

        assert response.status_code == 422
        error = response.json()["detail"][0]
        assert error["loc"] == ["body", "conf"]
        assert error["type"] == ("missing" if "conf" not in body else "value_error")
        session.expire_all()
        saved = session.get(DagTriggerConfig, DAG_ID)
        assert (saved.conf if saved else None) == (original if existing else None)

    @pytest.mark.parametrize("value", [{}, None, False, 0, "", []])
    def test_json_conf_presence_is_not_a_truthiness_check(self, test_client, value):
        conf = {"json_conf": value, "batch_size": 100}
        response = test_client.put(URL, json={"conf": conf})

        assert response.status_code == 200
        assert response.json()["conf"] == conf
