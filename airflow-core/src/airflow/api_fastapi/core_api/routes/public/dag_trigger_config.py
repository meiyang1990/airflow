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
"""Routes for the shared configuration used to manually trigger a DAG."""

from __future__ import annotations

import json
import zlib

import structlog
from fastapi import Depends, HTTPException, Response, status
from sqlalchemy import select

from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.dag_trigger_config import (
    DAGTriggerConfigBody,
    DAGTriggerConfigResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import requires_access_dag
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.models.dag import DagModel
from airflow.models.dag_trigger_config import DagTriggerConfig
from airflow.models.serialized_dag import SerializedDagModel

log = structlog.get_logger(__name__)

dag_trigger_config_router = AirflowRouter(tags=["DagTriggerConfig"], prefix="/dags/{dag_id}/trigger-config")


def _configured_dag_id(conf: dict) -> str:
    """Resolve the outermost DAG override through supported JSON wrappers."""
    value: object = conf
    while True:
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                return ""
        if not isinstance(value, dict):
            return ""
        # Runtime configuration merges sibling overrides over nested json_conf.
        if "dag" in value:
            dag_conf = value["dag"]
            return str(dag_conf.get("dag_id") or "").strip() if isinstance(dag_conf, dict) else ""
        if "json_conf" not in value:
            return ""
        value = value["json_conf"]


def _get_dag_trigger_config(dag_id: str, session: SessionDep) -> DagTriggerConfig | None:
    dag_model = session.scalar(select(DagModel).where(~DagModel.is_stale, DagModel.dag_id == dag_id).limit(1))
    if not dag_model:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"DAG with dag_id: '{dag_id}' not found")
    return session.get(DagTriggerConfig, dag_id)


@dag_trigger_config_router.get(
    "",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.RUN))],
)
def get_dag_trigger_config(dag_id: str, response: Response, session: SessionDep) -> DAGTriggerConfigResponse:
    """Get a DAG's shared manual-trigger configuration."""
    config = _get_dag_trigger_config(dag_id, session)
    if not config:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "No saved trigger configuration found")
    # The trigger dialog refetches its configuration whenever it opens. Prevent a browser or
    # intermediary cache from returning a configuration that has since been replaced.
    response.headers["Cache-Control"] = "no-store"
    return config


@dag_trigger_config_router.put(
    "",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND, status.HTTP_409_CONFLICT]),
    dependencies=[
        Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.RUN)),
        Depends(action_logging()),
    ],
)
def put_dag_trigger_config(
    dag_id: str, body: DAGTriggerConfigBody, session: SessionDep
) -> DAGTriggerConfigResponse:
    """Create or replace a DAG's shared manual-trigger configuration."""
    log.info("Received DAG trigger configuration", dag_id=dag_id, json_conf=body.conf.get("json_conf"))
    config = _get_dag_trigger_config(dag_id, session)
    target_id = _configured_dag_id(body.conf)
    if target_id:
        source = session.get(DagModel, dag_id)
        if source is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"DAG with dag_id: '{dag_id}' not found")
        # Use the factory's actual mapping from the parsed snapshot. Bundle
        # names and the API server's environment need not match the parser's.
        snapshot = session.scalar(SerializedDagModel.latest_item_select_object(dag_id))
        try:
            data = snapshot.data if snapshot else None
        except (ValueError, zlib.error) as exc:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"DAG_ID_RESOLUTION_FAILED: DAG {dag_id!r} has an unreadable configuration snapshot. Reparse it before saving.",
            ) from exc
        parsed_dag = data.get("dag") if isinstance(data, dict) else None
        prefix = parsed_dag.get("dag_id_config_prefix") if isinstance(parsed_dag, dict) else None
        if (
            not isinstance(parsed_dag, dict)
            or parsed_dag.get("dag_id") != dag_id
            or not isinstance(prefix, str)
        ):
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"DAG_ID_RESOLUTION_FAILED: Cannot determine the registered ID for this configuration of DAG {dag_id!r}. "
                "Update and reparse its definition before saving this configuration. "
                "The saved configuration has not been changed.",
            )
        target_id = f"{prefix}{target_id}"
        target = session.get(DagModel, target_id)
        if (
            target is not None
            and (target.relative_fileloc is not None or target.bundle_name != source.bundle_name)
            and (target.bundle_name, target.relative_fileloc) != (source.bundle_name, source.relative_fileloc)
        ):
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"DAG_ID_CONFLICT: DAG ID {target_id!r} is already registered by "
                f"{target.bundle_name}:{target.relative_fileloc}; cannot use it for "
                f"{source.bundle_name}:{source.relative_fileloc}. "
                "Choose an unused DAG ID. The saved configuration has not been changed.",
            )
    if config:
        config.conf = body.conf
    else:
        config = DagTriggerConfig(dag_id=dag_id, conf=body.conf)
        session.add(config)
    # Flush before serializing the response so ``updated_at`` is current for both
    # creates and replacements.
    session.flush()
    return config
