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
"""Task workload schemas for executor communication."""

from __future__ import annotations

import uuid
import zlib
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, Field

from airflow.executors.workloads.base import BaseDagBundleWorkload, BundleInfo

if TYPE_CHECKING:
    from airflow.api_fastapi.auth.tokens import JWTGenerator
    from airflow.models.taskinstance import TaskInstance as TIModel
    from airflow.models.taskinstancekey import TaskInstanceKey


class DagSourceValidationError(ValueError):
    """The task's bound DAG version cannot identify a consistent source file."""


class TaskInstanceDTO(BaseModel):
    """Schema for TaskInstance with minimal required fields needed for Executors and Task SDK."""

    id: uuid.UUID
    dag_version_id: uuid.UUID
    task_id: str
    dag_id: str
    run_id: str
    try_number: int
    map_index: int = -1

    pool_slots: int
    queue: str
    priority_weight: int
    executor_config: dict | None = Field(default=None, exclude=True)

    parent_context_carrier: dict | None = None
    context_carrier: dict | None = None

    # TODO: Task-SDK: Can we replace TaskInstanceKey with just the uuid across the codebase?
    @property
    def key(self) -> TaskInstanceKey:
        from airflow.models.taskinstancekey import TaskInstanceKey

        return TaskInstanceKey(
            dag_id=self.dag_id,
            task_id=self.task_id,
            run_id=self.run_id,
            try_number=self.try_number,
            map_index=self.map_index,
        )


class ExecuteTask(BaseDagBundleWorkload):
    """Execute the given Task."""

    ti: TaskInstanceDTO
    sentry_integration: str = ""

    type: Literal["ExecuteTask"] = Field(init=False, default="ExecuteTask")

    @classmethod
    def make(
        cls,
        ti: TIModel,
        dag_rel_path: Path | None = None,
        generator: JWTGenerator | None = None,
        bundle_info: BundleInfo | None = None,
        sentry_integration: str = "",
    ) -> ExecuteTask:
        """Create an ExecuteTask workload from a TaskInstance ORM model."""
        from airflow.utils.helpers import log_filename_template_renderer

        version = ti.dag_version
        if version is None or version.id != ti.dag_version_id or version.dag_id != ti.dag_id:
            raise DagSourceValidationError(f"Task {ti.id} has no consistent DAG version")
        snapshot = version.serialized_dag
        if snapshot is None or snapshot.dag_version_id != version.id or snapshot.dag_id != ti.dag_id:
            raise DagSourceValidationError(
                f"DAG version {version.id} has no consistent configuration snapshot"
            )
        try:
            data = snapshot.data
        except (ValueError, zlib.error) as exc:
            raise DagSourceValidationError(
                f"DAG version {version.id} has an unreadable configuration snapshot"
            ) from exc
        dag_data = data.get("dag") if isinstance(data, dict) else None
        if not isinstance(dag_data, dict) or dag_data.get("dag_id") != ti.dag_id:
            raise DagSourceValidationError(
                f"DAG version {version.id} has no consistent configuration snapshot"
            )
        relative_fileloc = dag_data.get("relative_fileloc")
        if not isinstance(relative_fileloc, str) or not relative_fileloc:
            raise DagSourceValidationError(f"DAG version {version.id} has no source path")
        source_path = Path(relative_fileloc)
        if source_path.is_absolute() or source_path == Path(".") or ".." in source_path.parts:
            raise DagSourceValidationError(
                f"DAG version {version.id} has an invalid source path: {relative_fileloc!r}"
            )
        if dag_rel_path is not None and dag_rel_path != source_path:
            raise DagSourceValidationError(f"Task source path conflicts with DAG version {version.id}")
        if not version.bundle_name:
            raise DagSourceValidationError(f"DAG version {version.id} has no source bundle")

        ser_ti = TaskInstanceDTO.model_validate(ti, from_attributes=True)
        expected_bundle = BundleInfo(name=version.bundle_name, version=ti.dag_run.bundle_version)
        if bundle_info is not None and bundle_info != expected_bundle:
            raise DagSourceValidationError(f"Task source bundle conflicts with DAG version {version.id}")
        if not bundle_info:
            bundle_info = expected_bundle
        fname = log_filename_template_renderer()(ti=ti)

        return cls(
            ti=ser_ti,
            dag_rel_path=source_path,
            token=cls.generate_token(str(ti.id), generator),
            log_path=fname,
            bundle_info=bundle_info,
            sentry_integration=sentry_integration,
        )
