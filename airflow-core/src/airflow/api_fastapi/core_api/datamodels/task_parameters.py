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
"""Bounded task-instance parameter snapshots shared by ingestion and reads."""

from __future__ import annotations

import json
from typing import Literal

import yaml
from pydantic import AwareDatetime, Field, JsonValue, model_validator

from airflow.api_fastapi.core_api.base import StrictBaseModel


class ParameterFile(StrictBaseModel):
    """One configuration as loaded by the runtime, before and after overrides."""

    path: str = Field(max_length=4096)
    source: str = Field(max_length=4096)
    scope: str = Field(default="", max_length=255)
    fingerprint: str = Field(default="", max_length=64)
    source_yaml: str
    effective: dict[str, JsonValue]
    effective_yaml: str | None = None


class ParameterComponent(StrictBaseModel):
    """A component can be filled progressively until captured."""

    status: Literal["pending", "captured", "failed", "not_applicable"]
    collected_at: AwareDatetime
    source: str = Field(max_length=4096)
    submitted_present: bool | None = None
    submitted: JsonValue = None
    effective: dict[str, JsonValue] | None = None
    files: list[ParameterFile] = Field(default_factory=list, max_length=20)
    error: str | None = Field(default=None, max_length=1000)

    @model_validator(mode="after")
    def validate_bounds(self):
        """Enforce serialized size and nesting limits before persistence."""
        value = self.model_dump(mode="json")
        if len(json.dumps(value, ensure_ascii=False).encode()) > 1024 * 1024:
            raise ValueError("Parameter component exceeds 1 MiB")

        def check_depth(item, depth=0):
            if depth > 30:
                raise ValueError("Parameter component exceeds nesting limit")
            if isinstance(item, dict):
                for child in item.values():
                    check_depth(child, depth + 1)
            elif isinstance(item, list):
                for child in item:
                    check_depth(child, depth + 1)

        check_depth(value)
        if isinstance(self.submitted, str):
            try:
                submitted = json.loads(self.submitted)
            except ValueError:
                pass
            else:
                check_depth(submitted)
        seen_files = set()
        for file in self.files:
            identity = (file.source, file.path, file.scope)
            if identity in seen_files:
                raise ValueError("Duplicate parameter file identity")
            seen_files.add(identity)
            try:
                check_depth(yaml.safe_load(file.source_yaml))
                if file.effective_yaml is not None:
                    check_depth(yaml.safe_load(file.effective_yaml))
            except yaml.YAMLError as error:
                raise ValueError("Invalid parameter YAML") from error
        return self


class ParameterSnapshotPayload(StrictBaseModel):
    """Optional components of a single, identified execution attempt."""

    schema_version: Literal[1] = 1
    source_try_number: int | None = Field(default=None, ge=1)
    dag_id: str
    run_id: str
    task_id: str
    map_index: int = -1
    dag_json: ParameterComponent | None = None
    operator_yaml: ParameterComponent | None = None


class StoredParameterComponent(ParameterComponent):
    """A stored component with a server-computed fingerprint."""

    fingerprint: str


class TaskParameterSnapshotResponse(StrictBaseModel):
    """Identity and metadata of a stored, sanitized task-instance snapshot."""

    schema_version: Literal[1] = 1
    dag_id: str
    run_id: str
    task_id: str
    map_index: int
    sanitized: bool = True


class TaskParametersResponse(TaskParameterSnapshotResponse):
    """Stored, sanitized configuration for one task attempt."""

    try_number: int
    dag_json: StoredParameterComponent | None = None
    operator_yaml: StoredParameterComponent | None = None


class TaskJsonConfResponse(TaskParameterSnapshotResponse):
    """Submitted and effective json_conf bound to a task instance."""

    json_conf: StoredParameterComponent | None = None


class TaskOperatorYamlResponse(TaskParameterSnapshotResponse):
    """Operator YAML files and effective configuration bound to a task instance."""

    operator_yaml: StoredParameterComponent | None = None
