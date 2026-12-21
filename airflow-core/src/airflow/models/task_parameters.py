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
"""Immutable task-instance configuration, independent of Ray metrics retention."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote_plus

import yaml
from sqlalchemy import ForeignKeyConstraint, Integer, select
from sqlalchemy.orm import Mapped, mapped_column

from airflow._shared.secrets_masker import redact, should_hide_value_for_key
from airflow._shared.timezones import timezone
from airflow.models.base import Base, StringID
from airflow.utils.sqlalchemy import ExtendedJSON, UtcDateTime, next_timestamp_version

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.api_fastapi.execution_api.datamodels.ray_dashboard import RayDashboardIngestionPayload
    from airflow.models.taskinstance import TaskInstance


class ParameterSnapshotConflict(ValueError):
    """A captured parameter component cannot be replaced."""


class ParameterSnapshotLimitExceeded(ValueError):
    """Merged parameter fragments exceed the storage limits."""


# Keep snapshot masking aligned across the independently deployed reporter and API.
_CREDENTIAL = re.compile(
    r"password|passwd|passphrase|passcode|secret|token|credential|private.?key|access.?key|api.?key|authorization|signature"
    r"|(?:^|[^a-z0-9])(?:pass|pwd|pswd|auth|bearer|jwt|ak|sk)(?:$|[^a-z0-9])",
    re.IGNORECASE,
)


def _is_credential(key: str) -> bool:
    # Split camelCase before checking short aliases, so bypass and passenger stay visible.
    normalized = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", key)
    return should_hide_value_for_key(key) or bool(_CREDENTIAL.search(key) or _CREDENTIAL.search(normalized))


def _mask_query(match: re.Match[str]) -> str:
    if _is_credential(unquote_plus(match["key"])):
        return match["prefix"] + "***"
    return match[0]


_INLINE_KEY = re.compile(
    r"""(?<![\w.-])(?:["']?(?P<key>[\w.-]+)["']?[ \t]*[:=][ \t]*|--(?P<arg>[\w.-]+)[ \t]+)"""
)
_INLINE_VALUE = re.compile(
    r"""(?:(?:Bearer|Basic)[ \t]+)?(?:"(?:\\.|[^"\\])*"|'[^']*'|[^\s,'"{}&]+)""", re.IGNORECASE
)


def _mask_inline_credentials(text: str) -> str:
    """Mask assignments and CLI options while preserving their quoting."""
    if not text or not any(marker in text for marker in (":", "=", "--")):
        return text

    parts = []
    end = 0
    for match in _INLINE_KEY.finditer(text):
        key = match["key"] or match["arg"]
        if match.start() < end or not _is_credential(key):
            continue
        value = _INLINE_VALUE.match(text, match.end())
        if not value:
            continue
        quote = value[0][0] if value[0][0] in "\"'" else ""
        parts.append(text[end : value.start()] + quote + "***" + quote)
        end = value.end()
    return "".join(parts) + text[end:]


def sanitize_parameters(value: Any, *, name: str = "", depth: int = 0) -> Any:
    """Mask structured secrets, embedded YAML/JSON and credentials in URLs."""
    if depth > 30:
        raise ValueError("Parameter nesting limit exceeded")
    if _is_credential(str(name)):
        return "***"
    if isinstance(value, dict):
        sensitive_env = any(
            str(key).lower() in {"name", "key", "env", "env_name"}
            and isinstance(item, str)
            and _is_credential(item)
            for key, item in value.items()
        )
        return {
            key: "***"
            if sensitive_env and str(key).lower() == "value"
            else sanitize_parameters(item, name=key, depth=depth + 1)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [sanitize_parameters(item, depth=depth + 1) for item in value]
    if isinstance(value, str):
        if name in {"source_yaml", "effective_yaml", "submitted"}:
            try:
                loaded = yaml.safe_load(value)
                if isinstance(loaded, (dict, list)):
                    safe = sanitize_parameters(loaded)
                    return (
                        yaml.safe_dump(safe, allow_unicode=True, sort_keys=False)
                        if name in {"source_yaml", "effective_yaml"}
                        else json.dumps(safe, ensure_ascii=False)
                    )
            except yaml.YAMLError:
                return "[unavailable: invalid configuration text]"
        value = re.sub(r"(://)[^/@\s]+@", r"\1***@", value)
        value = re.sub(r"(?P<prefix>[?&](?P<key>[^?&#=\s]+)=)[^&#\s]*", _mask_query, value)
        return redact(_mask_inline_credentials(value), max_depth=30)
    return value


class TaskAttemptParameterSnapshot(Base):
    """Legacy attempt snapshots retained to preserve pre-upgrade history."""

    __tablename__ = "task_parameter_snapshot"

    dag_id: Mapped[str] = mapped_column(StringID(), primary_key=True)
    run_id: Mapped[str] = mapped_column(StringID(), primary_key=True)
    task_id: Mapped[str] = mapped_column(StringID(), primary_key=True)
    map_index: Mapped[int] = mapped_column(Integer, primary_key=True)
    try_number: Mapped[int] = mapped_column(Integer, primary_key=True)
    dag_json: Mapped[dict[str, Any] | None] = mapped_column(ExtendedJSON, nullable=True)
    operator_yaml: Mapped[dict[str, Any] | None] = mapped_column(ExtendedJSON, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            [dag_id, task_id, run_id, map_index],
            [
                "task_instance.dag_id",
                "task_instance.task_id",
                "task_instance.run_id",
                "task_instance.map_index",
            ],
            name="task_parameters_ti_fkey",
            ondelete="CASCADE",
            onupdate="CASCADE",
        ),
    )


class TaskParameterSnapshot(Base):
    """One snapshot bound to a task instance, shared by every execution attempt."""

    __tablename__ = "task_instance_parameter_snapshot"

    dag_id: Mapped[str] = mapped_column(StringID(), primary_key=True)
    run_id: Mapped[str] = mapped_column(StringID(), primary_key=True)
    task_id: Mapped[str] = mapped_column(StringID(), primary_key=True)
    map_index: Mapped[int] = mapped_column(Integer, primary_key=True)
    dag_json: Mapped[dict[str, Any] | None] = mapped_column(ExtendedJSON, nullable=True)
    operator_yaml: Mapped[dict[str, Any] | None] = mapped_column(ExtendedJSON, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)

    __mapper_args__ = {"version_id_col": updated_at, "version_id_generator": False}

    __table_args__ = (
        ForeignKeyConstraint(
            [dag_id, task_id, run_id, map_index],
            [
                "task_instance.dag_id",
                "task_instance.task_id",
                "task_instance.run_id",
                "task_instance.map_index",
            ],
            name="task_instance_parameters_ti_fkey",
            ondelete="CASCADE",
            onupdate="CASCADE",
        ),
    )


def parameter_fingerprint(component: dict) -> str:
    content = {key: value for key, value in component.items() if key not in {"collected_at", "fingerprint"}}
    return hashlib.sha256(
        json.dumps(content, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def store_task_parameters(
    *, task_instance: TaskInstance, payload: RayDashboardIngestionPayload, session: Session
) -> TaskParameterSnapshot:
    """Merge a snapshot using timestamp CAS; stale writers must retry from fresh data."""
    identity = dict(
        dag_id=task_instance.dag_id,
        run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=task_instance.map_index,
    )
    snapshot = session.scalar(select(TaskParameterSnapshot).filter_by(**identity))
    changed = snapshot is None
    if snapshot is None:
        snapshot = TaskParameterSnapshot(**identity)
        session.add(snapshot)
    parameters = payload.parameter_snapshot
    if parameters is None:
        raise ValueError("Parameter snapshot is required")
    if parameters.source_try_number is not None and parameters.source_try_number >= payload.try_number:
        raise ParameterSnapshotConflict("Recovery source must be an earlier attempt")
    for key in ("dag_json", "operator_yaml"):
        component = getattr(parameters, key)
        if component is None:
            continue
        previous = getattr(snapshot, key)
        if previous is not None and key == "operator_yaml":
            if previous["status"] in {"captured", "not_applicable"}:
                continue
            previous_files = {(f["source"], f["path"], f["scope"]): f for f in previous["files"]}
            if (
                component.status == "pending"
                and component.files
                and not any(
                    previous.get(field) is None and getattr(component, field) is not None
                    for field in ("submitted", "submitted_present", "effective")
                )
                and all((f.source, f.path, f.scope) in previous_files for f in component.files)
            ):
                continue
            component = component.model_copy(
                update={
                    "files": [
                        file
                        for file in component.files
                        if (file.source, file.path, file.scope) not in previous_files
                    ]
                }
            )
        safe = sanitize_parameters(component.model_dump(mode="json"))
        if previous is not None:
            submitted = previous.get("submitted")
            submitted_present = previous.get("submitted_present")
            if submitted_present is not None or submitted is not None:
                known_presence = submitted_present if submitted_present is not None else True
                if (
                    safe["submitted_present"] is not None and safe["submitted_present"] != known_presence
                ) or (
                    (safe["submitted"] is not None or safe["submitted_present"] is not None)
                    and safe["submitted"] != submitted
                ):
                    raise ParameterSnapshotConflict("Submitted parameter content differs")
                safe["submitted"] = submitted
                safe["submitted_present"] = (
                    submitted_present
                    if previous["status"] in {"captured", "not_applicable"}
                    else known_presence
                )
            if previous.get("effective") is not None:
                if safe["effective"] is not None and safe["effective"] != previous["effective"]:
                    raise ParameterSnapshotConflict("Effective parameter content differs")
                safe["effective"] = previous["effective"]
        for file in safe.get("files", []):
            file["fingerprint"] = parameter_fingerprint(file)
        if previous is not None and key == "operator_yaml":
            previous_files = {(f["source"], f["path"], f["scope"]): f for f in previous["files"]}
            incoming_files = {(f["source"], f["path"], f["scope"]): f for f in safe["files"]}
            for file_identity, file in incoming_files.items():
                previous_files.setdefault(file_identity, file)
            safe["files"] = list(previous_files.values())
            if previous["status"] == "failed" and safe["status"] == "pending":
                safe["status"] = "failed"
                safe["error"] = previous["error"]
                safe["source"] = previous["source"]
        safe["fingerprint"] = parameter_fingerprint(safe)
        if len(safe["files"]) > 20 or len(json.dumps(safe, ensure_ascii=False).encode()) > 1024 * 1024:
            raise ParameterSnapshotLimitExceeded("Stored parameter component exceeds file or byte limits")
        if previous is not None and previous["status"] in {"captured", "not_applicable"}:
            if key == "dag_json" and previous["fingerprint"] != safe["fingerprint"]:
                raise ParameterSnapshotConflict("Captured parameter component differs")
            continue
        setattr(snapshot, key, safe)
        changed = True
    if changed:
        snapshot.updated_at = next_timestamp_version(snapshot.updated_at)
        session.flush()
    return snapshot
