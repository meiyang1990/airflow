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

"""Project only submitted Ray quantities from the task instance's frozen JSON snapshot."""

from __future__ import annotations

import json
import re
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from airflow.models.ray_dashboard import RayDashboardTaskInstance
from airflow.models.task_parameters import TaskParameterSnapshot

# Canonical path, legacy flat name and quantity type. Never send arbitrary task configuration.
_FIELDS = (
    ("worker.cpu", "worker_cpu", "cpu"),
    ("worker.memory", "worker_memory", "memory"),
    ("worker.min_replicas", "worker_min_replicas", "count"),
    ("actor.num_cpus", "actor_num_cpus", "cpu"),
    ("actor.memory", "actor_memory", "memory"),
    ("actor.num_actors", "num_actors", "count"),
)
_UNITS: dict[str, dict[str, int | Decimal]] = {
    "cpu": {"": 1, "m": Decimal("0.001")},
    "count": {"": 1},
    "memory": {
        "": 1,
        **{u: 1000**i for i, u in enumerate("KMGTPE", 1)},
        **{u + "i": 1024**i for i, u in enumerate("KMGTPE", 1)},
    },
}


def quantity(value: Any, kind: str) -> Decimal | None:
    """Accept positive, bounded CPU cores, integer counts or Kubernetes memory sizes."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    text = str(value).strip()
    match = re.fullmatch(r"([0-9]{1,20}(?:\.[0-9]{1,6})?|\.[0-9]{1,6})([A-Za-z]{0,2})", text)
    if not match or match[2] not in _UNITS[kind]:
        return None
    size = Decimal(match[1]) * _UNITS[kind][match[2]]
    if kind in {"count", "memory"} and size != size.to_integral_value():
        return None
    return size if 0 < size <= 2**63 - 1 else None


def _candidates(config: dict, resources: dict, path: str, legacy: str) -> list[tuple[Any, str]]:
    section, key = path.split(".")
    fields = [
        (resources.get(section, {}), key, "resources." + path),
        (resources, legacy, "resources." + legacy),
        (config, legacy, legacy),
    ]
    return [(source[name], label) for source, name, label in fields if name in source]


def _field(config: dict, path: str, legacy: str, kind: str) -> dict | None:
    section = path.split(".")[0]
    resources = config.get("resources", {})
    if not isinstance(resources, dict) or not isinstance(resources.get(section, {}), dict):
        return None
    supplied = _candidates(config, resources, path, legacy)
    # The DAG normalizer uses the legacy maximum only when no minimum was supplied.
    if path == "worker.min_replicas" and not supplied:
        supplied = _candidates(config, resources, "worker.max_replicas", "worker_max_replicas")
    if not supplied:
        return None
    value, label = supplied[0]
    size = quantity(value, kind)
    if size is None or any(quantity(v, kind) != size for v, _ in supplied):
        return {"status": "invalid"} if section == "actor" or kind == "count" else None
    return {
        "path": label,
        "value": str(value).strip(),
        "normalized": float(size) if kind == "cpu" else int(size),
    }


def _check_actor_arguments(component: dict, values: dict) -> None:
    """Use captured launch arguments only to check reservations, never to replace submitted values."""
    effective = component.get("effective")
    if not isinstance(effective, dict) or component.get("source") != "final_submission_arguments":
        return
    args = effective.get("runtime_arguments")
    if not isinstance(args, dict):
        return
    for name, flag, kind in (
        ("num_cpus", "actor-num-cpus", "cpu"),
        ("num_actors", "num-actors", "count"),
        ("memory", "actor-memory", "memory"),
    ):
        key = "actor." + name
        if flag not in args or key not in values:
            continue
        actual = quantity(args[flag], kind)
        if actual is None or actual != quantity(values.get(key, {}).get("value"), kind):
            values[key] = {"status": "invalid"}
    # The configurable driver omits --actor-memory when there is no explicit reservation.
    if "actor.memory" in values or "actor-memory" in args:
        return
    if all(k in args for k in ("actor-num-cpus", "num-actors")) and all(
        values.get(k, {}).get("normalized") for k in ("actor.num_cpus", "actor.num_actors")
    ):
        values["actor.memory"] = {"status": "no_reservation"}


def submitted_resources(component: Any) -> dict[str, dict]:
    """Ignore incomplete captures, masked values, conflicting aliases and effective defaults."""
    if not isinstance(component, dict) or component.get("status") != "captured":
        return {}
    if component.get("submitted_present") is False:
        return {}
    config = component.get("submitted")
    if isinstance(config, str):
        try:
            config = json.loads(config)
        except (ValueError, RecursionError):
            return {}
    if not isinstance(config, dict):
        return {}
    result = {}
    for path, legacy, kind in _FIELDS:
        field = _field(config, path, legacy, kind)
        if field:
            result[path] = field
    _check_actor_arguments(component, result)
    return result


def read_submission(*, dashboard_id, session: Session) -> dict[str, dict]:
    """Retries share the instance snapshot. The dashboard selects the requested attempt."""
    snapshot = TaskParameterSnapshot
    dashboard = RayDashboardTaskInstance
    stmt = (
        select(snapshot.dag_json)
        .select_from(dashboard)
        .join(
            snapshot,
            (snapshot.dag_id == dashboard.dag_id)
            & (snapshot.run_id == dashboard.run_id)
            & (snapshot.task_id == dashboard.task_id)
            & (snapshot.map_index == dashboard.map_index),
        )
        .where(dashboard.id == dashboard_id)
    )
    return submitted_resources(session.scalar(stmt))
