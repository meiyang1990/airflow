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
"""
Bind task parameter snapshots to instances while retaining legacy attempt data.

Revision ID: e14f9927d321
Revises: d734b51f901a
Create Date: 2026-12-11 00:00:00.000000
"""

from __future__ import annotations

import hashlib
import itertools
import json

import sqlalchemy as sa
from alembic import op

from airflow.migrations.db_types import StringID
from airflow.utils.sqlalchemy import ExtendedJSON, UtcDateTime

revision = "e14f9927d321"
down_revision = "d734b51f901a"
branch_labels = None
depends_on = None
airflow_version = "3.2.0"


def _fingerprint(component):
    content = {key: value for key, value in component.items() if key not in {"collected_at", "fingerprint"}}
    return hashlib.sha256(
        json.dumps(content, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _merge(previous, incoming):
    if previous is None:
        return incoming
    if incoming is None or previous["status"] in {"captured", "not_applicable"}:
        return previous
    files = {
        (file["source"], file["path"], file.get("scope", "")): file for file in previous.get("files", [])
    }
    for file in incoming.get("files", []):
        files.setdefault((file["source"], file["path"], file.get("scope", "")), file)
    merged = {**incoming, "files": list(files.values())}
    if previous.get("submitted_present") is not None or previous.get("submitted") is not None:
        merged["submitted"] = previous.get("submitted")
        merged["submitted_present"] = (
            previous["submitted_present"] if previous.get("submitted_present") is not None else True
        )
    if previous.get("effective") is not None:
        merged["effective"] = previous["effective"]
    if previous["status"] == "failed" and incoming["status"] == "pending":
        merged.update(status="failed", error=previous.get("error"))
    merged["fingerprint"] = _fingerprint(merged)
    if len(files) > 20 or len(json.dumps(merged, ensure_ascii=False).encode()) > 1024 * 1024:
        fallback = {**previous, "status": "failed"}
        failure = {**fallback, "error": "Legacy components exceed the combined snapshot limits"}
        if len(json.dumps(failure, ensure_ascii=False).encode()) <= 1024 * 1024:
            fallback = failure
        fallback["fingerprint"] = _fingerprint(fallback)
        return fallback
    return merged


def upgrade():
    """Create instance snapshots without deleting or rewriting any attempt records."""
    table = op.create_table(
        "task_instance_parameter_snapshot",
        sa.Column("dag_id", StringID(), nullable=False),
        sa.Column("run_id", StringID(), nullable=False),
        sa.Column("task_id", StringID(), nullable=False),
        sa.Column("map_index", sa.Integer(), nullable=False),
        sa.Column("dag_json", ExtendedJSON(), nullable=True),
        sa.Column("operator_yaml", ExtendedJSON(), nullable=True),
        sa.Column("updated_at", UtcDateTime(), nullable=False),
        sa.PrimaryKeyConstraint(
            "dag_id", "run_id", "task_id", "map_index", name="task_instance_parameter_snapshot_pkey"
        ),
        sa.ForeignKeyConstraint(
            ["dag_id", "task_id", "run_id", "map_index"],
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
    legacy = sa.table(
        "task_parameter_snapshot",
        sa.column("dag_id", StringID()),
        sa.column("run_id", StringID()),
        sa.column("task_id", StringID()),
        sa.column("map_index", sa.Integer()),
        sa.column("try_number", sa.Integer()),
        sa.column("dag_json", ExtendedJSON()),
        sa.column("operator_yaml", ExtendedJSON()),
        sa.column("updated_at", UtcDateTime()),
    )
    bind = op.get_bind()
    identity = ("dag_id", "run_id", "task_id", "map_index")
    records = bind.execute(
        sa.select(legacy).order_by(*(legacy.c[name] for name in identity), legacy.c.try_number)
    ).mappings()
    for key, group in itertools.groupby(records, key=lambda row: tuple(row[name] for name in identity)):
        value = dict(zip(identity, key))
        value.update(dag_json=None, operator_yaml=None)
        for row in group:
            for name in ("dag_json", "operator_yaml"):
                value[name] = _merge(value[name], row[name])
            value["updated_at"] = row["updated_at"]
        bind.execute(table.insert().values(**value))


def downgrade():
    """Remove instance snapshots; original attempt records remain intact."""
    op.drop_table("task_instance_parameter_snapshot")
