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
"""Lossless conversion of attempt parameter records to instance snapshots."""

from __future__ import annotations

import importlib
from datetime import datetime, timezone

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations

from airflow.utils.sqlalchemy import ExtendedJSON


@pytest.fixture
def legacy_parameter_db():
    previous = importlib.import_module("airflow.migrations.versions.0115_3_2_0_add_task_parameter_snapshots")
    migration = importlib.import_module(
        "airflow.migrations.versions.0116_3_2_0_bind_task_parameters_to_instances"
    )
    engine = sa.create_engine("sqlite:///:memory:")
    metadata = sa.MetaData()
    identity = {"dag_id": "dag", "run_id": "run", "task_id": "task", "map_index": -1}
    parent = sa.Table(
        "task_instance",
        metadata,
        *(
            sa.Column(name, sa.Integer() if name == "map_index" else sa.String(250), primary_key=True)
            for name in identity
        ),
    )
    now = datetime(2026, 12, 11, tzinfo=timezone.utc)
    metadata.create_all(engine)
    try:
        with engine.begin() as connection, Operations.context(MigrationContext.configure(connection)):
            connection.execute(parent.insert().values(**identity))
            previous.upgrade()
            legacy = sa.Table(
                "task_parameter_snapshot",
                sa.MetaData(),
                sa.Column("dag_json", ExtendedJSON()),
                sa.Column("operator_yaml", ExtendedJSON()),
                autoload_with=connection,
            )
            yield connection, legacy, identity, migration, now
    finally:
        engine.dispose()


@pytest.mark.db_test
@pytest.mark.parametrize("initial_status", ["pending", "failed"])
def test_instance_snapshot_migration_merges_incomplete_attempts_and_keeps_history(
    initial_status, legacy_parameter_db
):
    connection, legacy, identity, migration, now = legacy_parameter_db
    file = {
        "path": "first.yaml",
        "source": "package",
        "scope": "",
        "source_yaml": "count: 1",
        "effective": {"count": 1},
    }
    component = {
        "status": initial_status,
        "files": [file],
        "source": "runtime",
        "collected_at": now.isoformat(),
        "fingerprint": "original",
    }
    connection.execute(
        legacy.insert(),
        [
            {**identity, "try_number": 1, "operator_yaml": component, "updated_at": now},
            {
                **identity,
                "try_number": 2,
                "operator_yaml": {
                    **component,
                    "status": "captured",
                    "files": [
                        {**file, "source_yaml": "count: 99", "effective": {"count": 99}},
                        {
                            **file,
                            "path": "second.yaml",
                            "source_yaml": "count: 2",
                            "effective": {"count": 2},
                        },
                    ],
                },
                "updated_at": now,
            },
        ],
    )
    migration.upgrade()
    canonical = sa.table(
        "task_instance_parameter_snapshot",
        sa.column("operator_yaml", ExtendedJSON()),
    )
    result = connection.execute(sa.select(canonical)).one()
    assert result.operator_yaml["status"] == "captured"
    assert [file["effective"]["count"] for file in result.operator_yaml["files"]] == [1, 2]
    assert "try_number" not in {
        column["name"] for column in sa.inspect(connection).get_columns(canonical.name)
    }
    assert connection.scalar(sa.select(sa.func.count()).select_from(legacy)) == 2
    migration.downgrade()
    assert connection.scalar(sa.select(sa.func.count()).select_from(legacy)) == 2
    assert not sa.inspect(connection).has_table(canonical.name)


@pytest.mark.db_test
@pytest.mark.parametrize("initial_status", ["pending", "failed"])
@pytest.mark.parametrize(
    ("component_key", "field", "saved_value", "presence"),
    [
        ("dag_json", "submitted", {"count": 1}, None),
        ("dag_json", "submitted", {}, None),
        ("dag_json", "submitted", [], None),
        ("dag_json", "submitted", False, None),
        ("dag_json", "submitted", 0, None),
        ("dag_json", "submitted", "", None),
        ("dag_json", "submitted", None, True),
        ("dag_json", "effective", {"count": 1}, None),
        ("dag_json", "effective", {}, None),
        ("operator_yaml", "effective", {"count": 1}, None),
        ("operator_yaml", "effective", {}, None),
    ],
)
def test_instance_migration_preserves_saved_component_values(
    legacy_parameter_db, initial_status, component_key, field, saved_value, presence
):
    connection, legacy, identity, migration, now = legacy_parameter_db
    original = {
        "status": initial_status,
        "source": "runtime",
        "collected_at": now.isoformat(),
        "files": [],
        "error": "interrupted",
        "submitted_present": presence,
        field: saved_value,
    }
    original["fingerprint"] = migration._fingerprint(original)
    incoming = {**original, "status": "captured", "error": None, field: {"count": 99}}
    if field == "submitted":
        incoming["submitted_present"] = True
        incoming["effective"] = {"count": 4}
    else:
        incoming["submitted_present"] = True
        incoming["submitted"] = {"input": "newly-collected"}
    connection.execute(
        legacy.insert(),
        [
            {**identity, "try_number": 1, component_key: original, "updated_at": now},
            {**identity, "try_number": 2, component_key: incoming, "updated_at": now},
        ],
    )
    migration.upgrade()
    canonical = sa.table("task_instance_parameter_snapshot", sa.column(component_key, ExtendedJSON()))
    merged = connection.scalar(sa.select(canonical.c[component_key]))
    assert merged["status"] == "captured"
    assert merged[field] == saved_value
    assert type(merged[field]) is type(saved_value)
    assert merged["error"] is None
    if field == "submitted":
        assert merged["submitted_present"] is True
        assert merged["effective"] == {"count": 4}
    else:
        assert merged["submitted"] == {"input": "newly-collected"}
    assert merged["fingerprint"] == migration._fingerprint(merged)
    records = connection.execute(sa.select(legacy).order_by(legacy.c.try_number)).mappings().all()
    assert records[0][component_key] == original
    assert records[1][component_key] == incoming
