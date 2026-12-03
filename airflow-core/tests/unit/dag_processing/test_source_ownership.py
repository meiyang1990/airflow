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

from multiprocessing import get_context
from unittest import mock

import pytest
from sqlalchemy import select

import airflow.dag_processing.collection
from airflow.dag_processing.collection import update_dag_parsing_results_in_db
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagcode import DagCode
from airflow.models.errors import ParseImportError
from airflow.models.serialized_dag import SerializedDagModel
from airflow.sdk import DAG
from airflow.serialization.serialized_objects import LazyDeserializedDAG
from airflow.utils.session import create_session

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_dags,
    clear_db_import_errors,
    clear_db_runs,
    clear_db_serialized_dags,
)

pytestmark = pytest.mark.db_test


@pytest.fixture(autouse=True)
def clean_db():
    clear_db_runs()
    clear_db_serialized_dags()
    clear_db_dags()
    clear_db_import_errors()
    yield
    clear_db_runs()
    clear_db_serialized_dags()
    clear_db_dags()
    clear_db_import_errors()


def make_dag(tmp_path, dag_id, filename):
    path = tmp_path / filename
    path.write_text(f"# Source for {dag_id} in {filename}\n")
    dag = DAG(dag_id, schedule=None)
    dag.fileloc = str(path)
    dag.relative_fileloc = filename
    return LazyDeserializedDAG.from_dag(dag)


def persist(dags, session, bundle="testing"):
    errors = {}
    update_dag_parsing_results_in_db(
        bundle,
        None,
        dags,
        errors,
        None,
        set(),
        session,
        files_parsed={(bundle, dag.relative_fileloc) for dag in dags},
    )
    return errors


def stored_rows(session):
    # Compare every column, including timestamps, code, hashes and version IDs.
    return {
        model.__tablename__: [dict(row) for row in session.execute(select(model.__table__)).mappings()]
        for model in (DagModel, DagCode, SerializedDagModel, DagVersion)
    }


@pytest.mark.parametrize(("other_bundle", "other_file"), [("testing", "later.py"), ("other", "original.py")])
def test_conflicting_registration_preserves_all_original_records(
    tmp_path, testing_dag_bundle, other_bundle, other_file
):
    original = make_dag(tmp_path, "occupied", "original.py")
    conflict = make_dag(tmp_path, "occupied", other_file)
    with create_session() as session:
        assert not persist([original], session)
    with create_session() as session:
        before = stored_rows(session)
        errors = persist([conflict], session, other_bundle)
        assert stored_rows(session) == before
        error = session.scalar(select(ParseImportError))
        assert error.filename == other_file
        assert error.bundle_name == other_bundle
        assert errors[(other_bundle, other_file)] == error.stacktrace
        assert all(
            value in error.stacktrace
            for value in ("occupied", "testing:original.py", f"{other_bundle}:{other_file}")
        )
        assert "DAG_ID_CONFLICT" in error.stacktrace


@conf_vars({("core", "min_serialized_dag_update_interval"): "0"})
def test_update_and_rename_to_free_id_survive_conflicts(tmp_path, testing_dag_bundle):
    original = make_dag(tmp_path, "occupied", "original.py")
    with create_session() as session:
        assert not persist([original], session)
        original.data["dag"]["description"] = "updated"
        assert not persist([original], session)
        assert session.get(DagModel, "occupied").description == "updated"
    conflict = make_dag(tmp_path, "occupied", "later.py")
    renamed = make_dag(tmp_path, "free_id", "later.py")
    with create_session() as session:
        errors = persist([conflict, renamed], session)
        assert errors
        assert session.get(DagModel, "occupied").relative_fileloc == "original.py"
        assert session.get(DagModel, "free_id").relative_fileloc == "later.py"
        assert session.get(DagModel, "free_id").is_stale is False
        assert session.get(DagModel, "free_id").has_import_errors is False
    with create_session() as session:
        assert not persist([renamed], session)
        assert session.scalar(select(ParseImportError)) is None
        assert session.get(DagModel, "free_id").is_stale is False
        assert session.get(DagModel, "free_id").has_import_errors is False


def test_same_batch_cannot_assign_two_owners(tmp_path, testing_dag_bundle):
    first = make_dag(tmp_path, "occupied", "first.py")
    second = make_dag(tmp_path, "occupied", "second.py")
    with create_session() as session:
        assert persist([first, second], session)
        assert session.get(DagModel, "occupied").relative_fileloc == "first.py"
        assert len(session.scalars(select(DagVersion)).all()) == 1


@pytest.mark.parametrize("replacement", ["renamed", None])
def test_successful_parse_releases_removed_id_and_preserves_history(
    tmp_path, testing_dag_bundle, replacement
):
    original = make_dag(tmp_path, "occupied", "original.py")
    sibling = make_dag(tmp_path, "sibling", "original.py")
    with create_session() as session:
        assert not persist([original, sibling], session)
        history = {
            name: [row for row in rows if row.get("dag_id") == "occupied"]
            for name, rows in stored_rows(session).items()
            if name != DagModel.__tablename__
        }
    remaining = [make_dag(tmp_path, "sibling", "original.py")]
    if replacement:
        remaining.append(make_dag(tmp_path, replacement, "original.py"))
    with create_session() as session:
        assert not persist(remaining, session)
        released = session.get(DagModel, "occupied")
        assert released.relative_fileloc is None
        assert released.is_stale is True
        assert session.get(DagModel, "sibling").relative_fileloc == "original.py"
        for name, rows in stored_rows(session).items():
            if name in history:
                assert all(row in rows for row in history[name])
    with create_session() as session:
        assert not persist([make_dag(tmp_path, "occupied", "claimant.py")], session)
        claimed = session.get(DagModel, "occupied")
        assert claimed.relative_fileloc == "claimant.py"
        assert claimed.is_stale is False


def test_successful_empty_parse_releases_ownership(tmp_path, testing_dag_bundle):
    with create_session() as session:
        assert not persist([make_dag(tmp_path, "occupied", "original.py")], session)
    with create_session() as session:
        update_dag_parsing_results_in_db(
            "testing", None, [], {}, None, set(), session, files_parsed={("testing", "original.py")}
        )
        assert session.get(DagModel, "occupied").relative_fileloc is None
    with create_session() as session:
        assert not persist([make_dag(tmp_path, "occupied", "claimant.py")], session)


def test_same_file_can_rename_repeatedly_and_return_to_released_id(tmp_path, testing_dag_bundle):
    seen = set()
    for current in ("first", "second", "third", "first", "fourth", "second"):
        seen.add(current)
        with create_session() as session:
            assert not persist([make_dag(tmp_path, current, "original.py")], session)
            owned = session.scalars(
                select(DagModel).where(
                    DagModel.bundle_name == "testing", DagModel.relative_fileloc == "original.py"
                )
            ).all()
            assert [dag.dag_id for dag in owned] == [current]
            assert owned[0].is_stale is False
            for old_id in seen - {current}:
                released = session.get(DagModel, old_id)
                assert released.relative_fileloc is None
                assert released.is_stale is True
            assert session.scalar(select(ParseImportError)) is None


@pytest.mark.parametrize("other_bundle", ["testing", "other"])
def test_repeated_rename_cannot_take_id_owned_by_any_other_source(tmp_path, testing_dag_bundle, other_bundle):
    with create_session() as session:
        if session.get(DagBundleModel, other_bundle) is None:
            session.add(DagBundleModel(name=other_bundle))
            session.flush()
        assert not persist([make_dag(tmp_path, "occupied", "other.py")], session, bundle=other_bundle)
    for current in ("first", "second", "third"):
        with create_session() as session:
            assert not persist([make_dag(tmp_path, current, "original.py")], session)
        with create_session() as session:
            errors = persist([make_dag(tmp_path, "occupied", "original.py")], session)
            assert "DAG_ID_CONFLICT" in errors[("testing", "original.py")]
            occupied = session.get(DagModel, "occupied")
            assert (occupied.bundle_name, occupied.relative_fileloc) == (other_bundle, "other.py")
            assert session.get(DagModel, current).relative_fileloc == "original.py"


def test_old_id_reclaimed_by_another_file_cannot_be_taken_back(tmp_path, testing_dag_bundle):
    for current in ("first", "second", "third"):
        with create_session() as session:
            assert not persist([make_dag(tmp_path, current, "original.py")], session)
    with create_session() as session:
        assert not persist([make_dag(tmp_path, "first", "claimant.py")], session)
    with create_session() as session:
        assert persist([make_dag(tmp_path, "first", "original.py")], session)
        assert session.get(DagModel, "first").relative_fileloc == "claimant.py"
        assert session.get(DagModel, "third").relative_fileloc == "original.py"


@pytest.mark.parametrize("failure", ["import", "serialization", "conflict"])
def test_failed_parse_does_not_release_previous_ids(tmp_path, testing_dag_bundle, failure):
    original = make_dag(tmp_path, "occupied", "original.py")
    other = make_dag(tmp_path, "other", "other.py")
    with create_session() as session:
        assert not persist([original, other], session)
    replacement = make_dag(tmp_path, "other" if failure == "conflict" else "renamed", "original.py")
    errors = {("testing", "original.py"): "Import failed"} if failure == "import" else {}
    with (
        create_session() as session,
        mock.patch(
            "airflow.dag_processing.collection._serialize_dag_capturing_errors",
            side_effect=(
                None
                if failure == "serialization"
                else airflow.dag_processing.collection._serialize_dag_capturing_errors
            ),
            autospec=True,
        ) as serialize,
    ):
        if failure == "serialization":
            serialize.return_value = [(("testing", "original.py"), "Serialization failed")]
        update_dag_parsing_results_in_db(
            "testing",
            None,
            [replacement],
            errors,
            None,
            set(),
            session,
            files_parsed={("testing", "original.py")},
        )
        assert errors
        assert session.get(DagModel, "occupied").relative_fileloc == "original.py"


def test_empty_parse_in_other_bundle_cannot_release_owner(tmp_path, testing_dag_bundle):
    with create_session() as session:
        assert not persist([make_dag(tmp_path, "occupied", "original.py")], session)
    with create_session() as session:
        update_dag_parsing_results_in_db(
            "other", None, [], {}, None, set(), session, files_parsed={("other", "original.py")}
        )
        assert session.get(DagModel, "occupied").relative_fileloc == "original.py"


def test_released_id_retains_bundle_boundary_for_historical_records(tmp_path, testing_dag_bundle):
    with create_session() as session:
        assert not persist([make_dag(tmp_path, "occupied", "original.py")], session)
    with create_session() as session:
        assert not persist([make_dag(tmp_path, "renamed", "original.py")], session)
    with create_session() as session:
        before = stored_rows(session)
        assert persist([make_dag(tmp_path, "occupied", "claimant.py")], session, bundle="other")
        assert stored_rows(session) == before


def test_all_conflicts_in_one_file_preserve_parser_errors_and_originals(tmp_path, testing_dag_bundle):
    originals = [make_dag(tmp_path, "occupied_one", "one.py"), make_dag(tmp_path, "occupied_two", "two.py")]
    conflicts = [make_dag(tmp_path, dag.dag_id, "later.py") for dag in originals]
    with create_session() as session:
        assert not persist(originals, session)
    key = ("testing", "later.py")
    errors = {key: "An independent parser error"}
    with create_session() as session:
        before = stored_rows(session)
        update_dag_parsing_results_in_db("testing", None, conflicts, errors, None, set(), session)
        assert stored_rows(session) == before
        error = session.scalar(select(ParseImportError))
        assert error.stacktrace == errors[key]
        assert error.stacktrace.count("DAG_ID_CONFLICT") == 2
        assert all(
            value in error.stacktrace
            for value in (
                "occupied_one",
                "occupied_two",
                "one.py",
                "two.py",
                "later.py",
                "independent parser error",
            )
        )


def register_in_process(data, started, result):
    # Spawn gives the parser its own engine, connection and transaction.
    with create_session() as session:
        started.set()
        errors = persist([LazyDeserializedDAG(data=data)], session)
    result.put(errors)


def test_process_can_claim_id_after_rename_transaction_commits(tmp_path, testing_dag_bundle):
    with create_session() as session:
        assert not persist([make_dag(tmp_path, "occupied", "original.py")], session)
    renamed = make_dag(tmp_path, "renamed", "original.py")
    claimant = make_dag(tmp_path, "occupied", "claimant.py")
    ctx = get_context("spawn")
    started, result = ctx.Event(), ctx.Queue()
    process = ctx.Process(target=register_in_process, args=(claimant.data, started, result))
    try:
        with create_session() as session:
            assert not persist([renamed], session)
            process.start()
            assert started.wait(30)
        assert not result.get(timeout=30)
        process.join(timeout=30)
        assert process.exitcode == 0
        with create_session() as session:
            assert session.get(DagModel, "occupied").relative_fileloc == "claimant.py"
            assert session.get(DagModel, "renamed").relative_fileloc == "original.py"
    finally:
        if process.is_alive():
            process.terminate()
            process.join(timeout=10)
        result.close()


@pytest.mark.parametrize("winner", ["first.py", "second.py"])
def test_process_registration_has_one_owner(tmp_path, testing_dag_bundle, winner):
    loser = "second.py" if winner == "first.py" else "first.py"
    first = make_dag(tmp_path, "racing_id", winner)
    second = make_dag(tmp_path, "racing_id", loser)
    ctx = get_context("spawn")
    started, result = ctx.Event(), ctx.Queue()
    process = ctx.Process(target=register_in_process, args=(second.data, started, result))
    try:
        with create_session() as session:
            assert not persist([first], session)
            before = stored_rows(session)
            process.start()
            assert started.wait(30)
            # Commit the winner while the independent parser is registering.
        errors = result.get(timeout=30)
        process.join(timeout=30)
        assert process.exitcode == 0
        assert ("testing", loser) in errors
        with create_session() as session:
            assert stored_rows(session) == before
            assert session.get(DagModel, "racing_id").relative_fileloc == winner
    finally:
        if process.is_alive():
            process.terminate()
            process.join(timeout=10)
        result.close()
