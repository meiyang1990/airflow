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
"""Bound telemetry transactions without locking Airflow control-plane rows."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from threading import BoundedSemaphore
from typing import Annotated

from fastapi import Depends, HTTPException, Request, status
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError, OperationalError, TimeoutError
from sqlalchemy.orm import Session
from sqlalchemy.orm.exc import StaleDataError

from airflow import settings
from airflow.models.taskinstance import TaskInstance
from airflow.utils.sqlalchemy import is_lock_not_available_error

# Bound all telemetry reads and writes before checking out a DB connection,
# including duplicate parameter snapshots, to reserve control-plane capacity.
_write_slots = BoundedSemaphore(2)
_SESSION_KEY = "airflow.ray_dashboard_session"


def _busy() -> HTTPException:
    return HTTPException(
        status.HTTP_503_SERVICE_UNAVAILABLE,
        "Ray Dashboard ingestion is busy; retry the snapshot",
        headers={"Retry-After": "1"},
    )


@contextmanager
def _create_dashboard_session() -> Generator[Session, None, None]:
    # Keep the physical connection until session settings have been restored;
    # rolling back a failed flush must not return a modified connection early.
    with settings.engine.connect() as connection:
        dialect = connection.dialect.name
        restore = None
        if dialect == "mysql":
            previous = connection.scalar(text("SELECT @@SESSION.innodb_lock_wait_timeout"))
            connection.execute(text("SET SESSION innodb_lock_wait_timeout = 1"))
            connection.commit()
            restore = ("SET SESSION innodb_lock_wait_timeout = :value", previous)
        elif dialect == "sqlite":
            previous = connection.scalar(text("PRAGMA busy_timeout"))
            connection.exec_driver_sql("PRAGMA busy_timeout = 200")
            connection.commit()
            restore = (f"PRAGMA busy_timeout = {int(previous)}", None)
        try:
            with Session(bind=connection) as session:
                try:
                    if dialect == "postgresql":
                        session.execute(text("SET LOCAL lock_timeout = '200ms'"))
                        session.execute(text("SET LOCAL statement_timeout = '1s'"))
                    yield session
                    session.commit()
                except BaseException:
                    session.rollback()
                    raise
        finally:
            if restore:
                statement, previous = restore
                try:
                    connection.execute(text(statement), {"value": previous})
                    connection.commit()
                except Exception:
                    connection.invalidate()


def _get_ray_dashboard_session(request: Request) -> Generator[Session, None, None]:
    # Cadwyn resolves dependencies again for the migrated request. Transfer
    # transaction cleanup to its inner stack so commit and attempt validation
    # finish before the response starts. Without a replay the outer stack owns it.
    existing = request.scope.get(_SESSION_KEY)
    if existing is not None:
        session, stack = existing
        with stack.pop_all():
            yield session
        return
    with ExitStack() as stack:
        session = stack.enter_context(_dashboard_transaction())
        request.scope[_SESSION_KEY] = (session, stack)
        try:
            yield session
        finally:
            request.scope.pop(_SESSION_KEY, None)


@contextmanager
def _dashboard_transaction() -> Generator[Session, None, None]:
    if not _write_slots.acquire(blocking=False):
        raise _busy()
    try:
        with _create_dashboard_session() as session:
            yield session
            session.flush()
            _validate_attempt(session=session)
    except (StaleDataError, TimeoutError) as error:
        raise _busy() from error
    except IntegrityError as error:
        code = getattr(error.orig, "pgcode", None) or getattr(error.orig, "sqlstate", None)
        if (
            code == "23505"
            or getattr(error.orig, "sqlite_errorcode", None) in (1555, 2067)
            or (error.orig.args and error.orig.args[0] == 1062)
        ):
            raise _busy() from error
        raise
    except OperationalError as error:
        code = getattr(error.orig, "pgcode", None) or getattr(error.orig, "sqlstate", None)
        if (
            is_lock_not_available_error(error)
            or code in ("55P03", "57014", "40P01", "40001")
            or getattr(error.orig, "sqlite_errorcode", None) in (5, 6)
        ):
            raise _busy() from error
        raise
    finally:
        _write_slots.release()


RayDashboardSessionDep = Annotated[Session, Depends(_get_ray_dashboard_session, scope="function")]


def _validate_attempt(*, session: Session) -> None:
    if expected := session.info.get("ray_dashboard_attempt"):
        task_instance_id, try_number = expected
        current = session.scalar(select(TaskInstance.try_number).where(TaskInstance.id == task_instance_id))
        if current != try_number:
            raise HTTPException(status.HTTP_403_FORBIDDEN, "Task instance attempt changed during ingestion")
