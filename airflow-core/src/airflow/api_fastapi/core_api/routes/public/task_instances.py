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

from contextlib import closing
from datetime import datetime, timezone
from typing import Annotated, Literal, cast

import structlog
from fastapi import Depends, HTTPException, Query, status
from sqlalchemy import case, or_, select
from sqlalchemy.orm import joinedload
from sqlalchemy.sql.selectable import Select

from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity, DagDetails
from airflow.api_fastapi.common.dagbag import (
    DagBagDep,
    get_dag_for_run,
    get_dag_for_run_or_latest_version,
    get_latest_version_of_dag,
)
from airflow.api_fastapi.common.db.common import SessionDep, paginated_select
from airflow.api_fastapi.common.db.task_instances import eager_load_TI_and_TIH_for_validation
from airflow.api_fastapi.common.parameters import (
    FilterOptionEnum,
    FilterParam,
    LimitFilter,
    OffsetFilter,
    QueryLimit,
    QueryOffset,
    QueryTIDagVersionFilter,
    QueryTIExecutorFilter,
    QueryTIMapIndexFilter,
    QueryTIOperatorFilter,
    QueryTIOperatorNamePatternSearch,
    QueryTIPoolFilter,
    QueryTIPoolNamePatternSearch,
    QueryTIQueueFilter,
    QueryTIQueueNamePatternSearch,
    QueryTIStateFilter,
    QueryTITaskDisplayNamePatternSearch,
    QueryTITaskGroupFilter,
    QueryTITryNumberFilter,
    Range,
    RangeFilter,
    SortParam,
    _SearchParam,
    datetime_range_filter_factory,
    filter_param_factory,
    float_range_filter_factory,
    search_param_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.common import BulkBody, BulkResponse
from airflow.api_fastapi.core_api.datamodels.ray_dashboard import (
    RayDashboardActorAliveTimelinePoint,
    RayDashboardActorAliveTimelineResponse,
    RayDashboardActorRankingsResponse,
    RayDashboardActorResourceRankingRow,
    RayDashboardAvailabilityResponse,
    RayDashboardMetricSampleCollectionResponse,
    RayDashboardSnapshotCollectionResponse,
    RayDashboardSnapshotResponse,
    RayMetricTimeline,
)
from airflow.api_fastapi.core_api.datamodels.task_instance_ai_diagnosis import (
    TaskInstanceAIDiagnosisItem,
    TaskInstanceAIDiagnosisResponse,
    TaskInstanceAIResourceAnalysisItem,
    TaskInstanceAIResourceAnalysisResponse,
)
from airflow.api_fastapi.core_api.datamodels.task_instance_history import (
    TaskInstanceHistoryCollectionResponse,
    TaskInstanceHistoryResponse,
)
from airflow.api_fastapi.core_api.datamodels.task_instances import (
    BulkTaskInstanceBody,
    ClearTaskInstancesBody,
    PatchTaskInstanceBody,
    TaskDependencyCollectionResponse,
    TaskInstanceCollectionResponse,
    TaskInstanceResponse,
    TaskInstancesBatchBody,
)
from airflow.api_fastapi.core_api.datamodels.task_parameters import (
    TaskJsonConfResponse,
    TaskOperatorYamlResponse,
    TaskParametersResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import GetUserDep, ReadableTIFilterDep, requires_access_dag
from airflow.api_fastapi.core_api.services.public.ray_timeline import read_ray_timeline
from airflow.api_fastapi.core_api.services.public.task_instance_ai_diagnosis import (
    AIDiagnosisDisabledError,
    AIDiagnosisInvalidTaskStateError,
    AIDiagnosisLLMProxyError,
    AIDiagnosisLogReadError,
    AIDiagnosisTaskNotFoundError,
    diagnose_task_instance,
)
from airflow.api_fastapi.core_api.services.public.task_instance_ai_resource_analysis import (
    AIResourceAnalysisInvalidTaskStateError,
    AIResourceAnalysisResponseError,
    AIResourceAnalysisTaskNotFoundError,
    AIResourceAnalysisUnavailableError,
    analyze_task_instance_resources,
)
from airflow.api_fastapi.core_api.services.public.task_instances import (
    BulkTaskInstanceService,
    _patch_task_instance_note,
    _patch_task_instance_state,
    _patch_ti_validate_request,
)
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.exceptions import AirflowClearRunningTaskException, TaskNotFound
from airflow.models import Base, DagModel, DagRun
from airflow.models.ray_dashboard import (
    RayDashboardMetricSample,
    RayDashboardSnapshot,
    get_ray_dashboard_task_instance,
)
from airflow.models.task_instance_ai_diagnosis import (
    TaskInstanceAIDiagnosis,
    get_latest_task_instance_ai_diagnosis,
)
from airflow.models.task_instance_ai_resource_analysis import TaskInstanceAIResourceAnalysis
from airflow.models.task_parameters import TaskParameterSnapshot, sanitize_parameters
from airflow.models.taskinstance import TaskInstance as TI, clear_task_instances
from airflow.models.taskinstancehistory import TaskInstanceHistory as TIH
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.dependencies_deps import SCHEDULER_QUEUED_DEPS
from airflow.utils.db import get_query_count
from airflow.utils.state import DagRunState, TaskInstanceState

log = structlog.get_logger(__name__)

task_instances_router = AirflowRouter(tags=["Task Instance"], prefix="/dags/{dag_id}")
task_instances_prefix = "/dagRuns/{dag_run_id}/taskInstances"
RAY_DASHBOARD_ACTOR_RANKING_LIMIT = 20
RAY_DASHBOARD_ACTOR_RANKING_SAMPLE_LIMIT = 5000
RAY_DASHBOARD_ALIVE_ACTOR_TIMELINE_SAMPLE_LIMIT = 5000
RAY_DASHBOARD_ALIVE_ACTOR_METRIC_NAME = "ray_actors"
RAY_DASHBOARD_ALIVE_ACTOR_NAME = "AlgoOperatorActor"
RAY_DASHBOARD_ALIVE_ACTOR_STATE = "ALIVE_RUNNING_TASKS"
RAY_DASHBOARD_ACTOR_LABEL_KEYS = ("actor_id", "ActorID", "actor", "ActorName", "Name")
RAY_DASHBOARD_ACTOR_ID_KEYS = ("actor_id", "ActorID", "id")
RAY_DASHBOARD_ACTOR_NAME_KEYS = ("name", "Name", "actor_name", "ActorName", "actor")
RAY_DASHBOARD_ACTOR_CLASS_KEYS = ("class_name", "ClassName", "actor_class", "ActorClass")
RAY_DASHBOARD_ACTOR_STATE_KEYS = ("state", "State", "status", "actor_state")
RAY_DASHBOARD_ACTOR_TABLE_KEYS = ("records", "actors", "data", "results", "rows")


def _first_string_value(mapping: dict[str, object] | None, keys: tuple[str, ...]) -> str | None:
    if not mapping:
        return None
    for key in keys:
        value = mapping.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def _get_actor_key(labels: dict[str, object] | None) -> str | None:
    return _first_string_value(labels, RAY_DASHBOARD_ACTOR_LABEL_KEYS)


def _get_actor_key_from_sample(sample: RayDashboardMetricSample) -> str | None:
    return sample.actor_id or sample.actor_name or _get_actor_key(sample.labels)


def _is_actor_cpu_metric(sample: RayDashboardMetricSample, actor_key: str | None) -> bool:
    if actor_key is None:
        return False
    metric_name = sample.metric_name.lower()
    return "cpu" in metric_name


def _is_actor_memory_metric(sample: RayDashboardMetricSample, actor_key: str | None) -> bool:
    if actor_key is None:
        return False
    metric_name = sample.metric_name.lower()
    return any(token in metric_name for token in ("mem", "memory", "rss", "uss"))


def _get_rows_from_ray_dashboard_payload(payload: object | None) -> list[dict[str, object]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if not isinstance(payload, dict):
        return []
    for key in RAY_DASHBOARD_ACTOR_TABLE_KEYS:
        value = payload.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
    return []


def _get_actor_context_by_key(dashboard_id, session) -> dict[str, dict[str, str | None]]:
    snapshot = session.scalar(
        select(RayDashboardSnapshot)
        .where(RayDashboardSnapshot.dashboard_id == dashboard_id, RayDashboardSnapshot.section == "actors")
        .order_by(RayDashboardSnapshot.collected_at.desc())
        .limit(1)
    )
    context_by_key: dict[str, dict[str, str | None]] = {}
    for row in _get_rows_from_ray_dashboard_payload(snapshot.payload if snapshot is not None else None):
        actor_id = _first_string_value(row, RAY_DASHBOARD_ACTOR_ID_KEYS)
        actor_name = _first_string_value(row, RAY_DASHBOARD_ACTOR_NAME_KEYS)
        context = {
            "actor_id": actor_id,
            "actor_name": actor_name,
            "class_name": _first_string_value(row, RAY_DASHBOARD_ACTOR_CLASS_KEYS),
            "state": _first_string_value(row, RAY_DASHBOARD_ACTOR_STATE_KEYS),
        }
        for key in (actor_id, actor_name):
            if key:
                context_by_key[key] = context
    return context_by_key


def _actor_ranking_row(
    *,
    actor_key: str,
    context_by_key: dict[str, dict[str, str | None]],
    sample: RayDashboardMetricSample,
) -> RayDashboardActorResourceRankingRow:
    context = context_by_key.get(actor_key, {})
    labels = sample.labels or {}
    actor_id = (
        context.get("actor_id") or sample.actor_id or _first_string_value(labels, RAY_DASHBOARD_ACTOR_ID_KEYS)
    )
    actor_name = (
        context.get("actor_name")
        or sample.actor_name
        or _first_string_value(labels, RAY_DASHBOARD_ACTOR_NAME_KEYS)
    )
    return RayDashboardActorResourceRankingRow(
        actor_key=actor_key,
        actor_id=actor_id,
        actor_name=actor_name,
        class_name=context.get("class_name") or sample.actor_class,
        state=context.get("state"),
        metric_name=sample.metric_name,
        metric_unit=sample.metric_unit,
        labels=sample.labels,
        value=sample.value,
        sampled_at=sample.sampled_at,
    )


def _bucket_start(sampled_at: datetime, bucket_seconds: int) -> datetime:
    bucket_timestamp = int(sampled_at.timestamp()) // bucket_seconds * bucket_seconds
    return datetime.fromtimestamp(bucket_timestamp, tz=timezone.utc)


def _actor_alive_timeline_points(
    samples: list[RayDashboardMetricSample], bucket_seconds: int
) -> list[RayDashboardActorAliveTimelinePoint]:
    latest_sample_by_bucket_and_pod: dict[
        tuple[datetime, str], tuple[datetime, datetime, RayDashboardMetricSample]
    ] = {}

    for sample in samples:
        if sample.pod_ip is None:
            continue
        bucket = _bucket_start(sample.sampled_at, bucket_seconds)
        latest_key = (sample.sampled_at, sample.created_at)
        current_sample = latest_sample_by_bucket_and_pod.get((bucket, sample.pod_ip))
        if current_sample is None or latest_key > (current_sample[0], current_sample[1]):
            latest_sample_by_bucket_and_pod[(bucket, sample.pod_ip)] = (
                sample.sampled_at,
                sample.created_at,
                sample,
            )

    values_by_bucket: dict[datetime, float] = {}
    for (bucket, _), (_, _, sample) in latest_sample_by_bucket_and_pod.items():
        values_by_bucket[bucket] = values_by_bucket.get(bucket, 0.0) + sample.value

    return [
        RayDashboardActorAliveTimelinePoint(sampled_at=bucket, value=value)
        for bucket, value in sorted(values_by_bucket.items())
    ]


def _top_actor_ranking_rows(
    samples_by_actor: dict[str, RayDashboardMetricSample],
    context_by_key: dict[str, dict[str, str | None]],
) -> list[RayDashboardActorResourceRankingRow]:
    return [
        _actor_ranking_row(actor_key=actor_key, context_by_key=context_by_key, sample=sample)
        for actor_key, sample in sorted(samples_by_actor.items(), key=lambda item: (-item[1].value, item[0]))[
            :RAY_DASHBOARD_ACTOR_RANKING_LIMIT
        ]
    ]


@task_instances_router.get(
    task_instances_prefix + "/{task_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_task_instance(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    session: SessionDep,
) -> TaskInstanceResponse:
    """Get task instance."""
    query = (
        select(TI)
        .where(TI.dag_id == dag_id, TI.run_id == dag_run_id, TI.task_id == task_id)
        .options(joinedload(TI.rendered_task_instance_fields))
        .options(joinedload(TI.dag_version))
        .options(joinedload(TI.dag_run).options(joinedload(DagRun.dag_model)))
    )
    task_instance = session.scalar(query)

    if task_instance is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The Task Instance with dag_id: `{dag_id}`, run_id: `{dag_run_id}` and task_id: `{task_id}` was not found",
        )
    if task_instance.map_index != -1:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, "Task instance is mapped, add the map_index value to the URL"
        )

    return task_instance


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/listMapped",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_mapped_task_instances(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    dag_bag: DagBagDep,
    run_after_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("run_after", TI))],
    logical_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("logical_date", TI))],
    start_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("start_date", TI))],
    end_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("end_date", TI))],
    update_at_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("updated_at", TI))],
    duration_range: Annotated[RangeFilter, Depends(float_range_filter_factory("duration", TI))],
    state: QueryTIStateFilter,
    pool: QueryTIPoolFilter,
    pool_name_pattern: QueryTIPoolNamePatternSearch,
    queue: QueryTIQueueFilter,
    queue_name_pattern: QueryTIQueueNamePatternSearch,
    executor: QueryTIExecutorFilter,
    version_number: QueryTIDagVersionFilter,
    try_number: QueryTITryNumberFilter,
    operator: QueryTIOperatorFilter,
    operator_name_pattern: QueryTIOperatorNamePatternSearch,
    map_index: QueryTIMapIndexFilter,
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                [
                    "id",
                    "state",
                    "duration",
                    "start_date",
                    "end_date",
                    "map_index",
                    "try_number",
                    "logical_date",
                    "run_after",
                    "data_interval_start",
                    "data_interval_end",
                    "rendered_map_index",
                    "operator",
                ],
                TI,
                to_replace={
                    "run_after": DagRun.run_after,
                    "logical_date": DagRun.logical_date,
                    "data_interval_start": DagRun.data_interval_start,
                    "data_interval_end": DagRun.data_interval_end,
                },
            ).dynamic_depends(default="map_index")
        ),
    ],
    session: SessionDep,
) -> TaskInstanceCollectionResponse:
    """Get list of mapped task instances."""
    query = eager_load_TI_and_TIH_for_validation(
        select(TI).where(
            TI.dag_id == dag_id, TI.run_id == dag_run_id, TI.task_id == task_id, TI.map_index >= 0
        )
    )
    # 0 can mean a mapped TI that expanded to an empty list, so it is not an automatic 404
    unfiltered_total_count = get_query_count(query, session=session)
    if unfiltered_total_count == 0:
        dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == dag_run_id))
        dag = get_dag_for_run_or_latest_version(dag_bag, dag_run, dag_id, session)
        try:
            task = dag.get_task(task_id)
        except TaskNotFound:
            error_message = f"Task id {task_id} not found"
            raise HTTPException(status.HTTP_404_NOT_FOUND, error_message)
        if not task.get_needs_expansion():
            error_message = f"Task id {task_id} is not mapped"
            raise HTTPException(status.HTTP_404_NOT_FOUND, error_message)

    task_instance_select, total_entries = paginated_select(
        statement=query,
        filters=[
            run_after_range,
            logical_date_range,
            start_date_range,
            end_date_range,
            update_at_range,
            duration_range,
            state,
            pool,
            pool_name_pattern,
            queue,
            queue_name_pattern,
            executor,
            version_number,
            try_number,
            operator,
            operator_name_pattern,
            map_index,
        ],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )
    task_instances = session.scalars(task_instance_select)

    return TaskInstanceCollectionResponse(
        task_instances=task_instances,
        total_entries=total_entries,
    )


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/dependencies",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
    operation_id="get_task_instance_dependencies",
)
@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/dependencies",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
    operation_id="get_task_instance_dependencies_by_map_index",
)
def get_task_instance_dependencies(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    session: SessionDep,
    dag_bag: DagBagDep,
    map_index: int = -1,
) -> TaskDependencyCollectionResponse:
    """Get dependencies blocking task from getting scheduled."""
    query = select(TI).where(TI.dag_id == dag_id, TI.run_id == dag_run_id, TI.task_id == task_id)
    query = query.where(TI.map_index == map_index)

    result = session.execute(query).one_or_none()

    if result is None:
        error_message = (
            f"The Task Instance with dag_id: `{dag_id}`, run_id: `{dag_run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found",
        )
        raise HTTPException(status.HTTP_404_NOT_FOUND, error_message)

    ti = result[0]
    deps = []

    if ti.state in [None, TaskInstanceState.SCHEDULED]:
        dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == ti.dag_id, DagRun.run_id == ti.run_id))
        if dag_run:
            dag = dag_bag.get_dag_for_run(dag_run, session=session)
        else:
            dag = None

        if dag:
            try:
                ti.task = dag.get_task(ti.task_id)
            except TaskNotFound:
                pass
            else:
                dep_context = DepContext(SCHEDULER_QUEUED_DEPS)
                deps = sorted(
                    [
                        {"name": dep.dep_name, "reason": dep.reason}
                        for dep in ti.get_failed_dep_statuses(dep_context=dep_context, session=session)
                    ],
                    key=lambda x: x["name"],
                )

    return TaskDependencyCollectionResponse.model_validate({"dependencies": deps})


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/tries",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_task_instance_tries(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    session: SessionDep,
    map_index: int = -1,
) -> TaskInstanceHistoryCollectionResponse:
    """Get list of task instances history."""

    def _query(orm_object: Base) -> Select:
        query = eager_load_TI_and_TIH_for_validation(
            select(orm_object).where(
                orm_object.dag_id == dag_id,
                orm_object.run_id == dag_run_id,
                orm_object.task_id == task_id,
                orm_object.map_index == map_index,
            ),
            orm_model=orm_object,
        ).options(joinedload(orm_object.hitl_detail))
        return query

    # Exclude TaskInstance with state UP_FOR_RETRY since they have been recorded in TaskInstanceHistory
    tis = session.scalars(
        _query(TI).where(or_(TI.state != TaskInstanceState.UP_FOR_RETRY, TI.state.is_(None)))
    ).all()
    task_instances = list(session.scalars(_query(TIH)).all()) + list(tis)

    if not task_instances:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The Task Instance with dag_id: `{dag_id}`, run_id: `{dag_run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found",
        )
    return TaskInstanceHistoryCollectionResponse(
        task_instances=cast("list[TaskInstanceHistoryResponse]", task_instances),
        total_entries=len(task_instances),
    )


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/tries",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_mapped_task_instance_tries(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    session: SessionDep,
    map_index: int,
) -> TaskInstanceHistoryCollectionResponse:
    return get_task_instance_tries(
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        session=session,
    )


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/parameters",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_task_parameters(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    try_number: Annotated[int, Query(ge=1)],
    *,
    session: SessionDep,
) -> TaskParametersResponse:
    """Read instance-bound parameters after validating the requested attempt for compatibility."""
    identity = dict(dag_id=dag_id, run_id=dag_run_id, task_id=task_id, map_index=map_index)
    current = session.scalar(select(TI).filter_by(**identity))
    historical = session.scalar(select(TIH.try_number).filter_by(**identity, try_number=try_number))
    if current is None or (current.try_number != try_number and historical is None):
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Task Instance attempt not found")
    snapshot = session.scalar(select(TaskParameterSnapshot).filter_by(**identity))
    return TaskParametersResponse(
        **identity,
        try_number=try_number,
        dag_json=sanitize_parameters(snapshot.dag_json) if snapshot else None,
        operator_yaml=sanitize_parameters(snapshot.operator_yaml) if snapshot else None,
    )


def _get_task_parameter_component(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    component: Literal["dag_json", "operator_yaml"],
    *,
    session: SessionDep,
) -> dict | None:
    """Read the instance-bound component without selecting an execution attempt."""
    identity = dict(dag_id=dag_id, run_id=dag_run_id, task_id=task_id, map_index=map_index)
    if session.scalar(select(TI.id).filter_by(**identity)) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Task Instance not found")
    column = getattr(TaskParameterSnapshot, component)
    value = session.scalar(select(column).filter_by(**identity))
    return sanitize_parameters(value)


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/parameters/json_conf",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_task_json_conf(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    *,
    session: SessionDep,
) -> TaskJsonConfResponse:
    """Read the submitted and effective json_conf bound to this task instance, independent of retries."""
    component = _get_task_parameter_component(
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        component="dag_json",
        session=session,
    )
    return TaskJsonConfResponse(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        json_conf=component,
    )


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/parameters/operator_yaml",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_task_operator_yaml(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    *,
    session: SessionDep,
) -> TaskOperatorYamlResponse:
    """Read the operator YAML bound to this task instance, independent of retries."""
    component = _get_task_parameter_component(
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        component="operator_yaml",
        session=session,
    )
    return TaskOperatorYamlResponse(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        operator_yaml=component,
    )


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/rayDashboard",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_ray_dashboard_availability(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    try_number: Annotated[int, Query(ge=1)],
    session: SessionDep,
) -> RayDashboardAvailabilityResponse:
    """Get Ray Dashboard availability for a task instance attempt."""
    task_instance_exists = session.scalar(
        select(TI.id).where(
            TI.dag_id == dag_id,
            TI.run_id == dag_run_id,
            TI.task_id == task_id,
            TI.map_index == map_index,
        )
    )
    if task_instance_exists is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Task Instance not found")

    dashboard = get_ray_dashboard_task_instance(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
        session=session,
    )
    if dashboard is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Ray Dashboard data not found")

    sections = list(
        session.scalars(
            select(RayDashboardSnapshot.section)
            .where(RayDashboardSnapshot.dashboard_id == dashboard.id)
            .distinct()
            .order_by(RayDashboardSnapshot.section)
        )
    )
    metrics = list(
        session.scalars(
            select(RayDashboardMetricSample.metric_name)
            .where(RayDashboardMetricSample.dashboard_id == dashboard.id)
            .distinct()
            .order_by(RayDashboardMetricSample.metric_name)
        )
    )
    return RayDashboardAvailabilityResponse(dashboard=dashboard, sections=sections, metrics=metrics)


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/rayDashboard/snapshots",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_ray_dashboard_snapshots(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    try_number: Annotated[int, Query(ge=1)],
    session: SessionDep,
    section: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
    payload_sections: Annotated[
        list[str] | None,
        Query(description="Include payloads only for these sections; other rows contain metadata."),
    ] = None,
) -> RayDashboardSnapshotCollectionResponse:
    """Get Ray Dashboard section snapshots for a task instance attempt."""
    dashboard = get_ray_dashboard_task_instance(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
        session=session,
    )
    if dashboard is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Ray Dashboard data not found")

    model = RayDashboardSnapshot
    filters = [model.dashboard_id == dashboard.id]
    if section is not None:
        filters.append(model.section == section)
    total_entries = get_query_count(select(model.id).where(*filters), session=session)
    payload = (
        model.payload
        if payload_sections is None
        else case((model.section.in_(payload_sections), model.payload), else_=None)
    )
    query = (
        select(
            model.id,
            model.dashboard_id,
            model.section,
            model.source_status,
            model.source_error,
            payload.label("payload"),
            model.collected_at,
            model.created_at,
        )
        .where(*filters)
        .order_by(model.collected_at.desc(), model.id.desc())
        .limit(limit)
        .offset(offset)
        .execution_options(yield_per=1)
    )
    snapshots = []
    # Account for the JSON envelope, separators, and complete rows (including source_error).
    remaining = 4 * 1024 * 1024 - len(f'{{"snapshots":[],"total_entries":{total_entries}}}')

    def page_rows():
        if session.get_bind().dialect.name != "mysql":
            with session.execute(query) as result:
                yield from result.mappings()
            return

        # MySQL filesort can exhaust sort_buffer_size on a single JSON payload.
        # Sort only IDs and restore their order within each bounded batch.
        ids = list(session.scalars(query.with_only_columns(model.id)))
        unordered = query.order_by(None).limit(None).offset(None)
        for start in range(0, len(ids), 4):
            batch = ids[start : start + 4]
            with session.execute(unordered.where(model.id.in_(batch))) as result:
                rows = {row["id"]: row for row in result.mappings()}
            yield from (rows[key] for key in batch if key in rows)

    with closing(page_rows()) as result:
        for row in result:
            snapshot = RayDashboardSnapshotResponse.model_validate(row)
            size = len(snapshot.model_dump_json().encode()) + bool(snapshots)
            if size > remaining:
                if not snapshots:
                    raise HTTPException(413, "Snapshot exceeds the page byte limit")
                break
            snapshots.append(snapshot)
            remaining -= size
    return RayDashboardSnapshotCollectionResponse(snapshots=snapshots, total_entries=total_entries)


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/rayDashboard/actorRankings",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_ray_dashboard_actor_rankings(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    try_number: Annotated[int, Query(ge=1)],
    session: SessionDep,
) -> RayDashboardActorRankingsResponse:
    """Get actor CPU and memory rankings for a Ray Dashboard task attempt."""
    dashboard = get_ray_dashboard_task_instance(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
        session=session,
    )
    if dashboard is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Ray Dashboard data not found")

    context_by_key = _get_actor_context_by_key(dashboard.id, session)
    samples = session.scalars(
        select(RayDashboardMetricSample)
        .where(
            RayDashboardMetricSample.dashboard_id == dashboard.id,
            or_(
                RayDashboardMetricSample.actor_id.is_not(None),
                RayDashboardMetricSample.actor_name.is_not(None),
            ),
        )
        .order_by(RayDashboardMetricSample.sampled_at.desc())
        .limit(RAY_DASHBOARD_ACTOR_RANKING_SAMPLE_LIMIT)
    )

    cpu_samples_by_actor: dict[str, RayDashboardMetricSample] = {}
    memory_samples_by_actor: dict[str, RayDashboardMetricSample] = {}
    for sample in samples:
        actor_key = _get_actor_key_from_sample(sample)
        if actor_key is None:
            continue
        if _is_actor_cpu_metric(sample, actor_key) and actor_key not in cpu_samples_by_actor:
            cpu_samples_by_actor[actor_key] = sample
        if _is_actor_memory_metric(sample, actor_key) and actor_key not in memory_samples_by_actor:
            memory_samples_by_actor[actor_key] = sample

    return RayDashboardActorRankingsResponse(
        cpu=_top_actor_ranking_rows(cpu_samples_by_actor, context_by_key),
        memory=_top_actor_ranking_rows(memory_samples_by_actor, context_by_key),
    )


def _validate_timeline_range(start_date: datetime | None, end_date: datetime | None) -> None:
    if any(date is not None and date.utcoffset() is None for date in (start_date, end_date)):
        raise HTTPException(422, "Timeline boundaries must include a time zone")
    if start_date and end_date and start_date > end_date:
        raise HTTPException(422, "start_date must not exceed end_date")


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/rayDashboard/actorAliveTimeline",
    response_model_exclude_unset=True,
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_ray_dashboard_actor_alive_timeline(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    try_number: Annotated[int, Query(ge=1)],
    session: SessionDep,
    bucket_seconds: Annotated[int, Query(ge=1, le=3600)] = 10,
    start_date: Annotated[datetime | None, Query()] = None,
    end_date: Annotated[datetime | None, Query()] = None,
    max_points: Annotated[int | None, Query(ge=4, le=5000)] = None,
    limit: Annotated[int, Query(ge=1, le=RAY_DASHBOARD_ALIVE_ACTOR_TIMELINE_SAMPLE_LIMIT)] = (
        RAY_DASHBOARD_ALIVE_ACTOR_TIMELINE_SAMPLE_LIMIT
    ),
) -> RayDashboardActorAliveTimelineResponse:
    """Get alive AlgoOperatorActor counts over time using pod-level time buckets."""
    dashboard = get_ray_dashboard_task_instance(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
        session=session,
    )
    if dashboard is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Ray Dashboard data not found")

    if max_points is not None:
        _validate_timeline_range(start_date, end_date)
        timeline = read_ray_timeline(
            dashboard_id=dashboard.id,
            metric_name=RAY_DASHBOARD_ALIVE_ACTOR_METRIC_NAME,
            actor_name=RAY_DASHBOARD_ALIVE_ACTOR_NAME,
            state=RAY_DASHBOARD_ALIVE_ACTOR_STATE,
            start_date=start_date,
            end_date=end_date,
            max_points=max_points,
            bucket_seconds=bucket_seconds,
            alive=True,
            session=session,
        )
        return RayDashboardActorAliveTimelineResponse(
            bucket_seconds=bucket_seconds,
            points=[
                RayDashboardActorAliveTimelinePoint(
                    sampled_at=_bucket_start(point.sampled_at, bucket_seconds),
                    value=point.value,
                    **({"break_before": True} if point.break_before else {}),
                )
                for point in timeline.samples
            ],
        )

    query = select(RayDashboardMetricSample).where(
        RayDashboardMetricSample.dashboard_id == dashboard.id,
        RayDashboardMetricSample.metric_name == RAY_DASHBOARD_ALIVE_ACTOR_METRIC_NAME,
        RayDashboardMetricSample.actor_name == RAY_DASHBOARD_ALIVE_ACTOR_NAME,
        RayDashboardMetricSample.state == RAY_DASHBOARD_ALIVE_ACTOR_STATE,
        RayDashboardMetricSample.pod_ip.is_not(None),
    )
    if start_date is not None:
        query = query.where(RayDashboardMetricSample.sampled_at >= start_date)
    if end_date is not None:
        query = query.where(RayDashboardMetricSample.sampled_at <= end_date)

    samples = session.scalars(query.order_by(RayDashboardMetricSample.sampled_at.asc()).limit(limit)).all()
    return RayDashboardActorAliveTimelineResponse(
        bucket_seconds=bucket_seconds,
        points=_actor_alive_timeline_points(samples, bucket_seconds),
    )


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/rayDashboard/metrics/timeline",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_ray_dashboard_metric_timeline(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    try_number: Annotated[int, Query(ge=1)],
    session: SessionDep,
    metric_name: Annotated[str | None, Query()] = None,
    node_type: Annotated[str | None, Query()] = None,
    pod_ip: Annotated[str | None, Query()] = None,
    actor_name: Annotated[str | None, Query()] = None,
    state: Annotated[str | None, Query()] = None,
    start_date: Annotated[datetime | None, Query()] = None,
    end_date: Annotated[datetime | None, Query()] = None,
    max_points: Annotated[int, Query(ge=4, le=5000)] = 1000,
    nodes_only: bool = False,
    include_summary: bool = False,
) -> RayMetricTimeline:
    """Get full-range extrema per Pod, or per metric for the dashboard overview."""
    _validate_timeline_range(start_date, end_date)
    if (include_summary or nodes_only) and metric_name is not None:
        raise HTTPException(422, "Summary and node views cannot be combined with a Pod metric")
    if (actor_name is None) != (state is None) or (
        metric_name is None and (actor_name or node_type or pod_ip)
    ):
        raise HTTPException(422, "Pod filters require metric_name and actor_name must be paired with state")
    dashboard = get_ray_dashboard_task_instance(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
        session=session,
    )
    if dashboard is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Ray Dashboard data not found")
    return read_ray_timeline(
        dashboard_id=dashboard.id,
        metric_name=metric_name,
        nodes_only=nodes_only,
        include_summary=include_summary,
        node_type=node_type,
        pod_ip=pod_ip,
        actor_name=actor_name,
        state=state,
        start_date=start_date,
        end_date=end_date,
        max_points=max_points,
        session=session,
    )


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/rayDashboard/metrics",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_ray_dashboard_metric_samples(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    try_number: Annotated[int, Query(ge=1)],
    session: SessionDep,
    metric_name: Annotated[str | None, Query()] = None,
    actor_name: Annotated[str | None, Query()] = None,
    node_type: Annotated[str | None, Query()] = None,
    pod_ip: Annotated[str | None, Query()] = None,
    state: Annotated[str | None, Query()] = None,
    start_date: Annotated[datetime | None, Query()] = None,
    end_date: Annotated[datetime | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> RayDashboardMetricSampleCollectionResponse:
    """Get Ray Dashboard metric samples for a task instance attempt."""
    dashboard = get_ray_dashboard_task_instance(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
        session=session,
    )
    if dashboard is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Ray Dashboard data not found")

    query = select(RayDashboardMetricSample).where(RayDashboardMetricSample.dashboard_id == dashboard.id)
    if metric_name is not None:
        query = query.where(RayDashboardMetricSample.metric_name == metric_name)
    if actor_name is not None:
        query = query.where(RayDashboardMetricSample.actor_name == actor_name)
    if node_type is not None:
        query = query.where(RayDashboardMetricSample.name == node_type)
    if pod_ip is not None:
        query = query.where(RayDashboardMetricSample.pod_ip == pod_ip)
    if state is not None:
        query = query.where(RayDashboardMetricSample.state == state)
    if start_date is not None:
        query = query.where(RayDashboardMetricSample.sampled_at >= start_date)
    if end_date is not None:
        query = query.where(RayDashboardMetricSample.sampled_at <= end_date)

    total_entries = get_query_count(query, session=session)
    samples = session.scalars(
        query.order_by(RayDashboardMetricSample.sampled_at.asc()).limit(limit).offset(offset)
    ).all()
    return RayDashboardMetricSampleCollectionResponse(samples=samples, total_entries=total_entries)


def _ai_resource_analysis_response(
    analysis: TaskInstanceAIResourceAnalysis, *, cached: bool
) -> TaskInstanceAIResourceAnalysisResponse:
    return TaskInstanceAIResourceAnalysisResponse(
        cached=cached,
        analysis_schema_version=analysis.analysis_schema_version,
        ray_payload_sha256=analysis.ray_payload_sha256,
        summary=analysis.summary,
        items=[TaskInstanceAIResourceAnalysisItem.model_validate(item) for item in analysis.analysis_items],
        request_id=analysis.llm_request_id,
        provider=analysis.provider,
        model=analysis.model,
        created_at=analysis.created_at,
        updated_at=analysis.updated_at,
    )


def _get_task_attempt_state(
    *, dag_id: str, run_id: str, task_id: str, map_index: int, try_number: int, session
) -> TaskInstanceState | None:
    state = session.scalar(
        select(TI.state).where(
            TI.dag_id == dag_id,
            TI.run_id == run_id,
            TI.task_id == task_id,
            TI.map_index == map_index,
            TI.try_number == try_number,
        )
    )
    if state is not None:
        return TaskInstanceState(state)
    state = session.scalar(
        select(TIH.state).where(
            TIH.dag_id == dag_id,
            TIH.run_id == run_id,
            TIH.task_id == task_id,
            TIH.map_index == map_index,
            TIH.try_number == try_number,
        )
    )
    return TaskInstanceState(state) if state is not None else None


def _require_task_log_access(*, dag_id: str, user: GetUserDep) -> None:
    if not get_auth_manager().is_authorized_dag(
        method="GET",
        access_entity=DagAccessEntity.TASK_LOGS,
        details=DagDetails(id=dag_id, team_name=DagModel.get_team_name(dag_id)),
        user=user,
    ):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN, "User is not authorized to read task logs for this DAG"
        )


def _ai_diagnosis_response(
    diagnosis: TaskInstanceAIDiagnosis, *, cached: bool
) -> TaskInstanceAIDiagnosisResponse:
    return TaskInstanceAIDiagnosisResponse(
        cached=cached,
        dag_id=diagnosis.dag_id,
        run_id=diagnosis.run_id,
        task_id=diagnosis.task_id,
        map_index=diagnosis.map_index,
        try_number=diagnosis.try_number,
        state=diagnosis.state,
        log_line_count=diagnosis.log_line_count,
        log_excerpt_sha256=diagnosis.log_excerpt_sha256,
        request_id=diagnosis.llm_request_id,
        provider=diagnosis.provider,
        model=diagnosis.model,
        summary=diagnosis.summary,
        items=[TaskInstanceAIDiagnosisItem.model_validate(item) for item in diagnosis.diagnosis_items],
        created_at=diagnosis.created_at,
        updated_at=diagnosis.updated_at,
    )


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/aiResourceAnalysis",
    responses=create_openapi_http_exception_doc(
        [status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND, status.HTTP_502_BAD_GATEWAY]
    ),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_task_instance_ai_resource_analysis(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    try_number: Annotated[int, Query(ge=1)],
    session: SessionDep,
) -> TaskInstanceAIResourceAnalysisResponse:
    """Analyze Ray resource utilization and configuration for a completed task attempt."""
    try:
        analysis, cached = analyze_task_instance_resources(
            dag_id=dag_id,
            run_id=dag_run_id,
            task_id=task_id,
            map_index=map_index,
            try_number=try_number,
            session=session,
        )
    except (
        AIDiagnosisDisabledError,
        AIResourceAnalysisTaskNotFoundError,
        AIResourceAnalysisUnavailableError,
    ) as error:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(error)) from error
    except AIResourceAnalysisInvalidTaskStateError as error:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(error)) from error
    except (AIDiagnosisLLMProxyError, AIResourceAnalysisResponseError) as error:
        raise HTTPException(status.HTTP_502_BAD_GATEWAY, str(error)) from error
    return _ai_resource_analysis_response(analysis, cached=cached)


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/aiDiagnosis",
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_403_FORBIDDEN,
            status.HTTP_404_NOT_FOUND,
            status.HTTP_502_BAD_GATEWAY,
        ]
    ),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_task_instance_ai_diagnosis(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    try_number: Annotated[int, Query(ge=1)],
    dag_bag: DagBagDep,
    session: SessionDep,
    user: GetUserDep,
    force_refresh: bool = False,
) -> TaskInstanceAIDiagnosisResponse:
    """Diagnose the failure cause of a failed task attempt."""
    task_state = _get_task_attempt_state(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        try_number=try_number,
        session=session,
    )
    if task_state is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Task instance attempt not found")
    if task_state != TaskInstanceState.FAILED:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST, "AI failure diagnosis is only available for failed task instances"
        )
    _require_task_log_access(dag_id=dag_id, user=user)
    try:
        diagnosis, cached = diagnose_task_instance(
            dag_id=dag_id,
            run_id=dag_run_id,
            task_id=task_id,
            map_index=map_index,
            try_number=try_number,
            dag_bag=dag_bag,
            session=session,
            force_refresh=force_refresh,
        )
    except (AIDiagnosisDisabledError, AIDiagnosisTaskNotFoundError) as error:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(error)) from error
    except AIDiagnosisInvalidTaskStateError as error:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(error)) from error
    except (AIDiagnosisLogReadError, AIDiagnosisLLMProxyError) as error:
        raise HTTPException(status.HTTP_502_BAD_GATEWAY, str(error)) from error
    return _ai_diagnosis_response(diagnosis, cached=cached)


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/aiDiagnosis/latest",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_LOGS))],
)
def get_latest_task_instance_ai_diagnosis_history(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    session: SessionDep,
) -> TaskInstanceAIDiagnosisResponse:
    """Get the latest stored AI diagnosis for a task instance without generating a new one."""
    diagnosis = get_latest_task_instance_ai_diagnosis(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        map_index=map_index,
        session=session,
    )
    if diagnosis is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "AI diagnosis history not found")

    return _ai_diagnosis_response(diagnosis, cached=True)


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_mapped_task_instance(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    map_index: int,
    session: SessionDep,
) -> TaskInstanceResponse:
    """Get task instance."""
    query = (
        select(TI)
        .where(TI.dag_id == dag_id, TI.run_id == dag_run_id, TI.task_id == task_id, TI.map_index == map_index)
        .options(joinedload(TI.rendered_task_instance_fields))
        .options(joinedload(TI.dag_version))
        .options(joinedload(TI.dag_run).options(joinedload(DagRun.dag_model)))
    )
    task_instance = session.scalar(query)

    if task_instance is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The Mapped Task Instance with dag_id: `{dag_id}`, run_id: `{dag_run_id}`, task_id: `{task_id}`, and map_index: `{map_index}` was not found",
        )

    return task_instance


@task_instances_router.get(
    task_instances_prefix,
    responses=create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_task_instances(
    dag_id: str,
    dag_run_id: str,
    dag_bag: DagBagDep,
    task_id: Annotated[FilterParam[str | None], Depends(filter_param_factory(TI.task_id, str | None))],
    run_after_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("run_after", TI))],
    logical_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("logical_date", TI))],
    start_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("start_date", TI))],
    end_date_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("end_date", TI))],
    update_at_range: Annotated[RangeFilter, Depends(datetime_range_filter_factory("updated_at", TI))],
    duration_range: Annotated[RangeFilter, Depends(float_range_filter_factory("duration", TI))],
    task_display_name_pattern: QueryTITaskDisplayNamePatternSearch,
    task_group_id: QueryTITaskGroupFilter,
    dag_id_pattern: Annotated[_SearchParam, Depends(search_param_factory(TI.dag_id, "dag_id_pattern"))],
    run_id_pattern: Annotated[_SearchParam, Depends(search_param_factory(TI.run_id, "run_id_pattern"))],
    state: QueryTIStateFilter,
    pool: QueryTIPoolFilter,
    pool_name_pattern: QueryTIPoolNamePatternSearch,
    queue: QueryTIQueueFilter,
    queue_name_pattern: QueryTIQueueNamePatternSearch,
    executor: QueryTIExecutorFilter,
    version_number: QueryTIDagVersionFilter,
    try_number: QueryTITryNumberFilter,
    operator: QueryTIOperatorFilter,
    operator_name_pattern: QueryTIOperatorNamePatternSearch,
    map_index: QueryTIMapIndexFilter,
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                [
                    "id",
                    "state",
                    "duration",
                    "start_date",
                    "end_date",
                    "map_index",
                    "try_number",
                    "logical_date",
                    "run_after",
                    "data_interval_start",
                    "data_interval_end",
                    "rendered_map_index",
                    "operator",
                ],
                TI,
                to_replace={
                    "logical_date": DagRun.logical_date,
                    "run_after": DagRun.run_after,
                    "data_interval_start": DagRun.data_interval_start,
                    "data_interval_end": DagRun.data_interval_end,
                },
            ).dynamic_depends(default="map_index")
        ),
    ],
    readable_ti_filter: ReadableTIFilterDep,
    session: SessionDep,
) -> TaskInstanceCollectionResponse:
    """
    Get list of task instances.

    This endpoint allows specifying `~` as the dag_id, dag_run_id to retrieve Task Instances for all DAGs
    and DAG runs.
    """
    dag_run = None
    query = eager_load_TI_and_TIH_for_validation(select(TI))
    if dag_run_id != "~":
        if dag_id == "~":
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "dag_id is required when dag_run_id is specified",
            )
        dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == dag_run_id))
        if not dag_run:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                f"DagRun with dag_id: `{dag_id}` and run_id: `{dag_run_id}` was not found",
            )
        query = query.where(TI.run_id == dag_run_id)
    if dag_id != "~":
        dag = get_dag_for_run_or_latest_version(dag_bag, dag_run, dag_id, session)
        query = query.where(TI.dag_id == dag_id)
        if dag:
            task_group_id.dag = dag

    task_instance_select, total_entries = paginated_select(
        statement=query,
        filters=[
            run_after_range,
            logical_date_range,
            start_date_range,
            end_date_range,
            update_at_range,
            duration_range,
            state,
            pool,
            pool_name_pattern,
            queue,
            queue_name_pattern,
            executor,
            task_id,
            task_display_name_pattern,
            task_group_id,
            dag_id_pattern,
            run_id_pattern,
            version_number,
            readable_ti_filter,
            try_number,
            operator,
            operator_name_pattern,
            map_index,
        ],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )

    task_instances = session.scalars(task_instance_select)
    return TaskInstanceCollectionResponse(
        task_instances=task_instances,
        total_entries=total_entries,
    )


@task_instances_router.post(
    task_instances_prefix + "/list",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(action_logging()),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
    ],
)
def get_task_instances_batch(
    dag_id: Literal["~"],
    dag_run_id: Literal["~"],
    body: TaskInstancesBatchBody,
    readable_ti_filter: ReadableTIFilterDep,
    session: SessionDep,
) -> TaskInstanceCollectionResponse:
    """Get list of task instances."""
    dag_ids = FilterParam(TI.dag_id, body.dag_ids, FilterOptionEnum.IN)  # type: ignore[arg-type]
    dag_run_ids = FilterParam(TI.run_id, body.dag_run_ids, FilterOptionEnum.IN)  # type: ignore[arg-type]
    task_ids = FilterParam(TI.task_id, body.task_ids, FilterOptionEnum.IN)  # type: ignore[arg-type]
    run_after = RangeFilter(
        Range(
            lower_bound_gte=body.run_after_gte,
            lower_bound_gt=body.run_after_gt,
            upper_bound_lte=body.run_after_lte,
            upper_bound_lt=body.run_after_lt,
        ),
        attribute=DagRun.run_after,
    )
    logical_date = RangeFilter(
        Range(
            lower_bound_gte=body.logical_date_gte,
            lower_bound_gt=body.logical_date_gt,
            upper_bound_lte=body.logical_date_lte,
            upper_bound_lt=body.logical_date_lt,
        ),
        attribute=DagRun.logical_date,
    )
    start_date = RangeFilter(
        Range(
            lower_bound_gte=body.start_date_gte,
            lower_bound_gt=body.start_date_gt,
            upper_bound_lte=body.start_date_lte,
            upper_bound_lt=body.start_date_lt,
        ),
        attribute=TI.start_date,  # type: ignore[arg-type]
    )
    end_date = RangeFilter(
        Range(
            lower_bound_gte=body.end_date_gte,
            lower_bound_gt=body.end_date_gt,
            upper_bound_lte=body.end_date_lte,
            upper_bound_lt=body.end_date_lt,
        ),
        attribute=TI.end_date,  # type: ignore[arg-type]
    )
    duration = RangeFilter(
        Range(
            lower_bound_gte=body.duration_gte,
            lower_bound_gt=body.duration_gt,
            upper_bound_lte=body.duration_lte,
            upper_bound_lt=body.duration_lt,
        ),
        attribute=TI.duration,  # type: ignore[arg-type]
    )
    state = FilterParam(TI.state, body.state, FilterOptionEnum.ANY_EQUAL)  # type: ignore[arg-type]
    pool = FilterParam(TI.pool, body.pool, FilterOptionEnum.ANY_EQUAL)  # type: ignore[arg-type]
    queue = FilterParam(TI.queue, body.queue, FilterOptionEnum.ANY_EQUAL)  # type: ignore[arg-type]
    executor = FilterParam(TI.executor, body.executor, FilterOptionEnum.ANY_EQUAL)  # type: ignore[arg-type]

    offset = OffsetFilter(body.page_offset)
    limit = LimitFilter(body.page_limit)

    order_by = SortParam(
        ["id", "state", "duration", "start_date", "end_date", "map_index"],
        TI,
    ).set_value([body.order_by] if body.order_by else None)

    query = eager_load_TI_and_TIH_for_validation(select(TI))
    task_instance_select, total_entries = paginated_select(
        statement=query,
        filters=[
            dag_ids,
            dag_run_ids,
            task_ids,
            run_after,
            logical_date,
            start_date,
            end_date,
            duration,
            state,
            pool,
            queue,
            executor,
            readable_ti_filter,
        ],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )
    task_instance_select = task_instance_select.options(
        joinedload(TI.rendered_task_instance_fields),
    )

    task_instances = session.scalars(task_instance_select)

    return TaskInstanceCollectionResponse(
        task_instances=task_instances,
        total_entries=total_entries,
    )


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/tries/{task_try_number}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_task_instance_try_details(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    task_try_number: int,
    session: SessionDep,
    map_index: int = -1,
) -> TaskInstanceHistoryResponse:
    """Get task instance details by try number."""

    def _query(orm_object: Base) -> TI | TIH | None:
        query = select(orm_object).where(
            orm_object.dag_id == dag_id,
            orm_object.run_id == dag_run_id,
            orm_object.task_id == task_id,
            orm_object.try_number == task_try_number,
            orm_object.map_index == map_index,
        )

        ti_or_tih = session.scalar(query)
        return ti_or_tih

    ti_or_tih = _query(TI) or _query(TIH)
    if ti_or_tih is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The Task Instance with dag_id: `{dag_id}`, run_id: `{dag_run_id}`, task_id: `{task_id}`, try_number: `{task_try_number}` and map_index: `{map_index}` was not found",
        )
    return ti_or_tih


@task_instances_router.get(
    task_instances_prefix + "/{task_id}/{map_index}/tries/{task_try_number}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def get_mapped_task_instance_try_details(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    task_try_number: int,
    session: SessionDep,
    map_index: int,
) -> TaskInstanceHistoryResponse:
    return get_task_instance_try_details(
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        task_id=task_id,
        task_try_number=task_try_number,
        map_index=map_index,
        session=session,
    )


@task_instances_router.post(
    "/clearTaskInstances",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND, status.HTTP_409_CONFLICT]),
    dependencies=[
        Depends(action_logging()),
        Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.TASK_INSTANCE)),
    ],
)
def post_clear_task_instances(
    dag_id: str,
    dag_bag: DagBagDep,
    body: ClearTaskInstancesBody,
    session: SessionDep,
) -> TaskInstanceCollectionResponse:
    """Clear task instances."""
    dag = get_latest_version_of_dag(dag_bag, dag_id, session)

    reset_dag_runs = body.reset_dag_runs
    dry_run = body.dry_run
    # We always pass dry_run here, otherwise this would try to confirm on the terminal!
    dag_run_id = body.dag_run_id
    future = body.include_future
    past = body.include_past
    downstream = body.include_downstream
    upstream = body.include_upstream

    if dag_run_id is not None:
        dag_run: DagRun | None = session.scalar(
            select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == dag_run_id)
        )
        if dag_run is None:
            error_message = f"Dag Run id {dag_run_id} not found in dag {dag_id}"
            raise HTTPException(status.HTTP_404_NOT_FOUND, error_message)
        # Get the specific dag version:
        dag = get_dag_for_run(dag_bag, dag_run, session)
        if (past or future) and dag_run.logical_date is None:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "Cannot use include_past or include_future with no logical_date(e.g. manually or asset-triggered).",
            )
        body.start_date = dag_run.logical_date if dag_run.logical_date is not None else None
        body.end_date = dag_run.logical_date if dag_run.logical_date is not None else None

    if past:
        body.start_date = None

    if future:
        body.end_date = None

    if (task_markers_to_clear := body.task_ids) is not None:
        mapped_tasks_tuples = {t for t in task_markers_to_clear if isinstance(t, tuple)}
        # Unmapped tasks are expressed in their task_ids (without map_indexes)
        normal_task_ids = {t for t in task_markers_to_clear if not isinstance(t, tuple)}

        def _collect_relatives(run_id: str, direction: Literal["upstream", "downstream"]) -> None:
            from airflow.models.taskinstance import find_relevant_relatives

            relevant_relatives = find_relevant_relatives(
                normal_task_ids,
                mapped_tasks_tuples,
                dag=dag,
                run_id=run_id,
                direction=direction,
                session=session,
            )
            normal_task_ids.update(t for t in relevant_relatives if not isinstance(t, tuple))
            mapped_tasks_tuples.update(t for t in relevant_relatives if isinstance(t, tuple))

        # We can't easily calculate upstream/downstream map indexes when not
        # working for a specific dag run. It's possible by looking at the runs
        # one by one, but that is both resource-consuming and logically complex.
        # So instead we'll just clear all the tis based on task ID and hope
        # that's good enough for most cases.
        if dag_run_id is None:
            if upstream or downstream:
                partial_dag = dag.partial_subset(
                    task_ids=normal_task_ids.union(tid for tid, _ in mapped_tasks_tuples),
                    include_downstream=downstream,
                    include_upstream=upstream,
                    exclude_original=True,
                )
                normal_task_ids.update(partial_dag.task_dict)
        else:
            if upstream:
                _collect_relatives(dag_run_id, "upstream")
            if downstream:
                _collect_relatives(dag_run_id, "downstream")

        task_markers_to_clear = [
            *normal_task_ids,
            *((t, m) for t, m in mapped_tasks_tuples if t not in normal_task_ids),
        ]

    if dag_run_id is not None and not (past or future):
        # Use run_id-based clearing when we have a specific dag_run_id and not using past/future
        task_instances = dag.clear(
            dry_run=True,
            task_ids=task_markers_to_clear,
            run_id=dag_run_id,
            session=session,
            run_on_latest_version=body.run_on_latest_version,
            only_failed=body.only_failed,
            only_running=body.only_running,
        )
    else:
        # Use date-based clearing when no dag_run_id or when past/future is specified
        task_instances = dag.clear(
            dry_run=True,
            task_ids=task_markers_to_clear,
            start_date=body.start_date,
            end_date=body.end_date,
            session=session,
            run_on_latest_version=body.run_on_latest_version,
            only_failed=body.only_failed,
            only_running=body.only_running,
        )

    if not dry_run:
        try:
            clear_task_instances(
                task_instances,
                session,
                DagRunState.QUEUED if reset_dag_runs else False,
                run_on_latest_version=body.run_on_latest_version,
                prevent_running_task=body.prevent_running_task,
            )
        except AirflowClearRunningTaskException as e:
            raise HTTPException(status.HTTP_409_CONFLICT, str(e)) from e

    return TaskInstanceCollectionResponse(
        task_instances=[TaskInstanceResponse.model_validate(ti) for ti in task_instances],
        total_entries=len(task_instances),
    )


@task_instances_router.patch(
    task_instances_prefix + "/{task_id}/dry_run",
    responses=create_openapi_http_exception_doc(
        [status.HTTP_404_NOT_FOUND, status.HTTP_400_BAD_REQUEST],
    ),
    dependencies=[Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.TASK_INSTANCE))],
    operation_id="patch_task_instance_dry_run",
)
@task_instances_router.patch(
    task_instances_prefix + "/{task_id}/{map_index}/dry_run",
    responses=create_openapi_http_exception_doc(
        [status.HTTP_404_NOT_FOUND, status.HTTP_400_BAD_REQUEST],
    ),
    dependencies=[Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.TASK_INSTANCE))],
    operation_id="patch_task_instance_dry_run_by_map_index",
)
def patch_task_instance_dry_run(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    dag_bag: DagBagDep,
    body: PatchTaskInstanceBody,
    session: SessionDep,
    map_index: int | None = None,
    update_mask: list[str] | None = Query(None),
) -> TaskInstanceCollectionResponse:
    """Update a task instance dry_run mode."""
    dag, tis, data = _patch_ti_validate_request(
        dag_id, dag_run_id, task_id, dag_bag, body, session, map_index, update_mask
    )

    if data.get("new_state"):
        tis = (
            dag.set_task_instance_state(
                task_id=task_id,
                run_id=dag_run_id,
                map_indexes=[map_index] if map_index is not None else None,
                state=data["new_state"],
                upstream=body.include_upstream,
                downstream=body.include_downstream,
                future=body.include_future,
                past=body.include_past,
                commit=False,
                session=session,
            )
            or []
        )

    return TaskInstanceCollectionResponse(
        task_instances=[
            TaskInstanceResponse.model_validate(
                ti,
            )
            for ti in tis
        ],
        total_entries=len(tis),
    )


@task_instances_router.patch(
    task_instances_prefix,
    dependencies=[Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def bulk_task_instances(
    request: BulkBody[BulkTaskInstanceBody],
    session: SessionDep,
    dag_id: str,
    dag_bag: DagBagDep,
    dag_run_id: str,
    user: GetUserDep,
) -> BulkResponse:
    """Bulk update, and delete task instances."""
    return BulkTaskInstanceService(
        session=session, request=request, dag_id=dag_id, dag_run_id=dag_run_id, dag_bag=dag_bag, user=user
    ).handle_request()


@task_instances_router.patch(
    task_instances_prefix + "/{task_id}",
    responses=create_openapi_http_exception_doc(
        [status.HTTP_404_NOT_FOUND, status.HTTP_400_BAD_REQUEST, status.HTTP_409_CONFLICT],
    ),
    dependencies=[
        Depends(action_logging()),
        Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.TASK_INSTANCE)),
    ],
    operation_id="patch_task_instance",
)
@task_instances_router.patch(
    task_instances_prefix + "/{task_id}/{map_index}",
    responses=create_openapi_http_exception_doc(
        [status.HTTP_404_NOT_FOUND, status.HTTP_400_BAD_REQUEST, status.HTTP_409_CONFLICT],
    ),
    dependencies=[
        Depends(action_logging()),
        Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.TASK_INSTANCE)),
    ],
    operation_id="patch_task_instance_by_map_index",
)
def patch_task_instance(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    dag_bag: DagBagDep,
    body: PatchTaskInstanceBody,
    user: GetUserDep,
    session: SessionDep,
    map_index: int | None = None,
    update_mask: list[str] | None = Query(None),
) -> TaskInstanceCollectionResponse:
    """Update a task instance."""
    dag, tis, data = _patch_ti_validate_request(
        dag_id, dag_run_id, task_id, dag_bag, body, session, map_index, update_mask
    )

    for key, _ in data.items():
        if key == "new_state":
            # Create BulkTaskInstanceBody object with map_index field
            bulk_ti_body = BulkTaskInstanceBody(
                task_id=task_id,
                map_index=map_index,
                new_state=body.new_state,
                note=body.note,
                include_upstream=body.include_upstream,
                include_downstream=body.include_downstream,
                include_future=body.include_future,
                include_past=body.include_past,
            )

            _patch_task_instance_state(
                user=user,
                task_id=task_id,
                dag_run_id=dag_run_id,
                dag=dag,
                task_instance_body=bulk_ti_body,
                data=data,
                session=session,
            )

        elif key == "note":
            _patch_task_instance_note(
                task_instance_body=body,
                tis=tis,
                user=user,
                update_mask=update_mask,
            )

    return TaskInstanceCollectionResponse(
        task_instances=[
            TaskInstanceResponse.model_validate(
                ti,
            )
            for ti in tis
        ],
        total_entries=len(tis),
    )


@task_instances_router.delete(
    task_instances_prefix + "/{task_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_dag(method="DELETE", access_entity=DagAccessEntity.TASK_INSTANCE))],
)
def delete_task_instance(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    session: SessionDep,
    map_index: int = -1,
) -> None:
    """Delete a task instance."""
    query = select(TI).where(
        TI.dag_id == dag_id,
        TI.run_id == dag_run_id,
        TI.task_id == task_id,
    )

    query = query.where(TI.map_index == map_index)
    task_instance = session.scalar(query)
    if task_instance is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The Task Instance with dag_id: `{dag_id}`, run_id: `{dag_run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found",
        )

    session.delete(task_instance)
