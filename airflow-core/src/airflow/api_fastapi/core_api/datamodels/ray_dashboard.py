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
from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import Field, JsonValue

from airflow.api_fastapi.core_api.base import BaseModel


class RayDashboardResponse(BaseModel):
    """Ray Dashboard metadata response."""

    id: UUID
    dag_id: str
    run_id: str
    task_id: str
    map_index: int
    try_number: int
    dashboard_url: str | None
    ray_cluster_id: str | None
    ray_cluster_name: str | None
    ray_namespace: str | None
    ray_job_id: str | None
    ray_submission_id: str | None
    status: str | None
    collector_status: str | None
    collector_error: str | None
    collector_metadata: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime


class RayDashboardAvailabilityResponse(BaseModel):
    """Available Ray Dashboard data for a task attempt."""

    dashboard: RayDashboardResponse
    sections: list[str] = Field(default_factory=list)
    metrics: list[str] = Field(default_factory=list)


class RayDashboardSnapshotResponse(BaseModel):
    """Ray Dashboard section snapshot response."""

    id: UUID
    dashboard_id: UUID
    section: str
    source_status: str | None
    source_error: str | None
    payload: JsonValue | None
    collected_at: datetime
    created_at: datetime


class RayDashboardSnapshotCollectionResponse(BaseModel):
    """Ray Dashboard section snapshot collection response."""

    snapshots: list[RayDashboardSnapshotResponse]
    total_entries: int


class RayDashboardMetricSampleResponse(BaseModel):
    """Ray Dashboard metric sample response."""

    id: UUID
    dashboard_id: UUID
    metric_name: str
    metric_unit: str | None
    pod_name: str | None
    pod_id: str | None
    pod_ip: str | None
    actor_name: str | None
    actor_class: str | None
    actor_id: str | None
    name: str | None
    state: str | None
    labels: dict[str, Any] | None
    value: float
    sampled_at: datetime
    created_at: datetime


class RayDashboardMetricSampleCollectionResponse(BaseModel):
    """Ray Dashboard metric sample collection response."""

    samples: list[RayDashboardMetricSampleResponse]
    total_entries: int


class RayDashboardActorResourceRankingRow(BaseModel):
    """Actor-scoped Ray resource ranking row."""

    actor_key: str
    actor_id: str | None = None
    actor_name: str | None = None
    class_name: str | None = None
    state: str | None = None
    metric_name: str
    metric_unit: str | None
    labels: dict[str, Any] | None
    value: float
    sampled_at: datetime


class RayDashboardActorRankingsResponse(BaseModel):
    """Actor CPU and memory rankings for a task attempt."""

    cpu: list[RayDashboardActorResourceRankingRow] = Field(default_factory=list)
    memory: list[RayDashboardActorResourceRankingRow] = Field(default_factory=list)


class RayDashboardActorAliveTimelinePoint(BaseModel):
    """Actor alive count for one time bucket."""

    break_before: bool = False

    sampled_at: datetime
    value: float


class RayDashboardActorAliveTimelineResponse(BaseModel):
    """Alive actor count timeline for a task attempt."""

    bucket_seconds: int
    points: list[RayDashboardActorAliveTimelinePoint] = Field(default_factory=list)


class RayMetricPoint(BaseModel):
    """A plotted sample, with no ORM metadata or label payload."""

    break_before: bool = False

    metric_name: str
    metric_unit: str | None
    pod_ip: str | None
    name: str | None
    sampled_at: datetime
    value: float


class RayMetricTimeline(BaseModel):
    """Samples spanning the requested interval and the available Pod choices."""

    samples: list[RayMetricPoint]
    pod_ips: list[str]
    sampled: bool
    series_limited: bool = False
    summary: list[RayMetricPoint] | None = None
