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

"""Validate worker targets and build display text from checked values only."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from airflow.api_fastapi.core_api.services.public.ray_resource_parameters import quantity
from airflow.api_fastapi.core_api.services.public.ray_resource_stats import Limits

Record = dict[str, Any]
MAX_GROWTH = Decimal("1.5")


def _actor_floor(resource: str, submitted: Record, current: Decimal) -> Decimal | None:
    key = "actor.num_cpus" if resource == "cpu" else "actor.memory"
    field = submitted.get(key, {})
    replicas = submitted.get("worker.min_replicas", {}).get("normalized")
    actors = submitted.get("actor.num_actors", {}).get("normalized")
    if not replicas or not actors:
        return None
    if resource == "memory" and field.get("status") == "no_reservation":
        return Decimal(0)
    actor = quantity(field.get("value"), resource)
    if actor is None:
        return None
    per_worker = (actors + replicas - 1) // replicas
    return actor * max(1, min(per_worker, int(current // actor)))


def _capacity_problem(resource: str, current: Decimal, cluster: Record) -> str:
    key = "cores" if resource == "cpu" else "total"
    capacity = cluster.get(key, {})
    if not capacity or cluster.get("missing_worker_counts", {}).get(key):
        return "缺少完整的 Worker 容量记录"
    if any(quantity(capacity.get(k), resource) != current for k in ("min", "max")):
        return "提交值与观测容量不一致或运行期间规格变化，请核对实际生效的资源限制"
    return ""


def _shrink_problem(
    resource: str, target: Decimal, current: Decimal, submitted: Record, cluster: Record
) -> str:
    peak = cluster.get("cpu" if resource == "cpu" else "used", {}).get("max")
    if peak is None:
        return "缺少同一任务的使用峰值"
    required = current * Decimal(str(peak)) / 100 if resource == "cpu" else Decimal(str(peak))
    if target <= required:
        return "试调值未给观测峰值留出余量"
    floor = _actor_floor(resource, submitted, current)
    if floor is None:
        return "无法核实 Actor 请求、并发数量或 Worker 副本数，请核对提交及实际运行参数"
    if target < floor:
        return "试调值无法保持原有 Actor 调度容量，请先核对单 Actor 请求和并发数"
    return ""


def _ceiling(resource: str, limits: Record) -> Decimal:
    if resource == "cpu":
        return Decimal(limits.get("max_worker_cpu_millis", 0)) / 1000
    return Decimal(limits.get("max_worker_memory_mib", 0)) * 1024**2


def _growth_problem(resource: str, target: Decimal, current: Decimal, cluster: Record) -> str:
    limits = cluster.get("limits", {})
    if target > current * MAX_GROWTH:
        return "单次扩容建议超过 50% 上限，请分步验证"
    ceiling = _ceiling(resource, limits)
    if ceiling and target > ceiling:
        return "超出部署配置的单 Worker 容量上限"
    cpu = resource == "cpu"
    metric = "cpu" if cpu else "memory_pct"
    event = "high_cpu" if cpu else "pressure"
    threshold = limits.get("high_cpu" if cpu else "memory_pressure", 90)
    seconds = limits.get("high_seconds", Limits().high_seconds)
    duration = cluster.get("longest_pressure_seconds", {}).get(event, 0)
    if cluster.get(metric, {}).get("max", 0) <= threshold or duration < seconds:
        return f"缺少单个 Worker 使用率超过 {threshold}% 且连续达到 {seconds} 秒的记录"
    return ""


def _target_problem(
    resource: str, target: Decimal, current: Decimal, submitted: Record, cluster: Record
) -> str:
    if target > current:
        return _growth_problem(resource, target, current, cluster)
    if target < current:
        return _shrink_problem(resource, target, current, submitted, cluster)
    return ""


def _observation(resource: str, cluster: Record) -> str:
    cpu = resource == "cpu"
    metric = cluster.get("cpu" if cpu else "memory_pct", {})
    if not isinstance(metric, dict) or not metric:
        return "缺少可核实的使用率记录"
    labels = {"mean": "平均", "p95": "P95", "p99": "P99", "max": "峰值"}
    facts = [f"{label} {metric[key]:.2f}%" for key, label in labels.items() if key in metric]
    event = "high_cpu" if cpu else "pressure"
    duration = cluster.get("longest_pressure_seconds", {}).get(event, 0)
    if duration:
        facts.append(f"最长连续高负载 {duration:g} 秒")
    return "使用率" + "，".join(facts)


def _hold(item: Record, label: str, reason: str) -> str:
    item.update(
        allocation_concern="证据不足",
        data_quality="insufficient",
        confidence="低",
        recommendation=f"{label} 暂不调整。{reason}。",
    )
    return item["recommendation"]


def _trial_note(resource: str, size: Decimal, current: Decimal, cluster: Record) -> str:
    if size == current:
        return "维持当前规格，负载变化后复核。"
    if size > current and not _ceiling(resource, cluster.get("limits", {})):
        return "未配置单 Worker 上限，先核对节点可调度容量和配额。同负载复测，无改善则回退。"
    return "同负载下复测耗时和资源峰值，若吞吐下降或资源压力加剧则回退。"


def render_advice(item: Record, submitted: Record, cluster: Record, action: str) -> str:
    """Only validated quantities and deterministic text reach the existing UI."""
    resource = item["resource"]
    item.update(observation=_observation(resource, cluster), confidence="中")
    key = f"worker.{resource}"
    field = submitted.get(key, {})
    current = quantity(field.get("value"), resource)
    target = item.pop("target", None)
    if current is None:
        return _hold(item, key, "缺少可核实的原始提交参数，请核对任务参数快照")
    label = f"{field['path']}（提交值 {field['value']}）"
    reason = _capacity_problem(resource, current, cluster)
    if reason:
        return _hold(item, label, reason)
    if item["data_quality"] == "insufficient":
        return _hold(item, label, "当前监控证据不足，请补充同负载下的容量及使用记录")
    return _render_target(item, submitted, cluster, field, current, target, action)


def _render_target(
    item: Record,
    submitted: Record,
    cluster: Record,
    field: Record,
    current: Decimal,
    target: Any,
    action: str,
) -> str:
    resource = item["resource"]
    label = f"{field['path']}（提交值 {field['value']}）"
    direction = {"资源浪费": -1, "资源不足": 1, "配置合理": 0}[item["allocation_concern"]]
    target = field["value"] if not direction else target
    size = quantity(target, resource)
    if size is None or (size > current) - (size < current) != direction:
        return _hold(item, label, "未获得与调整方向一致的有效参数值")
    if direction and resource == "memory" and not str(target).strip().endswith(("Mi", "Gi")):
        return _hold(item, label, "内存调整目标必须使用 Mi 或 Gi")
    reason = _target_problem(resource, size, current, submitted, cluster)
    if reason:
        return _hold(item, label, reason)
    headline = f"{field['path']} {action}：{field['value']} → {str(target).strip()}"
    item["recommendation"] = f"{headline}。{_trial_note(resource, size, current, cluster)}"
    return headline
