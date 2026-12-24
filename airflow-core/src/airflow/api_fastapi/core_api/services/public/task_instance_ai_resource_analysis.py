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

import hashlib
import json
from collections import OrderedDict
from threading import Lock
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import joinedload

from airflow.api_fastapi.core_api.services.public.ray_resource_parameters import read_submission
from airflow.api_fastapi.core_api.services.public.ray_resource_query import (
    aggregate,
    source_range,
    thresholds,
)
from airflow.api_fastapi.core_api.services.public.ray_resource_report import (
    SCHEMA_VERSION,
    ResourceBudgetError,
    encoded,
    input_budget,
    report,
    request_cost,
)
from airflow.api_fastapi.core_api.services.public.ray_resource_sizing import render_advice
from airflow.api_fastapi.core_api.services.public.task_instance_ai_diagnosis import (
    AIDiagnosisDisabledError,
    _call_llm_proxy,
    _load_json_object,
    is_ai_diagnosis_enabled,
)
from airflow.models import DagRun
from airflow.models.ray_dashboard import get_ray_dashboard_task_instance
from airflow.models.task_instance_ai_resource_analysis import (
    TaskInstanceAIResourceAnalysis,
    get_task_instance_ai_resource_analysis,
)
from airflow.models.taskinstance import TaskInstance
from airflow.models.taskinstancehistory import TaskInstanceHistory
from airflow.utils.state import TaskInstanceState

RAY_RESOURCE_ANALYSIS_SYSTEM_PROMPT = (
    "唯一目标是判断用户的单 Worker 资源参数是否有调整空间，识别资源浪费和资源不足，给出可验证的调参建议。"
    "分别判断 worker.cpu（核）和 worker.memory（GiB），两项都要回答。只用所给证据，不分析失败原因。"
    "summary 简述调参结论。只保留影响决策的监控事实。"
    "严格返回 JSON，格式为"
    '{"summary":"调参结论","items":[{"scope":"cluster","resource":"cpu","observation":"关键数据和理由",'
    '"allocation_concern":"证据不足","evidence_ids":[],"target":null,"recommendation":"缺失依据和下一步核对项",'
    '"confidence":"低","data_quality":"insufficient"}]}'
    "每项 resource 只能为 cpu 或 memory，scope 为 cluster。"
    "allocation_concern 只能为资源浪费、资源不足、配置合理、证据不足之一。"
    "前三者 data_quality 为 complete，evidence_ids 必须引用同范围含容量及用量的证据 ID，可附其他证据。"
    "证据不足用 insufficient，说明缺什么和如何补证，禁止数值建议。CPU 必须有 paired_cpu_samples>0，内存必须有 memory_pct，否则写证据不足。无证据时 evidence_ids 为 []。"
    "调高或调低时 target 必须为具体单 Worker 目标字符串，CPU 用核或 m，内存用 Gi 或 Mi，维持或证据不足填 null。只提建议。"
)

_SIZING_ACTIONS = {
    "资源浪费": "建议调低",
    "资源不足": "建议调高",
    "配置合理": "建议维持",
    "证据不足": "暂不调整",
}
_PARAMETERS = {"cpu", "memory"}


class AIResourceAnalysisTaskNotFoundError(Exception):
    """Raised when the requested task attempt does not exist."""


class AIResourceAnalysisInvalidTaskStateError(Exception):
    """Raised when a task attempt has not reached a supported terminal state."""


class AIResourceAnalysisUnavailableError(Exception):
    """Raised when a task attempt has no suitable Ray data for analysis."""


class AIResourceAnalysisResponseError(Exception):
    """Raised when the LLM response does not have the resource-analysis schema."""


def analyze_task_instance_resources(
    *,
    dag_id: str,
    run_id: str,
    task_id: str,
    map_index: int,
    try_number: int,
    session,
) -> tuple[TaskInstanceAIResourceAnalysis, bool]:
    """Return a cached or newly generated Ray resource analysis for a terminal task attempt."""
    if not is_ai_diagnosis_enabled():
        raise AIDiagnosisDisabledError("AI diagnosis is disabled")
    attempt: dict[str, Any] = dict(
        dag_id=dag_id, run_id=run_id, task_id=task_id, map_index=map_index, try_number=try_number
    )
    ti = _get_task_instance_attempt(**attempt, session=session)
    if ti is None:
        raise AIResourceAnalysisTaskNotFoundError("Task instance attempt not found")
    if ti.state not in {TaskInstanceState.FAILED, TaskInstanceState.SUCCESS}:
        raise AIResourceAnalysisInvalidTaskStateError(
            "AI Ray resource analysis is only available for successful or failed task instances"
        )
    dashboard = get_ray_dashboard_task_instance(**attempt, session=session)
    if dashboard is None:
        raise AIResourceAnalysisUnavailableError("Ray Dashboard data is not available for this task instance")
    payload = build_ray_resource_analysis_payload(dashboard_id=dashboard.id, session=session)
    return _analyze_payload(payload, attempt, str(ti.state), session=session)


def _analyze_payload(payload: dict[str, Any], attempt: dict[str, Any], state: str, *, session):
    key = dict(
        **attempt,
        analysis_schema_version=SCHEMA_VERSION,
        ray_payload_sha256=hashlib.sha256(encoded(payload).encode()).hexdigest(),
    )
    cached = get_task_instance_ai_resource_analysis(**key, session=session)
    if cached is not None:
        return cached, True
    messages = _messages(payload)
    if request_cost(messages) > input_budget():
        raise AIResourceAnalysisResponseError("Ray resource analysis exceeds the model input budget")
    response = _call_llm_proxy(messages=messages)
    _, items = _parse_resource_analysis_content(
        response.get("content"), valid_evidence_ids={item["id"] for item in payload["evidence"]}
    )
    summary = _apply_sizing_actions(items, payload["evidence"], payload["submitted"])
    analysis = TaskInstanceAIResourceAnalysis(
        **key,
        state=state,
        llm_request_id=response.get("request_id"),
        provider=response.get("provider"),
        model=response.get("model"),
        summary=summary,
        analysis_items=items,
    )
    return _persist_analysis(analysis, key, session=session)


def _supports_sizing(item: dict[str, Any], row: dict[str, Any]) -> bool:
    if row["id"] not in item["evidence_ids"]:
        return False
    if row.get("scope") != "cluster":
        return False
    required = (
        ("cpu", "cores", "paired_cpu_samples")
        if item["resource"] == "cpu"
        else ("used", "total", "memory_pct")
    )
    return all(row.get(key) for key in required)


def _apply_sizing_actions(
    items: list[dict[str, Any]], evidence: list[dict[str, Any]], submitted: dict[str, Any]
) -> str:
    cluster = next((row for row in evidence if row.get("scope") == "cluster"), {})
    headlines = []
    if {item["resource"] for item in items} != _PARAMETERS or len(items) != 2:
        raise AIResourceAnalysisResponseError("Sizing advice must address both CPU and memory")
    for item in items:
        if item["scope"] != "cluster":
            raise AIResourceAnalysisResponseError("Worker sizing requires cluster scope")
        concern = item["allocation_concern"]
        if concern not in _SIZING_ACTIONS:
            raise AIResourceAnalysisResponseError("Unknown resource allocation concern")
        if (concern == "证据不足") != (item["data_quality"] == "insufficient"):
            raise AIResourceAnalysisResponseError("Sizing decision conflicts with evidence quality")
        if concern != "证据不足" and not any(_supports_sizing(item, row) for row in evidence):
            raise AIResourceAnalysisResponseError(
                "Sizing advice lacks usage and capacity evidence for its scope"
            )
        headlines.append(render_advice(item, submitted, cluster, _SIZING_ACTIONS[concern]))
    return "；".join(dict.fromkeys(headlines))


def _persist_analysis(analysis: TaskInstanceAIResourceAnalysis, key: dict[str, Any], *, session):
    session.add(analysis)
    try:
        session.flush()
    except IntegrityError:
        session.rollback()
        cached = get_task_instance_ai_resource_analysis(**key, session=session)
        if cached is not None:
            return cached, True
        raise
    return analysis, False


def _messages(payload: dict[str, Any]) -> list[dict[str, str]]:
    return [
        {"role": "system", "content": RAY_RESOURCE_ANALYSIS_SYSTEM_PROMPT},
        {"role": "user", "content": _build_resource_analysis_prompt(payload)},
    ]


# Cache only bounded serialized summaries. The ingest path appends immutable samples.
_reports: OrderedDict[tuple, str] = OrderedDict()
_report_lock = Lock()


def build_ray_resource_analysis_payload(*, dashboard_id, session) -> dict[str, Any]:
    """Summarize every worker sample for the attempt, reusing unchanged reports."""
    submitted = read_submission(dashboard_id=dashboard_id, session=session)
    source = source_range(dashboard_id=dashboard_id, session=session)
    limits, budget = thresholds(), input_budget()
    key = (dashboard_id, tuple(source), limits, budget, SCHEMA_VERSION, encoded(submitted))
    with _report_lock:
        cached = _reports.get(key)
    if cached is not None:
        return json.loads(cached)
    stats = aggregate(dashboard_id=dashboard_id, source=source, limits=limits, session=session)
    try:
        payload = report(stats, source[2], budget, _messages, submitted=submitted)
    except ResourceBudgetError as error:
        raise AIResourceAnalysisResponseError(str(error)) from error
    with _report_lock:
        _reports[key] = encoded(payload)
        if len(_reports) > 16:
            _reports.popitem(last=False)
    return payload


def _get_task_instance_attempt(
    *, dag_id: str, run_id: str, task_id: str, map_index: int, try_number: int, session
) -> TaskInstance | TaskInstanceHistory | None:
    ti = session.scalar(
        select(TaskInstance)
        .where(
            TaskInstance.dag_id == dag_id,
            TaskInstance.run_id == run_id,
            TaskInstance.task_id == task_id,
            TaskInstance.map_index == map_index,
            TaskInstance.try_number == try_number,
        )
        .join(TaskInstance.dag_run)
        .options(joinedload(TaskInstance.dag_run).options(joinedload(DagRun.dag_model)))
    )
    if ti is not None:
        return ti
    return session.scalar(
        select(TaskInstanceHistory)
        .where(
            TaskInstanceHistory.dag_id == dag_id,
            TaskInstanceHistory.run_id == run_id,
            TaskInstanceHistory.task_id == task_id,
            TaskInstanceHistory.map_index == map_index,
            TaskInstanceHistory.try_number == try_number,
        )
        .options(joinedload(TaskInstanceHistory.dag_run))
    )


def _build_resource_analysis_prompt(payload: dict[str, Any]) -> str:
    prompt = [
        "结合全程低负载占比、P95/P99、峰值和持续压力判断余量。不能仅凭低均值判浪费或瞬时峰值判不足。",
        "区分局部热点和普遍不足，不能从个别 worker 推断全局扩缩容。数据缺失或规格变化时说明限制。",
        "submitted 是本实例原始提交参数，path 为原字段，value 为原值，normalized 按核、字节或个数换算。",
        "对照提交值与观测 cores/total。缺少提交值、容量不同或动态变化则标证据不足，不得用观测值代填。",
        "仅在对应 longest_pressure_seconds 达到 high_seconds 时建议扩容，增幅不超过 50%，遵守非零单 Worker 上限。",
        "缩容须高于实测峰值。副本数、Actor 数或请求不明时不缩容，no_reservation 表示确认未指定内存预留。",
        "保留单 Actor 请求和最小副本下已能承载的 Actor 并发。仅为 worker.cpu 和 worker.memory 各给一项全局建议。",
        "cpu、memory_pct 为百分比，cores 为核数，used/total/available 为字节；内存比例仅配对同一时刻。",
        "cluster 汇总单 worker 观测，非集群总量；mean 为样本均值，p95/p99 为近似分位数，峰值为实测。",
        "cpu_below20_pct 按连续采样间隔加权，排除 gap。窗口从监控起点按 index 和 bins 计，空窗表示缺测。",
        "负载差异仅比较连续重叠时段内各 worker 的时间加权 CPU 均值。内存增长要求连续四窗且每窗覆盖至少 80%。",
        "event_count_seconds 为次数和累计秒数，跨 worker 可重叠；趋势和均值差仅为线索，不能证明泄漏。",
        "worker 明细中 cores/total 数组为最小和最大值，cpu/used/memory_pct 数组依次为样本数、均值、P95、P99、峰值。",
        "worker 明细和事件为选例，不能据此推断所有 worker。规格分组按各 worker 峰值，注意动态变化。",
    ]
    prompt.extend(
        [
            "",
            "规范化 Ray 资源载荷:",
            "```json",
            encoded(payload),
            "```",
        ]
    )
    return "\n".join(prompt)


def _parse_resource_analysis_content(
    content: Any, *, valid_evidence_ids: set[str] | None = None
) -> tuple[str, list[dict[str, Any]]]:
    if not isinstance(content, str) or not content.strip():
        raise AIResourceAnalysisResponseError("LLM did not return Ray resource analysis content")
    parsed = _load_json_object(content)
    if (
        parsed is None
        or not isinstance(parsed.get("summary"), str)
        or not isinstance(parsed.get("items"), list)
    ):
        raise AIResourceAnalysisResponseError("LLM returned an invalid Ray resource analysis response")
    if not parsed["summary"].strip() or not all(isinstance(item, dict) for item in parsed["items"]):
        raise AIResourceAnalysisResponseError("LLM returned incomplete Ray resource analysis content")
    items = []
    for index, item in enumerate(parsed["items"], start=1):
        try:
            items.append(_normalize_resource_item(item, valid_evidence_ids=valid_evidence_ids))
        except AIResourceAnalysisResponseError as error:
            raise AIResourceAnalysisResponseError(
                f"LLM returned an invalid Ray resource analysis item {index}: {error}"
            ) from error
    return parsed["summary"].strip(), items


def _normalize_resource_item(item: dict[str, Any], *, valid_evidence_ids: set[str] | None) -> dict[str, Any]:
    fields = {}
    for name in (
        "scope",
        "resource",
        "observation",
        "allocation_concern",
        "recommendation",
        "confidence",
        "data_quality",
    ):
        value = item.get(name)
        if not isinstance(value, str) or not value.strip():
            raise AIResourceAnalysisResponseError(f"{name} must be a non-empty string")
        fields[name] = value.strip()
    fields["resource"] = fields["resource"].lower()
    fields["data_quality"] = fields["data_quality"].lower()
    if fields["resource"] not in {"cpu", "memory"}:
        raise AIResourceAnalysisResponseError("resource must be cpu or memory")
    if fields["data_quality"] not in {"complete", "insufficient"}:
        raise AIResourceAnalysisResponseError("data_quality must be complete or insufficient")
    evidence_ids = _validate_evidence(item.get("evidence_ids"), fields["data_quality"], valid_evidence_ids)
    result: dict[str, Any] = {**fields, "evidence_ids": evidence_ids}
    if "target" in item:
        result["target"] = item["target"]
    return result


def _validate_evidence(evidence_ids: Any, quality: str, valid_evidence_ids: set[str] | None) -> list[str]:
    if not isinstance(evidence_ids, list) or not all(
        isinstance(value, str) and value.strip() for value in evidence_ids
    ):
        raise AIResourceAnalysisResponseError("evidence_ids must be an array of non-empty strings")
    evidence_ids = [value.strip() for value in evidence_ids]
    if not evidence_ids and quality != "insufficient":
        raise AIResourceAnalysisResponseError("evidence_ids must not be empty for complete findings")
    if valid_evidence_ids is not None and not set(evidence_ids).issubset(valid_evidence_ids):
        raise AIResourceAnalysisResponseError("evidence_ids must reference only supplied evidence")
    return evidence_ids
