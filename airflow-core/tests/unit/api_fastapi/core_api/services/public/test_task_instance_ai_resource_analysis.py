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

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy.orm import Session

from airflow.api_fastapi.core_api.services.public import task_instance_ai_resource_analysis as service
from airflow.api_fastapi.core_api.services.public.task_instance_ai_resource_analysis import (
    AIResourceAnalysisResponseError,
    _build_resource_analysis_prompt,
    _parse_resource_analysis_content,
)
from airflow.utils.state import TaskInstanceState


def test_resource_analysis_prompt_contains_only_resource_payload():
    prompt = _build_resource_analysis_prompt({"evidence": [{"id": "e-1"}], "schema_version": "2"})

    assert "规范化 Ray 资源载荷" in prompt
    assert "e-1" in prompt
    assert "失败任务日志摘录" not in prompt


def _stub_attempt(monkeypatch, state):
    payload = {
        "submitted": {"worker.cpu": _submission()["worker.cpu"]},
        "evidence": [
            {
                "id": "e-1",
                "scope": "cluster",
                "paired_cpu_samples": 10,
                "cpu": {"n": 10, "mean": 25, "p95": 30, "p99": 40, "max": 45},
                "cores": {"min": 8, "max": 8},
            }
        ],
        "schema_version": service.SCHEMA_VERSION,
    }
    monkeypatch.setattr(service, "is_ai_diagnosis_enabled", lambda: True)
    monkeypatch.setattr(service, "_get_task_instance_attempt", lambda **_: SimpleNamespace(state=state))
    monkeypatch.setattr(
        service, "get_ray_dashboard_task_instance", lambda **_: SimpleNamespace(id="dashboard")
    )
    monkeypatch.setattr(service, "build_ray_resource_analysis_payload", lambda **_: payload)


def _sizing_proxy():
    return Mock(
        spec=service._call_llm_proxy,
        return_value={
            "content": (
                '{"summary":"capacity is sufficient","items":[{"scope":"cluster","resource":"cpu",'
                '"observation":"25% utilization","allocation_concern":"配置合理","evidence_ids":["e-1"],'
                '"recommendation":"Keep the current configuration.","confidence":"high",'
                '"data_quality":"complete"},{"scope":"cluster","resource":"memory","observation":"missing",'
                '"allocation_concern":"证据不足","evidence_ids":[],"recommendation":"Check memory metrics.",'
                '"confidence":"low","data_quality":"insufficient"}]}'
            )
        },
    )


@pytest.mark.parametrize("state", [TaskInstanceState.SUCCESS, TaskInstanceState.FAILED])
def test_resource_analysis_uses_only_metrics_and_persists_result(monkeypatch, state):
    session = Mock(spec=Session)
    _stub_attempt(monkeypatch, state)
    monkeypatch.setattr(service, "get_task_instance_ai_resource_analysis", lambda **_: None)
    proxy = _sizing_proxy()
    monkeypatch.setattr(service, "_call_llm_proxy", proxy)

    analysis, cached = service.analyze_task_instance_resources(
        dag_id="dag", run_id="run", task_id="task", map_index=-1, try_number=1, session=session
    )

    assert cached is False
    assert analysis.analysis_schema_version == "7"
    assert analysis.analysis_items[0]["recommendation"].startswith("resources.worker.cpu 建议维持")
    assert analysis.analysis_items[1]["recommendation"].endswith("请核对任务参数快照。")
    assert "8 → 8" in analysis.summary
    assert "失败任务日志摘录" not in proxy.call_args.kwargs["messages"][1]["content"]
    session.add.assert_called_once_with(analysis)


def test_resource_analysis_cache_hit_skips_proxy(monkeypatch):
    cached_analysis = SimpleNamespace(summary="cached")
    _stub_attempt(monkeypatch, TaskInstanceState.SUCCESS)
    monkeypatch.setattr(service, "get_task_instance_ai_resource_analysis", lambda **_: cached_analysis)
    proxy = Mock(spec=service._call_llm_proxy)
    monkeypatch.setattr(service, "_call_llm_proxy", proxy)

    analysis, cached = service.analyze_task_instance_resources(
        dag_id="dag", run_id="run", task_id="task", map_index=-1, try_number=1, session=Mock(spec=Session)
    )

    assert analysis is cached_analysis
    assert cached is True
    proxy.assert_not_called()


def test_resource_analysis_parser_normalizes_structured_items():
    summary, items = _parse_resource_analysis_content(
        '{"summary":"worker memory is idle", "items":[{"scope":"worker-1", "resource":"memory", '
        '"observation":"low use", "allocation_concern":"overprovisioned", "evidence_ids":["e-1"], '
        '"recommendation":"reduce memory", "confidence":"high", "data_quality":"complete"}]}'
    )

    assert summary == "worker memory is idle"
    assert items[0]["evidence_ids"] == ["e-1"]
    assert items[0]["resource"] == "memory"


def test_resource_analysis_parser_allows_explicit_insufficient_evidence():
    summary, items = _parse_resource_analysis_content(
        '{"summary":"not enough samples", "items":[{"scope":"worker-1", "resource":"cpu", '
        '"observation":"only one sample", "allocation_concern":"unknown", "evidence_ids":["e-1"], '
        '"recommendation":"No sizing recommendation is justified.", "confidence":"low", '
        '"data_quality":"insufficient"}]}'
    )

    assert summary == "not enough samples"
    assert items[0]["data_quality"] == "insufficient"


@pytest.mark.parametrize("valid_evidence_ids", [set(), {"e-1"}])
def test_resource_analysis_parser_allows_insufficient_data_without_evidence(valid_evidence_ids):
    _, items = _parse_resource_analysis_content(
        json.dumps(
            {
                "summary": "No usable CPU metrics",
                "items": [
                    {
                        "scope": "cluster",
                        "resource": "cpu",
                        "observation": "CPU metrics are unavailable",
                        "allocation_concern": "Cannot assess allocation",
                        "recommendation": "Collect CPU metrics before recommending a configuration",
                        "confidence": "low",
                        "data_quality": "insufficient",
                        "evidence_ids": [],
                    }
                ],
            }
        ),
        valid_evidence_ids=valid_evidence_ids,
    )

    assert items[0]["evidence_ids"] == []
    assert items[0]["data_quality"] == "insufficient"


def test_resource_analysis_parser_normalizes_whitespace_and_enum_case():
    summary, items = _parse_resource_analysis_content(
        '{"summary":" analysis ", "items":[{"scope":" worker-1 ", "resource":" CPU ", '
        '"observation":" observed ", "allocation_concern":" none ", "evidence_ids":[" e-1 "], '
        '"recommendation":" keep configuration ", "confidence":" high ", "data_quality":" COMPLETE "}]}',
        valid_evidence_ids={"e-1"},
    )

    assert summary == "analysis"
    assert items == [
        {
            "scope": "worker-1",
            "resource": "cpu",
            "observation": "observed",
            "allocation_concern": "none",
            "evidence_ids": ["e-1"],
            "recommendation": "keep configuration",
            "confidence": "high",
            "data_quality": "complete",
        }
    ]


@pytest.mark.parametrize(
    ("overrides", "invalid_field"),
    [
        ({"resource": "cpu|memory"}, "resource"),
        ({"data_quality": "unknown"}, "data_quality"),
        ({"scope": None}, "scope"),
        ({"recommendation": " "}, "recommendation"),
        ({"confidence": 1}, "confidence"),
        ({"evidence_ids": []}, "evidence_ids"),
        ({"evidence_ids": None}, "evidence_ids"),
        ({"evidence_ids": "e-1"}, "evidence_ids"),
        ({"evidence_ids": [1]}, "evidence_ids"),
        ({"evidence_ids": [" "]}, "evidence_ids"),
        ({"evidence_ids": ["e-2"], "data_quality": "insufficient"}, "evidence_ids"),
    ],
)
def test_resource_analysis_parser_identifies_invalid_item_fields(overrides, invalid_field):
    item = {
        "scope": "worker-1",
        "resource": "cpu",
        "observation": "observed",
        "allocation_concern": "none",
        "recommendation": "keep configuration",
        "confidence": "high",
        "data_quality": "complete",
        "evidence_ids": ["e-1"],
    }
    item.update(overrides)

    with pytest.raises(AIResourceAnalysisResponseError, match=rf"item 1: {invalid_field}\b"):
        _parse_resource_analysis_content(
            json.dumps({"summary": "analysis", "items": [item]}), valid_evidence_ids={"e-1"}
        )


@pytest.mark.parametrize(
    "content",
    [
        '{"summary":"analysis", "items":[{"scope":"worker-1", "resource":"gpu", '
        '"observation":"observed", "allocation_concern":"unknown", "evidence_ids":["e-1"], '
        '"recommendation":"none", "confidence":"low", "data_quality":"complete"}]}',
        '{"summary":"analysis", "items":[{"scope":"worker-1", "resource":"cpu", '
        '"observation":"observed", "allocation_concern":"unknown", "evidence_ids":["e-2"], '
        '"recommendation":"none", "confidence":"low", "data_quality":"complete"}]}',
    ],
)
def test_resource_analysis_parser_rejects_unsupported_resource_or_unknown_evidence(content):
    with pytest.raises(AIResourceAnalysisResponseError):
        _parse_resource_analysis_content(content, valid_evidence_ids={"e-1"})


@pytest.mark.parametrize("content", ["plain text", '{"summary":"missing items"}', ""])
def test_resource_analysis_parser_rejects_unstructured_content(content):
    with pytest.raises(AIResourceAnalysisResponseError):
        _parse_resource_analysis_content(content)


def _submission():
    return {
        "worker.cpu": {"path": "resources.worker.cpu", "value": "8"},
        "actor.num_cpus": {"value": "1"},
        "actor.num_actors": {"normalized": 4},
        "worker.min_replicas": {"normalized": 1},
        "worker.memory": {"path": "resources.worker.memory", "value": "100Mi"},
    }


def _sizing_item(resource, concern):
    return dict(
        resource=resource,
        scope="cluster",
        allocation_concern=concern,
        target="6" if resource == "cpu" else "128Mi",
        evidence_ids=["e-1"],
        data_quality="complete",
        recommendation="同负载下复测",
    )


def test_sizing_actions_distinguish_waste_from_pressure():
    items = [_sizing_item("cpu", "资源浪费"), _sizing_item("memory", "资源不足")]
    row = dict(
        id="e-1",
        scope="cluster",
        paired_cpu_samples=12,
        cpu={"mean": 10, "max": 50},
        cores={"min": 8, "max": 8},
        used={"max": 99},
        total={"min": 100 * 1024**2, "max": 100 * 1024**2},
        memory_pct={"mean": 99, "max": 100},
        longest_pressure_seconds={"pressure": 600},
    )
    service._apply_sizing_actions(items, [row], _submission())
    assert items[0]["recommendation"].startswith("resources.worker.cpu 建议调低：8 → 6。")
    assert items[1]["recommendation"].startswith("resources.worker.memory 建议调高：100Mi → 128Mi。")


@pytest.mark.parametrize(
    "overrides", [{"scope": "other"}, {"paired_cpu_samples": 0}, {"id": "e-2"}, {"memory_pct": {}}]
)
def test_sizing_rejects_unrelated_or_unpaired_evidence(overrides):
    items = [_sizing_item("cpu", "资源浪费"), _sizing_item("memory", "资源不足")]
    row = dict(
        id="e-1",
        scope="cluster",
        paired_cpu_samples=12,
        cpu={"mean": 10, "max": 50},
        cores={"min": 8, "max": 8},
        used={"max": 99},
        total={"min": 100 * 1024**2, "max": 100 * 1024**2},
        memory_pct={"mean": 99, "max": 100},
        longest_pressure_seconds={"pressure": 600},
    )
    with pytest.raises(AIResourceAnalysisResponseError, match="capacity evidence"):
        service._apply_sizing_actions(items, [{**row, **overrides}], _submission())


def test_sizing_requires_both_dimensions_and_consistent_quality():
    items = [_sizing_item("cpu", "配置合理")]
    with pytest.raises(AIResourceAnalysisResponseError, match="both CPU and memory"):
        service._apply_sizing_actions(items, [], {})
    items.insert(0, _sizing_item("memory", "证据不足"))
    with pytest.raises(AIResourceAnalysisResponseError, match="quality"):
        service._apply_sizing_actions(items, [], {})
