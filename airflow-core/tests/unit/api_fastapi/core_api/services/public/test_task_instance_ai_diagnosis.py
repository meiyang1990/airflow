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

import httpx
import pytest
from sqlalchemy.orm import Session

from airflow.api_fastapi.core_api.services.public import task_instance_ai_diagnosis as diagnosis_service
from airflow.api_fastapi.core_api.services.public.task_instance_ai_diagnosis import (
    AI_DIAGNOSIS_SYSTEM_PROMPT,
    AIDiagnosisLLMProxyError,
    _call_llm_proxy,
    _parse_model_content,
    _read_audit_log_lines,
    diagnose_task_instance,
    extract_diagnosis_log_excerpt,
)
from airflow.models.log import Log
from airflow.models.task_instance_ai_diagnosis import TaskInstanceAIDiagnosis
from airflow.models.taskinstance import TaskInstance
from airflow.utils import timezone
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.config import conf_vars


@pytest.mark.db_test
@pytest.mark.parametrize("map_index", [-1, 0, 3])
def test_read_audit_log_lines_scopes_events_to_task_attempt(session, map_index):
    identity = {
        "dag_id": "audit_diagnosis",
        "run_id": "run",
        "task_id": "task",
        "map_index": map_index,
        "try_number": 2,
    }
    timestamp = timezone.datetime(2026, 1, 1)
    for event, overrides in [
        ("failed", {}),
        ("manual_action", {"try_number": None}),
        ("other_dag", {"dag_id": "other"}),
        ("other_run", {"run_id": "other"}),
        ("other_task", {"task_id": "other"}),
        ("other_map", {"map_index": map_index + 1}),
        ("other_attempt", {"try_number": 1}),
    ]:
        entry = Log(event=event, owner="operator", extra="操作详情", **(identity | overrides))
        entry.dttm = timestamp
        session.add(entry)
    session.flush()

    entries = [json.loads(line) for line in _read_audit_log_lines(**identity, session=session)]

    assert [entry["event"] for entry in entries] == ["failed", "manual_action"]
    assert entries[0]["owner"] == "operator"
    assert entries[0]["extra"] == "操作详情"
    assert entries[0]["try_number"] == 2
    assert entries[0]["dttm"] == timestamp.isoformat()
    assert entries[1]["try_number"] is None


@pytest.mark.db_test
@pytest.mark.parametrize("map_index", [-1, 3])
def test_audit_includes_dag_run_state_change_during_attempt(session, map_index):
    run = {"dag_id": "run_audit", "run_id": "run"}
    task = {"task_id": "task", "map_index": map_index, "try_number": 2}
    extra = json.dumps({"state": "failed", "method": "PATCH"})
    for minute, overrides in [
        (0, {}),
        (2, {"dag_id": "other"}),
        (2, {"run_id": "other"}),
        (3, {}),
        (5, {}),
    ]:
        entry = Log(event="patch_dag_run", owner="operator", extra=extra, **(run | overrides))
        entry.dttm = timezone.datetime(2026, 12, 2, 5, minute)
        session.add(entry)
    running = Log(event="running", **run, **task)
    running.dttm = timezone.datetime(2026, 12, 2, 5, 1)
    session.add(running)
    session.flush()

    lines = _read_audit_log_lines(
        **run,
        **task,
        start_date=running.dttm,
        end_date=timezone.datetime(2026, 12, 2, 5, 4),
        session=session,
    )
    task_event, run_event = map(json.loads, lines)
    assert task_event["scope"] == "task_instance"
    assert run_event["scope"] == "dag_run"
    assert run_event["event"] == "patch_dag_run"
    assert run_event["owner"] == "operator"
    assert run_event["extra"] == extra
    assert run_event["dttm"] == timezone.datetime(2026, 12, 2, 5, 3).isoformat()


@pytest.mark.db_test
@pytest.mark.parametrize("map_index", [-1, 0, 3])
def test_read_audit_logs_includes_manual_state_change_from_extra(session, map_index):
    identity = {"dag_id": "manual_kill", "run_id": "run", "task_id": "task"}
    for extra, minute in [
        ({"map_index": str(map_index), "new_state": "failed"}, 2),
        ({"map_index": map_index, "new_state": "failed"}, 3),
        ({"map_index": str(map_index + 1), "new_state": "failed"}, 2),
        ({"map_index": str(map_index), "new_state": "failed"}, 0),
        ({"map_index": str(map_index), "new_state": "failed"}, 5),
        ({"map_index": None, "new_state": "failed"}, 2),
        ([], 2),
    ]:
        entry = Log(event="patch_task_instance", owner="storm", extra=json.dumps(extra), **identity)
        entry.dttm = timezone.datetime(2026, 12, 2, 5, minute)
        session.add(entry)
    session.flush()

    entries = [
        json.loads(line)
        for line in _read_audit_log_lines(
            **identity,
            map_index=map_index,
            try_number=2,
            start_date=timezone.datetime(2026, 12, 2, 5, 1),
            end_date=timezone.datetime(2026, 12, 2, 5, 4),
            session=session,
        )
    ]

    assert len(entries) == 2
    assert all(entry["event"] == "patch_task_instance" and entry["owner"] == "storm" for entry in entries)


@pytest.mark.db_test
@pytest.mark.parametrize("map_index", [-1, 0, 3])
def test_patch_without_index_targets_all_instances_of_same_task_in_window(session, map_index):
    identity = {"dag_id": "task_wide_patch", "run_id": "run", "task_id": "task"}
    for minute, event, task_id, extra in [
        (0, "patch_task_instance", "task", '{"new_state":"failed"}'),
        (1, "patch_task_instance", "other", '{"new_state":"failed"}'),
        (1, "unrelated", "task", "{}"),
        (1, "patch_task_instance", "task", "invalid"),
        (1, "patch_task_instance", "task", '{"new_state":"failed"}'),
        (3, "patch_task_instance", "task", '{"new_state":"failed"}'),
    ]:
        entry = Log(event=event, extra=extra, **(identity | {"task_id": task_id}))
        entry.dttm = timezone.datetime(2026, 12, 2, 5, minute)
        session.add(entry)
    session.flush()

    (line,) = _read_audit_log_lines(
        **identity,
        map_index=map_index,
        try_number=2,
        start_date=timezone.datetime(2026, 12, 2, 5, 1),
        end_date=timezone.datetime(2026, 12, 2, 5, 2),
        session=session,
    )
    entry_data = json.loads(line)
    assert entry_data["scope"] == "task_instance"
    assert entry_data["event"] == "patch_task_instance"
    assert json.loads(entry_data["extra"]) == {"new_state": "failed"}


@pytest.mark.db_test
@pytest.mark.parametrize("newest_scope", ["dag_run", "task_instance"])
def test_run_and_task_audit_limits_are_independent(session, monkeypatch, newest_scope):
    monkeypatch.setattr(diagnosis_service, "MAX_AUDIT_LOG_ENTRIES", 2)
    monkeypatch.setattr(diagnosis_service, "MAX_DAG_RUN_AUDIT_LOG_ENTRIES", 1)
    run = {"dag_id": "independent_limits", "run_id": "run"}
    task = {"task_id": "task", "map_index": -1, "try_number": 1}
    for scope, fields in [("dag_run", {}), ("task_instance", task)]:
        for second in range(3):
            entry = Log(event=f"{scope}-{second}", **run, **fields)
            entry.dttm = timezone.datetime(2026, 12, 2, 5, int(scope == newest_scope), second)
            session.add(entry)
    session.flush()

    lines = _read_audit_log_lines(**run, **task, session=session)
    entries = [json.loads(line) for line in lines]
    assert sorted(e["event"] for e in entries) == ["dag_run-2", "task_instance-1", "task_instance-2"]
    assert entries == sorted(entries, key=lambda e: e["dttm"])


@pytest.mark.db_test
def test_read_audit_log_lines_keeps_recent_events_in_chronological_order(session, monkeypatch):
    monkeypatch.setattr(diagnosis_service, "MAX_AUDIT_LOG_ENTRIES", 2)
    identity = {
        "dag_id": "audit_diagnosis_limit",
        "run_id": "run",
        "task_id": "task",
        "map_index": -1,
        "try_number": 1,
    }
    for event, day in [("latest", 3), ("oldest", 1), ("middle", 2)]:
        entry = Log(event=event, **identity)
        entry.dttm = timezone.datetime(2026, 1, day)
        session.add(entry)
    session.flush()

    entries = [json.loads(line) for line in _read_audit_log_lines(**identity, session=session)]

    assert [entry["event"] for entry in entries] == ["middle", "latest"]


@pytest.mark.db_test
@pytest.mark.parametrize("noise", ["other_map", "later_attempt"])
def test_read_audit_log_limit_applies_after_attempt_filtering(session, monkeypatch, noise):
    monkeypatch.setattr(diagnosis_service, "MAX_AUDIT_LOG_ENTRIES", 2)
    identity = {"dag_id": f"audit_limit_{noise}", "run_id": "run", "task_id": "task"}
    for second in range(1, 4):
        entry = Log(event=f"match-{second}", extra='{"map_index":"0"}', **identity)
        entry.dttm = timezone.datetime(2026, 12, 2, 5, 0, second)
        session.add(entry)
    for index in range(3):
        entry = Log(
            event="unrelated",
            extra=json.dumps({"map_index": "1" if noise == "other_map" else "0"}),
            **identity,
        )
        entry.dttm = timezone.datetime(2026, 12, 2, 5, 0, (10 if noise == "other_map" else 40) + index)
        session.add(entry)
    session.flush()

    entries = [
        json.loads(line)
        for line in _read_audit_log_lines(
            **identity,
            map_index=0,
            try_number=2,
            start_date=timezone.datetime(2026, 12, 2, 5),
            end_date=timezone.datetime(2026, 12, 2, 5, 0, 30),
            session=session,
        )
    ]

    assert [entry["event"] for entry in entries] == ["match-2", "match-3"]


@pytest.mark.parametrize("audit_lines", [[], ['{"event": "failed", "extra": "worker terminated"}']])
@pytest.mark.parametrize("force_refresh", [False, True])
def test_diagnose_task_instance_sends_audit_logs_to_model(mocker, audit_lines, force_refresh):
    identity = {"dag_id": "dag", "run_id": "run", "task_id": "task", "map_index": -1, "try_number": 2}
    session = mocker.Mock(spec=Session)
    ti = mocker.Mock(spec=TaskInstance, state=TaskInstanceState.FAILED)
    mocker.patch.object(diagnosis_service, "is_ai_diagnosis_enabled", return_value=True)
    stored = (
        TaskInstanceAIDiagnosis(**identity, summary="old diagnosis", status="success")
        if force_refresh
        else None
    )
    mocker.patch.object(diagnosis_service, "get_task_instance_ai_diagnosis", return_value=stored)
    mocker.patch.object(diagnosis_service, "_get_task_instance_attempt", return_value=ti)
    mocker.patch.object(diagnosis_service, "_attach_task_to_ti", autospec=True)
    mocker.patch.object(diagnosis_service, "_read_log_lines", return_value=["task failed"])
    audit_reader = mocker.patch.object(
        diagnosis_service, "_read_audit_log_lines", autospec=True, return_value=audit_lines
    )
    proxy = mocker.patch.object(
        diagnosis_service,
        "_call_llm_proxy",
        autospec=True,
        return_value={"content": '{"summary": "failed", "items": []}'},
    )

    diagnosis, cached = diagnose_task_instance(
        **identity, dag_bag=None, session=session, force_refresh=force_refresh
    )

    assert not cached
    assert diagnosis.summary == "failed"
    if force_refresh:
        assert diagnosis is stored
    audit_reader.assert_called_once_with(
        **identity, start_date=ti.start_date, end_date=ti.end_date, session=session
    )
    prompt = proxy.call_args.kwargs["messages"][1]["content"]
    assert "task failed" in prompt
    assert "任务审计日志" in prompt
    assert "scope=dag_run" in prompt
    system_prompt = proxy.call_args.kwargs["messages"][0]["content"]
    assert "patch_dag_run" in system_prompt
    assert "patch_task_instance" in system_prompt
    assert "仅证明收到请求，不证明修改成功" in system_prompt
    assert "update_mask" in system_prompt
    assert "仅有 PATCH 请求和 Task killed" in system_prompt
    assert "明确标注为推测" in system_prompt
    assert "Airflow 元数据库 log 表" in prompt
    if audit_lines:
        assert audit_lines[0] in prompt
    else:
        assert "无匹配的审计日志" in prompt


@pytest.mark.parametrize("has_cached_diagnosis", [False, True])
@pytest.mark.parametrize(
    "response", [{}, {"content": None}, {"content": ""}, {"content": " \n "}, {"content": 1}]
)
def test_empty_diagnosis_response_does_not_change_storage(mocker, has_cached_diagnosis, response):
    identity = {"dag_id": "dag", "run_id": "run", "task_id": "task", "map_index": -1, "try_number": 2}
    session = mocker.Mock(spec=Session)
    ti = mocker.Mock(spec=TaskInstance, state=TaskInstanceState.FAILED)
    stored = (
        TaskInstanceAIDiagnosis(
            **identity,
            summary="Original diagnosis",
            diagnosis_items=[{"finding": "Original finding"}],
            raw_response="Original response",
            status="success",
        )
        if has_cached_diagnosis
        else None
    )
    original_values = (
        {column.name: getattr(stored, column.name) for column in stored.__table__.columns} if stored else None
    )
    mocker.patch.object(diagnosis_service, "is_ai_diagnosis_enabled", autospec=True, return_value=True)
    mocker.patch.object(
        diagnosis_service, "get_task_instance_ai_diagnosis", autospec=True, return_value=stored
    )
    mocker.patch.object(diagnosis_service, "_get_task_instance_attempt", autospec=True, return_value=ti)
    mocker.patch.object(diagnosis_service, "_attach_task_to_ti", autospec=True)
    mocker.patch.object(diagnosis_service, "_read_log_lines", autospec=True, return_value=["Task killed!"])
    mocker.patch.object(diagnosis_service, "_read_audit_log_lines", autospec=True, return_value=[])
    mocker.patch.object(diagnosis_service, "_call_llm_proxy", autospec=True, return_value=response)

    with pytest.raises(AIDiagnosisLLMProxyError, match="LLM did not return diagnosis content"):
        diagnose_task_instance(**identity, dag_bag=None, session=session, force_refresh=True)

    if stored is not None:
        assert {
            column.name: getattr(stored, column.name) for column in stored.__table__.columns
        } == original_values
    session.add.assert_not_called()
    session.flush.assert_not_called()


def test_ai_diagnosis_system_prompt_allows_iceberg_schema_lookup_with_mcp_server():
    assert "Iceberg 表 schema 相关错误" in AI_DIAGNOSIS_SYSTEM_PROMPT
    assert "MCP Server" in AI_DIAGNOSIS_SYSTEM_PROMPT
    assert "查询 Iceberg 库表信息" in AI_DIAGNOSIS_SYSTEM_PROMPT


def test_extract_diagnosis_log_excerpt_keeps_context_and_tail_without_duplicates():
    lines = [f"line {index}" for index in range(1, 501)]

    excerpt = extract_diagnosis_log_excerpt(
        lines, context_start_line=18, context_end_line=140, tail_lines=300
    )

    assert excerpt[:3] == ["line 18", "line 19", "line 20"]
    assert "line 141" not in excerpt
    assert excerpt[-3:] == ["line 498", "line 499", "line 500"]
    assert len(excerpt) == 423


def test_extract_diagnosis_log_excerpt_handles_short_logs():
    lines = [f"line {index}" for index in range(1, 10)]

    assert (
        extract_diagnosis_log_excerpt(lines, context_start_line=18, context_end_line=140, tail_lines=300)
        == lines
    )


def test_parse_model_content_from_json():
    summary, items = _parse_model_content(
        '{"summary": "Connection timeout", "items": [{"category": "root", "finding": "timeout"}]}'
    )

    assert summary == "Connection timeout"
    assert items == [
        {
            "category": "root",
            "finding": "timeout",
            "evidence": "",
            "suggestion": "",
            "confidence": "",
        }
    ]


def test_parse_model_content_falls_back_to_plain_text():
    summary, items = _parse_model_content("The task failed because the database timed out.")

    assert summary == "The task failed because the database timed out."
    assert items == []


def test_call_llm_proxy_sends_authorization_header(mocker):
    response = httpx.Response(
        200,
        json={"content": '{"summary": "timeout", "items": []}', "model": "test-model"},
    )
    post = mocker.patch("airflow.api_fastapi.core_api.services.public.task_instance_ai_diagnosis.httpx.post")
    post.return_value = response

    with conf_vars(
        {
            ("ai_diagnosis", "mcp_llm_proxy_url"): "http://mcp.example/llm/proxy",
            ("ai_diagnosis", "mcp_authorization_header"): "Basic token",
            ("ai_diagnosis", "request_timeout_seconds"): "12",
        }
    ):
        payload = _call_llm_proxy(messages=[{"role": "user", "content": "diagnose"}])

    assert payload == {"content": '{"summary": "timeout", "items": []}', "model": "test-model"}
    post.assert_called_once_with(
        "http://mcp.example/llm/proxy",
        json={
            "messages": [{"role": "user", "content": "diagnose"}],
            "parameters": {"temperature": 0.2},
        },
        headers={"Authorization": "Basic token", "Content-Type": "application/json"},
        timeout=12,
    )


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(401, text="Unauthorized"),
        httpx.Response(200, content=b"not-json"),
    ],
)
def test_call_llm_proxy_maps_bad_responses_to_diagnosis_error(mocker, response):
    post = mocker.patch("airflow.api_fastapi.core_api.services.public.task_instance_ai_diagnosis.httpx.post")
    post.return_value = response

    with pytest.raises(AIDiagnosisLLMProxyError):
        _call_llm_proxy(messages=[{"role": "user", "content": "diagnose"}])
