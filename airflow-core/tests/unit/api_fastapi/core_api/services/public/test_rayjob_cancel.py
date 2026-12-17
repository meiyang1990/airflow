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
from unittest.mock import Mock, patch

import pytest
from sqlalchemy.orm import Session
from urllib3 import exceptions as http_errors

from airflow.api_fastapi.core_api.services.public import rayjob_cancel as cancel


def identity(index=-1):
    return dict(
        deployment_id="airflow",
        dag_id="dag",
        run_id="run",
        task_id="submit_ray_job",
        execution_generation="0",
        map_index=index,
    )


def conf():
    return {
        "_rayjob_recovery_targets": {
            json.dumps(["submit_ray_job", i]): {
                "execution_key": cancel._digest(identity(i)),
                "target_fingerprint": "fp",
            }
            for i in (0, 1)
        }
    }


@pytest.mark.parametrize("whole_run", [True, False])
def test_dispatch_only_after_commit(whole_run):
    with Session() as session, patch.object(cancel, "_cancel") as stop:
        session.begin()
        session.scalar = Mock(return_value=SimpleNamespace(conf=conf()))
        session.execute = Mock()
        session.execute.return_value.tuples.return_value = []
        if whole_run:
            cancel.cancel_after_commit(session, "dag", "run", "operator")
        else:
            cancel.cancel_failed_tasks(session, [SimpleNamespace(**identity(1))], "operator")
        with session.begin_nested():
            pass
        stop.assert_not_called()
        session.commit()
        assert stop.call_count == (2 if whole_run else 1)
        stop.assert_any_call(identity(1), "fp", "operator")
        session.commit()
        assert stop.call_count == (2 if whole_run else 1)


def test_whole_run_excludes_success_by_map_index_from_marks_and_dispatch():
    run = SimpleNamespace(conf=conf())
    with Session() as session, patch.object(cancel, "_cancel") as stop:
        session.begin()
        session.scalar = Mock(return_value=run)
        session.execute = Mock()
        session.execute.return_value.tuples.return_value = [
            ("submit_ray_job", 0, "success"),
            ("submit_ray_job", 1, "running"),
            ("submit_ray_job", 2, None),
        ]
        cancel.cancel_after_commit(session, "dag", "run", "operator")
        session.commit()
        assert not cancel._marked(run.conf, "submit_ray_job", 0)
        assert cancel._marked(run.conf, "submit_ray_job", 1)
        assert cancel._marked(run.conf, "submit_ray_job", 2)
        stop.assert_called_once_with(identity(1), "fp", "operator")


def test_rollback_or_cross_run_binding_never_stops():
    with Session() as session, patch.object(cancel, "_cancel") as stop:
        session.scalar = Mock(return_value=SimpleNamespace(conf=conf()))
        session.execute = Mock()
        session.execute.return_value.tuples.return_value = []
        session.begin()
        cancel.cancel_after_commit(session, "dag", "run", "operator")
        session.rollback()
        session.begin()
        cancel.cancel_after_commit(session, "dag", "different", "operator")
        session.commit()
        stop.assert_not_called()


def test_api_failure_does_not_undo_commit_or_skip_other_targets():
    with Session() as session, patch.object(cancel, "_cancel", side_effect=TimeoutError) as stop:
        session.begin()
        session.scalar = Mock(return_value=SimpleNamespace(conf=conf()))
        session.execute = Mock()
        session.execute.return_value.tuples.return_value = []
        cancel.cancel_after_commit(session, "dag", "run", "operator")
        session.commit()
        assert stop.call_count == 2


@pytest.fixture
def clients():
    core, custom = Mock(), Mock()
    key = cancel._digest(identity())
    saved = dict(key=key, identity=identity(), uid="original", phase="SUBMITTED")
    core.read_namespaced_config_map.return_value = SimpleNamespace(
        data={"record": json.dumps(saved)}, metadata=SimpleNamespace(resource_version="8")
    )
    custom.get_namespaced_custom_object.return_value = {
        "metadata": {"name": "af-ray-" + key[:32], "uid": "original"},
        "status": {"jobStatus": "RUNNING"},
    }
    return core, custom


def test_stop_persists_intent_before_uid_fenced_patch(clients):
    core, custom = clients

    def check(*args, **kwargs):
        cm = core.replace_namespaced_config_map.call_args.args[2]
        assert cm.metadata.resource_version == "8"
        record = json.loads(cm.data["record"])
        assert record["phase"] == "CLOSED"
        assert record["closed_reason"] == "explicit-cancel"
        assert record["cancel"]["requested_by"] == "operator"
        assert kwargs["body"] == [
            {"op": "test", "path": "/metadata/uid", "value": "original"},
            {"op": "add", "path": "/spec/suspend", "value": True},
        ]
        raise TimeoutError

    custom.api_client.call_api.side_effect = check
    with pytest.raises(TimeoutError):
        cancel._suspend(core, custom, "default", identity(), "operator")
    custom.api_client.call_api.assert_called_once()


def test_replacement_job_never_stopped(clients):
    core, custom = clients
    custom.get_namespaced_custom_object.return_value["metadata"]["uid"] = "replacement"
    with pytest.raises(ValueError, match="replaced RayJob"):
        cancel._suspend(core, custom, "default", identity(), "operator")
    core.replace_namespaced_config_map.assert_not_called()
    custom.api_client.call_api.assert_not_called()


def test_cas_failure_does_not_authorize_stop(clients):
    core, custom = clients
    core.replace_namespaced_config_map.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        cancel._suspend(core, custom, "default", identity(), "operator")
    custom.api_client.call_api.assert_not_called()


@pytest.mark.parametrize("status", ["SUCCEEDED", "FAILED", "STOPPED"])
def test_terminal_job_preserves_result(clients, status):
    core, custom = clients
    custom.get_namespaced_custom_object.return_value["status"]["jobStatus"] = status
    cancel._suspend(core, custom, "default", identity(), "operator")
    core.replace_namespaced_config_map.assert_not_called()
    custom.api_client.call_api.assert_not_called()


@pytest.mark.parametrize("original", [True, False])
def test_cluster_release_requires_original_controller_and_preconditions(clients, original):
    core, custom = clients
    job = custom.get_namespaced_custom_object.return_value
    job["status"].update(rayClusterName="cluster", jobDeploymentStatus="Failed")
    owner = dict(
        apiVersion="ray.io/v1",
        kind="RayJob",
        name=job["metadata"]["name"],
        uid="original" if original else "other",
        controller=True,
    )
    custom.get_namespaced_custom_object.side_effect = [
        job,
        {"metadata": {"uid": "cluster-id", "resourceVersion": "42", "ownerReferences": [owner]}},
    ]
    if original:
        cancel._suspend(core, custom, "default", identity(), "operator")
        assert custom.delete_namespaced_custom_object.call_args.kwargs["body"] == {
            "preconditions": {"uid": "cluster-id", "resourceVersion": "42"}
        }
    else:
        with pytest.raises(ValueError, match="Unrelated"):
            cancel._suspend(core, custom, "default", identity(), "operator")
        custom.delete_namespaced_custom_object.assert_not_called()


def test_frozen_cluster_mismatch_never_accesses_kubernetes():
    with (
        patch("airflow.providers.cncf.kubernetes.hooks.kubernetes.KubernetesHook") as hook,
        patch.object(cancel, "_suspend") as stop,
    ):
        hook.return_value.api_client.__enter__.return_value.configuration.host = "https://other.invalid"
        with pytest.raises(ValueError, match="Frozen Ray cluster"):
            cancel._cancel(identity(), "different", "operator")
        stop.assert_not_called()


def test_real_kubernetes_client_uses_frozen_target_and_json_patch(monkeypatch):
    from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook

    host = "https://ray.invalid"
    monkeypatch.setenv("RAYJOB_REAPER_K8S_CONN_ID", "test-ray")
    monkeypatch.setenv("RAYJOB_REAPER_NAMESPACE", "jobs")
    config = {
        "apiVersion": "v1",
        "kind": "Config",
        "current-context": "c",
        "contexts": [{"name": "c", "context": {"cluster": "c", "user": "test"}}],
        "clusters": [{"name": "c", "cluster": {"server": host}}],
        "users": [{"name": "test", "user": {}}],
    }
    conn = SimpleNamespace(extra_dejson={"kube_config": config})
    key = cancel._digest(identity())
    name = "af-ray-" + key[:32]
    record = dict(key=key, identity=identity(), phase="SUBMITTED", uid="original")
    cm = {
        "metadata": {"name": name + "-record", "resourceVersion": "8"},
        "data": {"record": json.dumps(record)},
    }
    job = {"metadata": {"name": name, "uid": "original"}, "status": {"jobStatus": "RUNNING"}}
    fp = cancel._digest({"connection": "test-ray", "namespace": "jobs", "host": host})
    with (
        patch.object(KubernetesHook, "get_connection", return_value=conn),
        patch("kubernetes.client.rest.RESTClientObject.request") as request,
    ):
        request.side_effect = [
            Mock(data=json.dumps(body).encode(), status=200) for body in (cm, job, cm, job)
        ]
        cancel._cancel(identity(), fp, "operator")
    assert [call.args[0] for call in request.call_args_list] == ["GET", "GET", "PUT", "PATCH"]
    put, stop = request.call_args_list[-2:]
    assert put.kwargs["body"]["metadata"]["resourceVersion"] == "8"
    assert stop.args[1] == f"{host}/apis/ray.io/v1/namespaces/jobs/rayjobs/{name}"
    assert stop.kwargs["headers"]["Content-Type"] == "application/json-patch+json"
    assert stop.kwargs["body"][0] == {"op": "test", "path": "/metadata/uid", "value": "original"}


@pytest.mark.parametrize("matched", [True, False])
def test_stop_during_create_requires_original_plan(clients, matched):
    core, custom = clients
    cm = core.read_namespaced_config_map.return_value
    record = json.loads(cm.data["record"])
    record.update(phase="CREATE_INTENT", uid=None, plan_digest="plan")
    cm.data["record"] = json.dumps(record)
    meta = custom.get_namespaced_custom_object.return_value["metadata"]
    meta["finalizers"] = ["airflow.zerith.io/execution-record"]
    meta["annotations"] = {
        "airflow.zerith.io/identity": json.dumps(identity(), sort_keys=True, separators=(",", ":")),
        "airflow.zerith.io/plan-digest": "plan" if matched else "other",
    }
    if not matched:
        with pytest.raises(ValueError, match="Unbound"):
            cancel._suspend(core, custom, "default", identity(), "operator")
        core.replace_namespaced_config_map.assert_not_called()
        custom.api_client.call_api.assert_not_called()
        return
    cancel._suspend(core, custom, "default", identity(), "operator")
    saved = json.loads(cm.data["record"])
    assert saved["uid"] == "original"
    assert saved["phase"] == "CLOSED"
    custom.api_client.call_api.assert_called_once()


@pytest.mark.parametrize(
    "error",
    [
        TimeoutError(),
        http_errors.ReadTimeoutError(None, "/rayjobs", "timeout"),
        http_errors.ConnectTimeoutError("timeout"),
        http_errors.ProtocolError("connection reset"),
        http_errors.MaxRetryError(None, "/rayjobs", reason=http_errors.ConnectTimeoutError("timeout")),
    ],
)
def test_timeout_after_tombstone_retries_same_uid(clients, monkeypatch, error):
    core, custom = clients
    monkeypatch.setenv("RAYJOB_REAPER_K8S_CONN_ID", "test-ray")
    monkeypatch.setenv("RAYJOB_REAPER_NAMESPACE", "jobs")
    host = "https://ray.invalid"
    fp = cancel._digest({"connection": "test-ray", "namespace": "jobs", "host": host})
    custom.api_client.call_api.side_effect = [error, {}]
    with (
        patch("airflow.providers.cncf.kubernetes.hooks.kubernetes.KubernetesHook") as hook,
        patch("kubernetes.client.CoreV1Api", return_value=core),
        patch("kubernetes.client.CustomObjectsApi", return_value=custom),
    ):
        hook.return_value.api_client.__enter__.return_value.configuration.host = host
        cancel._cancel(identity(), fp, "operator")
    core.replace_namespaced_config_map.assert_called_once()
    assert custom.api_client.call_api.call_count == 2
    for call in custom.api_client.call_api.call_args_list:
        assert call.kwargs["body"][0]["value"] == "original"


@pytest.mark.parametrize(
    ("error", "attempts"),
    [
        (http_errors.ReadTimeoutError(None, "/rayjobs", "timeout"), 3),
        (http_errors.MaxRetryError(None, "/rayjobs", reason=http_errors.SSLError("bad certificate")), 1),
        (ValueError("Unbound or replaced RayJob"), 1),
    ],
)
def test_retry_limit_and_permanent_failures(monkeypatch, error, attempts):
    monkeypatch.setenv("RAYJOB_REAPER_K8S_CONN_ID", "test-ray")
    monkeypatch.setenv("RAYJOB_REAPER_NAMESPACE", "jobs")
    host = "https://ray.invalid"
    fp = cancel._digest({"connection": "test-ray", "namespace": "jobs", "host": host})
    with (
        patch("airflow.providers.cncf.kubernetes.hooks.kubernetes.KubernetesHook") as hook,
        patch.object(cancel, "_suspend", side_effect=error) as stop,
        patch.object(cancel.time, "sleep") as sleep,
    ):
        hook.return_value.api_client.__enter__.return_value.configuration.host = host
        with pytest.raises(type(error)):
            cancel._cancel(identity(), fp, "operator")
        assert stop.call_count == attempts
        assert sleep.call_count == attempts - 1


def test_kubernetes_http_and_tls_error_classification():
    from kubernetes.client.exceptions import ApiException

    assert cancel._retryable(ApiException(status=503))
    assert not cancel._retryable(ApiException(status=403))
    assert not cancel._retryable(ApiException(status=0, reason="SSLError\nbad certificate"))
