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

"""Stop recovery-managed RayJobs only for committed, explicit public API failures."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from collections import defaultdict

from sqlalchemy import event, select
from urllib3 import exceptions as http_errors

from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType

log = logging.getLogger(__name__)
_TIMEOUT = (3, 5)


def _digest(value):
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(encoded.encode()).hexdigest()


def cancel_failed_tasks(session, updated_tis, requested_by):
    """Use the actual affected TIs, including mapped tasks and expanded PATCH scopes."""
    scopes = defaultdict(set)
    for ti in updated_tis:
        scopes[ti.dag_id, ti.run_id].add((ti.task_id, ti.map_index))
    for (dag_id, run_id), tasks in scopes.items():
        cancel_after_commit(session, dag_id, run_id, requested_by, tasks)


def _child_id(dag_id, run_id, node):
    # Match airflow_dags/utils/workflow_run_util.py, including the 250-character limit.
    raw = f"workflow__{dag_id}__{run_id}__{node}"
    if len(raw) > 250:
        return raw[:232] + "__" + hashlib.sha256(raw.encode()).hexdigest()[:16]
    return raw


def _child_runs(session, dag_id, run_id, tasks):
    """Resolve WorkflowNodeOperator children by exact run ID and verify their provenance."""
    expected = {
        _child_id(dag_id, run_id, task[4:]): task[4:]
        for task, index in tasks
        if index == -1 and task.startswith("run_")
    }
    if not expected:
        return
    for child in session.execute(
        select(DagRun.dag_id, DagRun.run_id, DagRun.conf).where(
            DagRun.triggered_by == DagRunTriggeredByType.OPERATOR,
            DagRun.run_id.in_(list(expected)),
        )
    ):
        context = child.conf.get("workflow_context") if isinstance(child.conf, dict) else None
        if (
            isinstance(context, dict)
            and context.get("source_workflow_dag_id") == dag_id
            and context.get("source_workflow_run_id") == run_id
            and context.get("node_id") == expected.get(child.run_id)
        ):
            yield child


def _targets(dag_id, run_id, conf, tasks=None):
    if not isinstance(conf, dict):
        return
    bindings = conf.get("_rayjob_recovery_targets")
    if not isinstance(bindings, dict):
        return
    for key, binding in bindings.items():
        try:
            task_id, index = json.loads(key)
        except (ValueError, TypeError):
            continue
        if not isinstance(task_id, str) or type(index) is not int or not isinstance(binding, dict):
            continue
        if tasks is not None and (task_id, index) not in tasks:
            continue
        identity = {
            "deployment_id": "airflow",
            "dag_id": dag_id,
            "run_id": run_id,
            "task_id": task_id,
            "map_index": index,
            "execution_generation": str(conf.get("execution_generation", "0")),
        }
        if binding.get("execution_key") == _digest(identity):
            yield identity, binding.get("target_fingerprint")


def _marked(conf, task_id, index):
    marks = conf.get("_rayjob_manual_cancellations")
    return isinstance(marks, dict) and marks.get(json.dumps([task_id, index])) == str(
        conf.get("execution_generation", "0")
    )


def manual_cancelled(session, run_id, triggered_by, conf, task_id, index):
    """Only explicit marks on this task or its exact originating node authorize a stop."""
    if _marked(conf, task_id, index):
        return True
    context = conf.get("workflow_context")
    if triggered_by != DagRunTriggeredByType.OPERATOR or not isinstance(context, dict):
        return False
    parent = context.get("source_workflow_dag_id")
    source = context.get("source_workflow_run_id")
    node = context.get("node_id")
    if not all(isinstance(v, str) and v for v in (parent, source, node)):
        return False
    if run_id != _child_id(parent, source, node):
        return False
    parent_conf = session.scalar(select(DagRun.conf).filter_by(dag_id=parent, run_id=source))
    return _marked(parent_conf or {}, f"run_{node}", -1)


def cancel_after_commit(session, dag_id, run_id, requested_by, tasks=None):
    """Persist manual intent with the state change, even before a child or binding exists."""
    # Airflow disables autoflush. Persist pending state changes before refreshing the
    # locked run, or populate_existing would restore the previous DagRun state.
    session.flush()
    run = session.scalar(
        select(DagRun)
        .filter_by(dag_id=dag_id, run_id=run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if run is None:
        return
    conf = dict(run.conf or {})
    targets = list(_targets(dag_id, run_id, conf, tasks))
    if tasks is None:
        states = {
            (task, index): state
            for task, index, state in session.execute(
                select(TaskInstance.task_id, TaskInstance.map_index, TaskInstance.state).filter_by(
                    dag_id=dag_id, run_id=run_id
                )
            ).tuples()
        }
        # A run failure must not invalidate replay of a successful task or workflow node.
        # Retain frozen bindings without a TI: their external job may still be running.
        tasks = {key for key, state in states.items() if state != TaskInstanceState.SUCCESS}
        targets = [
            (identity, fingerprint)
            for identity, fingerprint in targets
            if states.get((identity["task_id"], identity["map_index"])) != TaskInstanceState.SUCCESS
        ]
    scope = {(task, index) for task, index in tasks if task == "submit_ray_job" or task.startswith("run_")}
    scope.update((identity["task_id"], identity["map_index"]) for identity, _ in targets)
    if scope:
        marks = dict(conf.get("_rayjob_manual_cancellations") or {})
        for task, index in scope:
            marks[json.dumps([task, index])] = str(conf.get("execution_generation", "0"))
        run.conf = {**conf, "_rayjob_manual_cancellations": marks}
    for child in _child_runs(session, dag_id, run_id, scope):
        targets.extend(_targets(child.dag_id, child.run_id, child.conf))
    if not targets:
        return

    transaction = session.get_transaction()

    @event.listens_for(session, "after_commit")
    def dispatch(committed):
        # A savepoint release or a later transaction on a reused session is not authorization.
        if committed.in_nested_transaction() or committed.get_transaction() is not transaction:
            return
        for identity, fingerprint in targets:
            try:
                _cancel(identity, fingerprint, requested_by)
            except Exception as exc:
                # The Airflow commit succeeded. Avoid logging kubeconfig or API response bodies.
                log.error("RayJob stop unconfirmed for %s (%s); check Reaper", identity, type(exc).__name__)


def _retryable(exc):
    if isinstance(exc, http_errors.MaxRetryError):
        exc = exc.reason
    if isinstance(exc, (TimeoutError, ConnectionError, http_errors.TimeoutError, http_errors.ProtocolError)):
        return True
    status = getattr(exc, "status", None)
    if status == 0 and "SSL" in str(getattr(exc, "reason", "")):
        return False
    return status in {0, 404, 408, 429, 500, 502, 503, 504}


def _cancel(identity, fingerprint, requested_by):
    from kubernetes import client

    from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook

    # Never resolve connection IDs, namespaces or hosts from a user-supplied run configuration.
    conn_id = os.getenv("RAYJOB_REAPER_K8S_CONN_ID", "").strip() or "k8s-ray-cluster"
    namespace = os.getenv("RAYJOB_REAPER_NAMESPACE", "").strip() or "default"
    hook = KubernetesHook(conn_id=conn_id, client_configuration=client.Configuration())
    with hook.api_client as api:
        expected = _digest({"connection": conn_id, "host": api.configuration.host, "namespace": namespace})
        if fingerprint != expected:
            raise ValueError("Frozen Ray cluster differs from configured cluster")
        core, custom = client.CoreV1Api(api), client.CustomObjectsApi(api)
        for attempt in range(3):
            try:
                _suspend(core, custom, namespace, identity, requested_by)
                return
            except Exception as exc:
                # Retry transient failures and the create/GET race. Each pass revalidates the UID.
                if attempt == 2 or not _retryable(exc):
                    raise
                time.sleep(0.2 * (attempt + 1))


def _suspend(core, custom, namespace, identity, requested_by):
    """Commit a CAS-protected tombstone before the UID-conditional suspend, so Reaper can retry."""
    key = _digest(identity)
    name = "af-ray-" + key[:32]
    args = ("ray.io", "v1", namespace, "rayjobs", name)
    for attempt in range(3):
        cm = core.read_namespaced_config_map(name + "-record", namespace, _request_timeout=_TIMEOUT)
        record = json.loads(cm.data["record"])
        if record["identity"] != identity or record["key"] != key:
            raise ValueError("Execution identity mismatch")
        if record.get("result"):
            return
        uid = record["uid"]
        job = custom.get_namespaced_custom_object(*args, _request_timeout=_TIMEOUT)
        if not uid and record["phase"] == "CREATE_INTENT":
            # The worker may have died after CREATE. Bind the original plan in the same
            # conditional ConfigMap update as the cancellation, never rebind an existing UID.
            meta = job["metadata"]
            annotations = meta.get("annotations", {})
            if (
                "airflow.zerith.io/execution-record" in meta.get("finalizers", [])
                and annotations.get("airflow.zerith.io/identity")
                == json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
                and record.get("plan_digest")
                and annotations.get("airflow.zerith.io/plan-digest") == record["plan_digest"]
            ):
                uid = record["uid"] = meta.get("uid")
        if not uid or job["metadata"]["uid"] != uid or job["metadata"]["name"] != name:
            raise ValueError("Unbound or replaced RayJob")
        if job.get("status", {}).get("jobStatus") in {"SUCCEEDED", "FAILED", "STOPPED"}:
            return
        if record["phase"] == "CLOSED" and record.get("cancel"):
            break
        now = time.time()
        record.setdefault(
            "cancel", {"requested_by": requested_by, "requested_at": now, "reason": "Airflow manual failure"}
        )
        record.update(phase="CLOSED", closed_at=now, closed_reason="explicit-cancel")
        cm.data["record"] = json.dumps(record)
        try:
            core.replace_namespaced_config_map(name + "-record", namespace, cm, _request_timeout=_TIMEOUT)
            break
        except Exception as exc:
            if getattr(exc, "status", None) != 409 or attempt == 2:
                raise
    custom.api_client.call_api(
        "/apis/ray.io/v1/namespaces/{namespace}/rayjobs/{name}",
        "PATCH",
        path_params={"namespace": namespace, "name": name},
        body=[
            {"op": "test", "path": "/metadata/uid", "value": uid},
            {"op": "add", "path": "/spec/suspend", "value": True},
        ],
        header_params={"Content-Type": "application/json-patch+json"},
        auth_settings=["BearerToken"],
        response_type="object",
        _return_http_data_only=True,
        _request_timeout=_TIMEOUT,
    )
    log.info("Requested suspension of %s uid=%s after Airflow manual failure", name, uid)
    # Some KubeRay versions ignore suspend after the submitter fails while the driver still runs.
    cluster = job.get("status", {}).get("rayClusterName")
    if not cluster:
        return
    cluster_args = ("ray.io", "v1", namespace, "rayclusters", cluster)
    try:
        meta = custom.get_namespaced_custom_object(*cluster_args, _request_timeout=_TIMEOUT)["metadata"]
        if meta.get("deletionTimestamp"):
            return
        if not any(
            ref.get("apiVersion") == "ray.io/v1"
            and ref.get("kind") == "RayJob"
            and ref.get("name") == name
            and ref.get("uid") == uid
            and ref.get("controller") is True
            for ref in meta.get("ownerReferences", [])
        ):
            raise ValueError("Unrelated RayCluster")
        custom.delete_namespaced_custom_object(
            *cluster_args,
            body={"preconditions": {"uid": meta["uid"], "resourceVersion": meta["resourceVersion"]}},
            _request_timeout=_TIMEOUT,
        )
    except Exception as exc:
        if getattr(exc, "status", None) != 404:
            raise
