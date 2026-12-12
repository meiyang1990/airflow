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
# /// script
# requires-python = ">=3.11"
# dependencies = ["pytest", "pytest-asyncio", "httpx", "uvicorn", "pyyaml", "ray"]
# ///
"""Simulate 2000 actors against a real isolated Airflow HTTP ingestion server.

Run through Breeze, with ACTOR_LOAD_COUNT, ACTOR_LOAD_REPEATS and
ACTOR_LOAD_OUTPUT set as needed. Only Ray transport/business work is simulated;
the configuration loader, driver scheduler, parameter queue, HTTP and DB are real.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import hashlib
import json
import os
import socket
import statistics
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest
import uvicorn
import yaml
from business.pipeline_driver import algo_operator_driver as driver
from rayplatform.algo_operator_actor import AlgoOperatorActor
from sqlalchemy import select
from utils.ray_dashboard_ingestion_client import RayDashboardIngestionReporter

from airflow.api_fastapi.app import create_app
from airflow.models.task_parameters import TaskParameterSnapshot
from airflow.utils.state import State

from tests_common.test_utils.config import conf_vars

TOKEN = "local-load-test-token"


@pytest.fixture(autouse=True)
def fixed_load_token():
    with conf_vars({("api_auth", "ray_dashboard_ingestion_token"): TOKEN}):
        yield


class SimulatedRay:
    """Use futures for Ray RPC, retaining serial method ordering per actor."""

    def __init__(self):
        self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=32)

    def remote(self, **kwargs):
        return lambda cls: SimpleNamespace(remote=lambda: Handle(cls(), self))

    @staticmethod
    def get(ref, timeout=None):
        return ref.result(timeout=timeout)

    @staticmethod
    def wait(refs, *, num_returns=1, timeout=None):
        ready, _ = concurrent.futures.wait(
            refs, timeout=timeout, return_when=concurrent.futures.FIRST_COMPLETED
        )
        selected = [ref for ref in refs if ref in ready][:num_returns]
        return selected, [ref for ref in refs if ref not in selected]

    @staticmethod
    def kill(actor, **kwargs):
        actor.released = True


class Handle:
    def __init__(self, instance, ray):
        self.instance = instance
        self.ray = ray
        self.previous = None
        self.released = False
        self.snapshot_calls = 0

    def __getattr__(self, name):
        method = getattr(self.instance, name)

        def remote(*args, **kwargs):
            previous = self.previous
            if name == "get_parameter_snapshot":
                self.snapshot_calls += 1
            if name == "run":
                # All logical actors are admitted; only their simulated CPU/I/O
                # uses the bounded executor, so they must report startup progress.
                tracker = kwargs["progress_tracker"].instance
                tracker.report(self.instance.ordinal, "processing", total=len(args[0]))

            def invoke():
                if previous is not None:
                    previous.result()
                return method(*args, **kwargs)

            self.previous = self.ray.executor.submit(invoke)
            return self.previous

        return SimpleNamespace(remote=remote)


class SimulatedBusinessActor:
    def __init__(self, runtime, ordinal):
        self.runtime = runtime
        self.ordinal = ordinal
        self.calls = 0

    def get_parameter_snapshot(self):
        return self.runtime.get_parameter_snapshot()

    def run(self, chunk, **kwargs):
        started = time.monotonic()
        if not self.runtime.get_parameter_snapshot()["complete"]:
            raise RuntimeError("Business run started before configuration capture")
        value = self.runtime._config_spec["chain"][0]["params"]["count"]
        if value != 4:
            raise RuntimeError("json_conf override did not reach business execution")
        checksum = sum(index * index for index in range(5000)) + self.ordinal
        time.sleep(0.002)  # Simulated business I/O, identical in every scenario.
        self.calls += 1
        return {
            "report": {"summary": {"success_items": len(chunk), "failed_items": 0}},
            "items": [],
            "actor_ordinal": self.ordinal,
            "checksum": checksum,
            "business_seconds": time.monotonic() - started,
        }

    def get_metrics(self):
        return {"files_processed": self.calls, "elapsed_seconds": 0.0}

    def cleanup_spilled_items(self):
        return None


class InstrumentedAPI:
    """Count actual HTTP attempts; inject outages before the real ingestion route."""

    def __init__(self, app):
        self.app = app
        self.modes = {}
        self.requests = []
        self.lock = threading.Lock()

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not scope["path"].endswith("/ray-dashboard/ingest"):
            return await self.app(scope, receive, send)
        body = bytearray()
        while True:
            event = await receive()
            body.extend(event.get("body", b""))
            if not event.get("more_body", False):
                break
        task_id = scope["path"].split("/")[-3]
        payload = json.loads(body)
        entry = {
            "task_instance_id": task_id,
            "kind": "parameters" if "parameter_snapshot" in payload else "metrics",
            "bytes": len(body),
            "sha256": hashlib.sha256(body).hexdigest(),
            "started_monotonic": time.monotonic(),
            "status": None,
        }
        with self.lock:
            self.requests.append(entry)
        if self.modes.get(task_id) == "unavailable":
            entry["status"] = 503
            entry["seconds"] = time.monotonic() - entry["started_monotonic"]
            await send(
                {
                    "type": "http.response.start",
                    "status": 503,
                    "headers": [(b"retry-after", b"1"), (b"content-type", b"application/json")],
                }
            )
            await send({"type": "http.response.body", "body": b'{"detail":"injected outage"}'})
            return

        replayed = False

        async def replay():
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": bytes(body), "more_body": False}
            return await receive()

        async def track(message):
            if message["type"] == "http.response.start":
                entry["status"] = message["status"]
                entry["seconds"] = time.monotonic() - entry["started_monotonic"]
            await send(message)

        await self.app(scope, replay, track)

    def for_task(self, ti_id):
        with self.lock:
            return [dict(item) for item in self.requests if item["task_instance_id"] == str(ti_id)]


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * fraction))]


def run_wave(runtimes, reporter):
    ray = SimulatedRay()
    actors = [Handle(SimulatedBusinessActor(runtime, index), ray) for index, runtime in enumerate(runtimes)]
    pool = list(actors)
    started = time.monotonic()
    try:
        results, _, _ = driver._run_actor_wave(
            ray_module=ray,
            input_batch=[
                {"source_path": f"simulated://item/{index}", "item_id": str(index)}
                for index in range(len(actors))
            ],
            operator_config_path="load.yaml",
            materialization_prefix="",
            lakehouse_update_config={},
            failure_policy_config={},
            dag_task_id="load",
            dag_run_timestamp="20261212",
            task_output_path=None,
            batch_index=0,
            actor_num_cpus=1,
            actor_num_gpus=0,
            requested_num_actors=len(actors),
            actor_pool=pool,
            ray_dashboard_ingestion_reporter=reporter,
        )
        elapsed = time.monotonic() - started
        ordinals = sorted(result["actor_ordinal"] for result in results)
        if ordinals != list(range(len(actors))) or sum(actor.instance.calls for actor in actors) != len(
            actors
        ):
            raise RuntimeError(
                f"Lost or duplicated business execution: {ordinals}; expected {len(actors)} actors"
            )
        expected = sum(index * index for index in range(5000)) * len(actors) + sum(ordinals)
        if sum(result["checksum"] for result in results) != expected:
            raise RuntimeError("Business output differs from expected checksum")
        latencies = [result["business_seconds"] for result in results]
        return {
            "actors": len(actors),
            "business_successes": len(results),
            "business_errors": 0,
            "main_seconds": elapsed,
            "business_p50_ms": percentile(latencies, 0.50) * 1000,
            "business_p95_ms": percentile(latencies, 0.95) * 1000,
            "snapshot_rpc_calls": sum(actor.snapshot_calls for actor in actors),
            "delivered_at_business_completion": bool(reporter and reporter.parameter_yaml_delivered),
            "checksum": expected,
        }
    finally:
        ray.executor.shutdown(wait=True)


@pytest.mark.db_test
@pytest.mark.asyncio
async def test_actor_yaml_load(session, create_task_instance, tmp_path):
    total = int(os.environ.get("ACTOR_LOAD_COUNT", "2000"))
    repeats = int(os.environ.get("ACTOR_LOAD_REPEATS", "3"))
    output = Path(os.environ.get("ACTOR_LOAD_OUTPUT", "/opt/airflow/dev/actor_yaml_load/results.json"))
    source = {
        "description": "x" * 8192,
        "spec": {
            "chain": [{"id": "sample", "name": "sample", "params": {"count": 1, "keep": True}}],
            "export_params": [{"id": "sample", "name": "sample", "params": {"count": 1}}],
        },
    }
    path = tmp_path / "operator.yaml"
    path.write_text(yaml.safe_dump(source), encoding="utf-8")
    raw_actor = AlgoOperatorActor.__ray_metadata__.modified_class
    runtimes = []
    initialization_started = time.monotonic()
    for _ in range(total):
        runtime = raw_actor.__new__(raw_actor)
        runtime.operator_params = {"sample": {"count": 4}}
        runtime._config_spec = runtime._load_operator_chain_spec(str(path))
        runtime._capture_complete_parameter_snapshot()
        runtimes.append(runtime)
    initialization_seconds = time.monotonic() - initialization_started
    pipeline = tmp_path / "pipeline.yaml"
    pipeline.write_text(
        "job_type: staged_pipeline\nversion: 1\nstages:\n"
        "  - name: first\n    operator_chain: operator.yaml\n"
        "  - name: second\n    operator_chain: operator.yaml\n",
        encoding="utf-8",
    )
    staged_probe = raw_actor.__new__(raw_actor)
    staged_probe.operator_params = {"sample": {"count": 4}}
    staged_probe._parameter_stage_operator_params = [{"sample": {"count": 4}}, {"sample": {"count": 8}}]
    staged_probe._staged_pipeline_config = staged_probe._load_staged_pipeline_config(str(pipeline))
    staged_probe._capture_complete_parameter_snapshot()
    if not staged_probe.get_parameter_snapshot()["complete"]:
        raise RuntimeError("Staged configuration capture failed")
    if staged_probe.operator_params != {"sample": {"count": 4}}:
        raise RuntimeError("Staged capture changed the current business parameters")
    for runtime in runtimes:
        captured = runtime.get_parameter_snapshot()
        final = yaml.safe_load(captured["files"][0]["effective_yaml"])
        if not captured["complete"] or final["spec"]["chain"][0]["params"]["count"] != 4:
            raise RuntimeError("Invalid initialized effective YAML")
    identifiers = {}
    for repeat in range(repeats):
        for scenario in ("healthy", "recovering", "permanent"):
            key = f"{scenario}_{repeat}"
            identifiers[key] = create_task_instance(
                dag_id=f"actor_load_{key}", task_id="operator", state=State.RUNNING
            )
    warm_ti = create_task_instance(dag_id="actor_load_warmup", task_id="operator", state=State.RUNNING)
    session.commit()
    report = {
        "method": "simulated actors + actual configuration capture/driver/queue + real HTTP/Airflow/SQLite",
        "actors_per_run": total,
        "repeats": repeats,
        "simulated_executor_threads": 32,
        "initialization_seconds": initialization_seconds,
        "original_yaml_bytes": path.stat().st_size,
        "dashboard_progress_collection": "disabled to isolate parameter reporting",
        "runs": [],
        "probes_ms": [],
    }
    driver.logger.disabled = True
    api = InstrumentedAPI(create_app())
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(api, access_log=False, log_level="warning"))
        serving = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(30):
                while not server.started:
                    await asyncio.sleep(0.01)
            base = f"http://127.0.0.1:{sock.getsockname()[1]}"

            def make_reporter(ti):
                return RayDashboardIngestionReporter(
                    enabled=True,
                    url=f"{base}/execution/task-instances/{ti.id}/ray-dashboard/ingest",
                    token=TOKEN,
                    dag_id=ti.dag_id,
                    run_id=ti.run_id,
                    task_id=ti.task_id,
                    map_index=ti.map_index,
                    try_number=ti.try_number,
                    timeout_seconds=10,
                )

            async with httpx.AsyncClient(base_url=base, timeout=30, trust_env=False) as http:
                await http.get("/livez")
                warm = make_reporter(warm_ti)
                await asyncio.to_thread(
                    warm.publish_parameters,
                    files=staged_probe.get_parameter_snapshot()["files"],
                    status="captured",
                    wait_for_delivery=True,
                )
                if not warm.parameter_yaml_delivered:
                    raise RuntimeError("Real Airflow ingestion warmup failed")
                session.expire_all()
                staged_snapshot = session.scalar(
                    select(TaskParameterSnapshot).filter_by(
                        dag_id=warm_ti.dag_id,
                        run_id=warm_ti.run_id,
                        task_id=warm_ti.task_id,
                        map_index=warm_ti.map_index,
                    )
                )
                staged_values = {
                    file["scope"]: yaml.safe_load(file["effective_yaml"])["spec"]["chain"][0]["params"][
                        "count"
                    ]
                    for file in staged_snapshot.operator_yaml["files"]
                    if file["scope"]
                }
                if staged_values != {"0": 4, "1": 8}:
                    raise RuntimeError(f"API persisted incorrect staged overrides: {staged_values}")
                report["staged_api_effective_values"] = staged_values
                driver.logger.disabled = True
                report["warmup_parameter_posts"] = len(api.for_task(warm_ti.id))
                probe_stop = asyncio.Event()

                async def probe():
                    while not probe_stop.is_set():
                        started = time.monotonic()
                        response = await http.get("/livez")
                        if response.status_code != 204:
                            raise RuntimeError("API health probe failed")
                        report["probes_ms"].append((time.monotonic() - started) * 1000)
                        await asyncio.sleep(0.05)

                probing = asyncio.create_task(probe())
                try:
                    for repeat in range(repeats):
                        baseline = await asyncio.to_thread(run_wave, runtimes, None)
                        report["runs"].append({"scenario": "baseline", "repeat": repeat, **baseline})
                        for scenario in ("healthy", "recovering", "permanent"):
                            key = f"{scenario}_{repeat}"
                            ti = identifiers[key]
                            reporter = make_reporter(ti)
                            api.modes[str(ti.id)] = "normal" if scenario == "healthy" else "unavailable"
                            with patch.object(reporter, "publish", autospec=True, return_value=False):
                                result = await asyncio.to_thread(run_wave, runtimes, reporter)
                                async with asyncio.timeout(20):
                                    while reporter._parameter_thread is not None:
                                        await asyncio.sleep(0.01)
                                requests_before = api.for_task(ti.id)
                                if result["snapshot_rpc_calls"] > 2:
                                    raise RuntimeError("Snapshot fanout exceeded two candidates")
                                if not reporter.parameter_capture_complete:
                                    raise RuntimeError("Driver never cached complete YAML")
                                if scenario == "recovering":
                                    # No actor handles are retained by run_wave. Recovery can use only the driver's cache.
                                    api.modes[str(ti.id)] = "normal"
                                    recovery_started = time.monotonic()
                                    async with asyncio.timeout(20):
                                        while not reporter.parameter_yaml_delivered:
                                            reporter.retry_parameters()
                                            await asyncio.sleep(0.02)
                                    result["recovery_seconds"] = time.monotonic() - recovery_started
                                final_started = time.monotonic()
                                await asyncio.to_thread(
                                    driver._finalize_ray_dashboard_reporting,
                                    reporter,
                                    driver_exit_status="succeeded",
                                    job_type="operator",
                                )
                                result["final_wait_seconds"] = time.monotonic() - final_started
                                async with asyncio.timeout(20):
                                    while reporter._parameter_thread is not None:
                                        await asyncio.sleep(0.01)
                            requests = api.for_task(ti.id)
                            statuses = Counter(str(item["status"]) for item in requests)
                            result.update(
                                {
                                    "scenario": scenario,
                                    "repeat": repeat,
                                    "http_attempts_before_recovery_or_final": len(requests_before),
                                    "http_attempts": len(requests),
                                    "http_statuses": dict(statuses),
                                    "http_bytes": sum(item["bytes"] for item in requests),
                                    "payload_sha256_count": len({item["sha256"] for item in requests}),
                                    "delivered": reporter.parameter_yaml_delivered,
                                    "cached_files": len(reporter.parameter_files),
                                }
                            )
                            session.expire_all()
                            stored = session.scalar(
                                select(TaskParameterSnapshot).filter_by(
                                    dag_id=ti.dag_id,
                                    run_id=ti.run_id,
                                    task_id=ti.task_id,
                                    map_index=ti.map_index,
                                )
                            )
                            result["stored_snapshots"] = int(stored is not None)
                            if scenario == "permanent":
                                if reporter.parameter_yaml_delivered or stored is not None:
                                    raise RuntimeError("Outage unexpectedly acknowledged or persisted YAML")
                            else:
                                if not reporter.parameter_yaml_delivered or stored is None:
                                    raise RuntimeError("Complete YAML was not persisted")
                                final = yaml.safe_load(stored.operator_yaml["files"][0]["effective_yaml"])
                                if final["spec"]["chain"][0]["params"]["count"] != 4:
                                    raise RuntimeError("Stored YAML lost json_conf override")
                            if scenario == "healthy" and statuses != {"201": 1}:
                                raise RuntimeError(f"Expected exactly one successful POST, got {statuses}")
                            report["runs"].append(result)
                            print(json.dumps({"completed": key, **result}), flush=True)
                finally:
                    probe_stop.set()
                    await probing
        finally:
            server.should_exit = True
            await serving
    summaries = {}
    baseline_median = statistics.median(
        row["main_seconds"] for row in report["runs"] if row["scenario"] == "baseline"
    )
    for scenario in ("baseline", "healthy", "recovering", "permanent"):
        rows = [row for row in report["runs"] if row["scenario"] == scenario]
        median = statistics.median(row["main_seconds"] for row in rows)
        summaries[scenario] = {
            "main_median_seconds": median,
            "main_min_seconds": min(row["main_seconds"] for row in rows),
            "main_max_seconds": max(row["main_seconds"] for row in rows),
            "main_delta_percent_vs_baseline": (median / baseline_median - 1) * 100,
            "business_successes": sum(row["business_successes"] for row in rows),
            "business_errors": sum(row["business_errors"] for row in rows),
            "http_attempts": sum(row.get("http_attempts", 0) for row in rows),
        }
    report["summary"] = summaries
    report["probe_p95_ms"] = percentile(report["probes_ms"], 0.95)
    report["probe_max_ms"] = max(report["probes_ms"])
    output.parent.mkdir(parents=True, exist_ok=True)
    await asyncio.to_thread(output.write_text, json.dumps(report, indent=2), encoding="utf-8")
    print("LOAD_RESULTS=" + str(output), flush=True)


if __name__ == "__main__":
    raise SystemExit(
        subprocess.call(
            [
                sys.executable,
                "-m",
                "pytest",
                "-p",
                "tests_common.pytest_plugin",
                __file__,
                "-xvs",
                "--confcutdir=/opt/airflow/dev",
            ],
        )
    )
