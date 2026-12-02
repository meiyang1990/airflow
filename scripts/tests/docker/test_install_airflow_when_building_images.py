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

import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "docker" / "install_airflow_when_building_images.sh"


@pytest.mark.parametrize("image_type", ["prod", "ci"])
@pytest.mark.parametrize("extras", ["", "celery,postgres"])
@pytest.mark.parametrize("mode", ["frozen", "upgrade", "fallback", "failure"])
def test_source_install_scope(tmp_path, image_type, extras, mode):
    # Run the real function with a stub installer, without downloading dependencies.
    function = SCRIPT.read_text().split("function install_from_sources() {", 1)[1]
    function = (
        "function install_from_sources() {" + function.split("function install_from_external_spec()", 1)[0]
    )
    calls = tmp_path / "calls"
    result = subprocess.run(
        [
            "bash",
            "-euo",
            "pipefail",
            "-c",
            function
            + """
uv() {
    printf '%s\\n' "$*" >> "$CALLS"
    if [[ "$MODE" == fallback || "$MODE" == failure ]]; then
        [[ " $* " != *" --frozen "* ]]
    fi
}
install_from_sources
""",
        ],
        env={
            **os.environ,
            "AIRFLOW_IMAGE_TYPE": image_type,
            "AIRFLOW_EXTRAS": extras,
            "VIRTUAL_ENV": str(tmp_path / "venv"),
            "UPGRADE_RANDOM_INDICATOR_STRING": "upgrade" if mode == "upgrade" else "",
            "PACKAGING_TOOL_CMD": "uv pip",
            "AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION": "true" if mode == "fallback" else "false",
            "COLOR_RED": "",
            "COLOR_BLUE": "",
            "COLOR_YELLOW": "",
            "COLOR_RESET": "",
            "CALLS": str(calls),
            "MODE": mode,
        },
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == (1 if mode == "failure" else 0), result.stderr
    commands = [line.split() for line in calls.read_text().splitlines()]
    assert len(commands) == (2 if mode == "fallback" else 1)
    for command in commands:
        assert command[0] == "sync"
        assert "--active" in command
        if image_type == "prod":
            assert command[1:6] == [
                "--package",
                "apache-airflow",
                "--no-default-groups",
                "--link-mode",
                "copy",
            ]
            assert "--all-packages" not in command
            assert "--group" not in command
            selected_extras = [command[i + 1] for i, flag in enumerate(command) if flag == "--extra"]
            assert selected_extras == (extras.split(",") if extras else [])
        else:
            assert "--all-packages" in command
            groups = [command[i + 1] for i, flag in enumerate(command) if flag == "--group"]
            assert groups == ["dev", "docs", "docs-gen", "leveldb"]
    assert ("--frozen" in commands[0]) == (mode != "upgrade")
    if mode == "fallback":
        assert "--frozen" not in commands[1]
    if mode == "upgrade":
        assert commands[0][commands[0].index("--resolution") + 1] == "highest"
