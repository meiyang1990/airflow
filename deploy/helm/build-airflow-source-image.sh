#!/usr/bin/env bash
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

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

AIRFLOW_IMAGE_REPO="${AIRFLOW_IMAGE_REPO:-ccr-2owfeef4-pub.cnc.bj.baidubce.com/airflow/airflow}"
AIRFLOW_IMAGE_TAG="${AIRFLOW_IMAGE_TAG:-3.2.1-source-$(date +%Y%m%d%H%M)}"
AIRFLOW_VERSION="${AIRFLOW_VERSION:-3.2.1}"
AIRFLOW_PYTHON_VERSION="${AIRFLOW_PYTHON_VERSION:-3.13.13}"
PLATFORM="${PLATFORM:-linux/amd64}"
PUSH_IMAGE="${PUSH_IMAGE:-true}"
# Override the upstream syntax directive for CCR builds only.
DOCKERFILE_FRONTEND="${DOCKERFILE_FRONTEND:-ccr-2owfeef4-pub.cnc.bj.baidubce.com/airflow/dockerfile:1.4@sha256:9ba7531bd80fb0a858632727cf7a112fbfd19b17e94c4e84ced81e24ef1a0dbc}"
USE_CHINA_APT_MIRROR="${USE_CHINA_APT_MIRROR:-true}"
# Build using the host's Docker context (for example Colima). The deployment
# image does not need a Docker CLI or the Docker CE APT repository.
PYPI_INDEX_URL="${PYPI_INDEX_URL:-https://mirrors.aliyun.com/pypi/simple}"
PYPI_TRUSTED_HOST="${PYPI_TRUSTED_HOST:-mirrors.aliyun.com}"
UV_INDEX_URL="${UV_INDEX_URL:-${PYPI_INDEX_URL}}"
# Aliyun's PyPI mirror omits upload-time metadata for some files; frozen uv.lock keeps versions pinned.
DISABLE_UV_EXCLUDE_NEWER_FOR_MIRROR="${DISABLE_UV_EXCLUDE_NEWER_FOR_MIRROR:-true}"
IMAGE_TAG_FILE="${IMAGE_TAG_FILE:-/tmp/airflow-source-image-tags.env}"

AIRFLOW_IMAGE="${AIRFLOW_IMAGE_REPO}:${AIRFLOW_IMAGE_TAG}"
DOCKER_CONTEXT_FILES_DIR="${REPO_ROOT}/docker-context-files"
PIP_CONF_PATH="${DOCKER_CONTEXT_FILES_DIR}/pip.conf"
PIP_CONF_BACKUP=""
PIP_CONF_CREATED="false"

# shellcheck source=deploy/helm/docker-preflight.sh
source "${SCRIPT_DIR}/docker-preflight.sh"
ensure_docker_environment

if [[ "${USE_CHINA_APT_MIRROR}" == "true" ]]; then
    MARIADB_REPOSITORY_URL="${MARIADB_REPOSITORY_URL-https://mirrors.aliyun.com/mariadb/repo/10.11/debian}"
    APT_MIRROR_CMD="sed -i 's|http://deb.debian.org/debian-security|https://mirrors.aliyun.com/debian-security|g; s|http://deb.debian.org/debian|https://mirrors.aliyun.com/debian|g' /etc/apt/sources.list /etc/apt/sources.list.d/*.sources 2>/dev/null || true"
else
    MARIADB_REPOSITORY_URL="${MARIADB_REPOSITORY_URL-}"
    APT_MIRROR_CMD=""
fi

cleanup_generated_pip_conf() {
    if [[ "${PIP_CONF_CREATED}" == "true" ]]; then
        rm -f "${PIP_CONF_PATH}"
    elif [[ -n "${PIP_CONF_BACKUP}" && -f "${PIP_CONF_BACKUP}" ]]; then
        mv "${PIP_CONF_BACKUP}" "${PIP_CONF_PATH}"
    fi
}

prepare_pip_conf() {
    mkdir -p "${DOCKER_CONTEXT_FILES_DIR}"
    if [[ -f "${PIP_CONF_PATH}" ]]; then
        PIP_CONF_BACKUP="$(mktemp "${PIP_CONF_PATH}.backup.XXXXXX")"
        cp "${PIP_CONF_PATH}" "${PIP_CONF_BACKUP}"
    else
        PIP_CONF_CREATED="true"
    fi

    cat >"${PIP_CONF_PATH}" <<EOF
[global]
index-url = ${PYPI_INDEX_URL}
trusted-host = ${PYPI_TRUSTED_HOST}
disable-pip-version-check = true
EOF
}

BUILD_LOG="$(mktemp)"
trap 'rm -f "${BUILD_LOG}"; cleanup_generated_pip_conf' EXIT
prepare_pip_conf

cat >"${IMAGE_TAG_FILE}" <<EOF
AIRFLOW_IMAGE_REPO=${AIRFLOW_IMAGE_REPO}
AIRFLOW_IMAGE_TAG=${AIRFLOW_IMAGE_TAG}
AIRFLOW_IMAGE=${AIRFLOW_IMAGE}
PYPI_INDEX_URL=${PYPI_INDEX_URL}
UV_INDEX_URL=${UV_INDEX_URL}
INSTALL_DOCKER_CLI=false
MARIADB_REPOSITORY_URL=${MARIADB_REPOSITORY_URL}
DISABLE_UV_EXCLUDE_NEWER_FOR_MIRROR=${DISABLE_UV_EXCLUDE_NEWER_FOR_MIRROR}
EOF

echo "Building Airflow image from source"
echo "  repo:      ${AIRFLOW_IMAGE_REPO}"
echo "  tag:       ${AIRFLOW_IMAGE_TAG}"
echo "  image:     ${AIRFLOW_IMAGE}"
echo "  platform:  ${PLATFORM}"
echo "  frontend:  ${DOCKERFILE_FRONTEND}"
echo "  push:      ${PUSH_IMAGE}"
echo "  pypi:      ${PYPI_INDEX_URL}"
echo "  uv index:  ${UV_INDEX_URL}"
echo "  mariadb:   ${MARIADB_REPOSITORY_URL:-official default}"
echo "  uv cutoff: relax exclude-newer for mirror metadata = ${DISABLE_UV_EXCLUDE_NEWER_FOR_MIRROR}"
echo "  image Docker CLI: disabled"
echo "  tag file:  ${IMAGE_TAG_FILE}"
echo

build_args=(
    buildx build
    --progress=plain
    --build-arg "BUILDKIT_SYNTAX=${DOCKERFILE_FRONTEND}"
    --platform "${PLATFORM}"
    --build-arg AIRFLOW_INSTALLATION_METHOD=.
    --build-arg AIRFLOW_SOURCES_FROM=.
    --build-arg AIRFLOW_SOURCES_TO=/opt/airflow
    --build-arg "AIRFLOW_VERSION=${AIRFLOW_VERSION}"
    --build-arg "AIRFLOW_PYTHON_VERSION=${AIRFLOW_PYTHON_VERSION}"
    --build-arg "PIP_INDEX_URL=${PYPI_INDEX_URL}"
    --build-arg "PIP_TRUSTED_HOST=${PYPI_TRUSTED_HOST}"
    --build-arg "UV_INDEX_URL=${UV_INDEX_URL}"
    --build-arg "ADDITIONAL_PIP_INSTALL_FLAGS=--index-url ${PYPI_INDEX_URL} --trusted-host ${PYPI_TRUSTED_HOST}"
    --build-arg "DISABLE_UV_EXCLUDE_NEWER_FOR_MIRROR=${DISABLE_UV_EXCLUDE_NEWER_FOR_MIRROR}"
    --build-arg PYTHON_LTO=false
    --build-arg INSTALL_DOCKER_CLI=false
    --build-arg "MARIADB_REPOSITORY_URL=${MARIADB_REPOSITORY_URL}"
    --build-arg "DEV_APT_COMMAND=${APT_MIRROR_CMD}"
    --build-arg "RUNTIME_APT_COMMAND=${APT_MIRROR_CMD}"
    -t "${AIRFLOW_IMAGE}"
)

if [[ "${PUSH_IMAGE}" == "true" ]]; then
    build_args+=(--push)
else
    build_args+=(--load)
fi

build_args+=("${REPO_ROOT}")

build_with_network_retries() {
    local delay status
    local transient='unexpected EOF|: EOF|connection reset by peer|connection timed out|i/o timeout|TLS handshake timeout|context deadline exceeded|Client\.Timeout exceeded|temporary failure in name resolution'
    for delay in 5 10 20 0; do
        if docker "${build_args[@]}" 2>&1 | tee "${BUILD_LOG}"; then
            return 0
        else
            status=${PIPESTATUS[0]}
        fi
        # A logging failure must never cause a successful push to be repeated.
        if (( status == 0 )); then
            return 1
        fi
        if (( delay == 0 || status >= 128 )); then
            return "${status}"
        fi
        # Ignore earlier network warnings if the build ended with a permanent error.
        if tail -n 1 "${BUILD_LOG}" | grep -Ei 'unauthorized|denied|forbidden|context canceled' >/dev/null ||
            ! tail -n 25 "${BUILD_LOG}" | grep -Ei "${transient}" >/dev/null; then
            return "${status}"
        fi
        echo "Transient build network error. Retrying in ${delay}s with the same image tag." >&2
        sleep "${delay}"
    done
}

build_with_network_retries

echo
echo "Airflow image is ready: ${AIRFLOW_IMAGE}"
echo "Image tag variables were written to ${IMAGE_TAG_FILE}"
