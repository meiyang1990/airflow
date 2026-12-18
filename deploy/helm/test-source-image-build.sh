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

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fixture="$(mktemp -d)"
trap 'rm -rf "${fixture}"' EXIT
mkdir -p "${fixture}/deploy/helm" "${fixture}/bin"
cp "${script_dir}/"{build-airflow-source-image,docker-preflight}.sh "${fixture}/deploy/helm/"
export PATH="${fixture}/bin:${PATH}" DOCKER_CONTEXT=test
export IMAGE_TAG_FILE="${fixture}/tags" AIRFLOW_IMAGE_TAG=retry-test
export CALLS="${fixture}/calls" DELAYS="${fixture}/delays"
unset DOCKERFILE_FRONTEND

cat >"${fixture}/bin/docker" <<'STUB'
#!/usr/bin/env bash
case "$*" in
    "buildx version"|info) exit 0 ;;
    "buildx build "*) echo "$*" >>"${CALLS}" ;;
    *) exit 99 ;;
esac
case "${SCENARIO}:$(wc -l <"${CALLS}" | tr -d ' ')" in
    recover:1) echo 'ERROR: failed to do request: Head "https://registry/v2/": EOF' >&2 ;;
    recover:2) echo 'ERROR: read: connection reset by peer' >&2 ;;
    recover:3) echo 'ERROR: net/http: TLS handshake timeout' >&2 ;;
    exhaust:*) echo 'ERROR: dial tcp: i/o timeout' >&2 ;;
    denied:*) echo 'previous request: EOF' >&2; echo 'ERROR: denied: requested access to the resource is denied' >&2 ;;
    cancel:*) echo 'ERROR: unexpected EOF' >&2; exit 130 ;;
    *) exit 0 ;;
esac
exit 17
STUB
printf '%s\n' '#!/usr/bin/env bash' 'echo "$1" >>"${DELAYS}"' >"${fixture}/bin/sleep"
chmod +x "${fixture}/bin/"*

check_build() {
    export SCENARIO="$1"
    local status=0
    : >"${CALLS}"
    : >"${DELAYS}"
    bash "${fixture}/deploy/helm/build-airflow-source-image.sh" >"${fixture}/log" 2>&1 || status=$?
    [[ "${status}" == "$2" ]] || { cat "${fixture}/log"; return 1; }
    [[ "$(paste -sd, "${DELAYS}")" == "$3" ]]
    [[ $(wc -l <"${CALLS}") -eq "$4" ]]
    [[ $(sort -u "${CALLS}" | wc -l) -eq 1 ]]
    grep -q -- "$5" "${CALLS}"
    [[ ! -e "${fixture}/docker-context-files/pip.conf" ]]
    echo "PASS: $1"
}

export PUSH_IMAGE=true
check_build recover 0 5,10,20 4 --push
grep -Fq 'BUILDKIT_SYNTAX=ccr-2owfeef4-pub.cnc.bj.baidubce.com/airflow/dockerfile:1.4@sha256:' "${CALLS}"
check_build exhaust 17 5,10,20 4 --push
check_build denied 17 '' 1 --push
check_build cancel 130 '' 1 --push
export PUSH_IMAGE=false DOCKERFILE_FRONTEND=example.test/frontend:custom
check_build local 0 '' 1 --load
grep -Fq 'BUILDKIT_SYNTAX=example.test/frontend:custom' "${CALLS}"
