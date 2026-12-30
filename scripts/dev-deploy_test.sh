#!/bin/bash
# Offline orchestration tests. Infrastructure functions and external tools are
# stubbed; the real main, gateway Helm argument builder, and dispatcher run.
set -euo pipefail

TEST_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ "${1:-}" == "--case" ]]; then
    source "${TEST_SCRIPT_DIR}/dev-deploy.sh"
    FIXTURE_ROOT="$(mktemp -d)"
    trap 'rm -rf "${FIXTURE_ROOT}"' EXIT
    mkdir "${FIXTURE_ROOT}/scripts"
    ln -s "${REPO_ROOT}/test" "${FIXTURE_ROOT}/test"
    ln -s "${REPO_ROOT}/charts" "${FIXTURE_ROOT}/charts"
    for script in dev-deploy.sh dev-deploy-dispatcher.sh dev-common.sh; do
        ln -s "${TEST_SCRIPT_DIR}/${script}" "${FIXTURE_ROOT}/scripts/${script}"
    done
    REPO_ROOT="${FIXTURE_ROOT}"

    record() { printf '%s\n' "$*" >> "${TEST_LOG}"; }
    command() {
        if [[ "${1:-}" == "-v" && "${2:-}" == "${MISSING_TOOL:-}" ]]; then
            return 1
        fi
        builtin command "$@"
    }
    docker() {
        # Prerequisite queries are not mutations.
        if [[ "$1" == info ]]; then
            [[ "${DOCKER_DOWN:-false}" != true ]]
            return
        fi
        record "docker $*"
        if [[ "${1:-} ${2:-}" == 'buildx version' ]]; then
            [[ "${BUILDX_MISSING:-false}" != true ]]
            return
        fi
        if [[ "${1:-} ${2:-} ${3:-}" == 'buildx imagetools inspect' ]]; then
            [[ "${RESOLVE_FAIL:-false}" != true ]] || return 1
            printf '%s' "${MOCK_DIGEST:-sha256:62a3e78320b0423c3c2ed327e6b870f786c3daf48f81a34f9e0332c80905663c}"
        fi
    }
    podman() { record "podman $*"; }
    kind() {
        record "kind $*"
        printf '%s\n' "${KIND_CLUSTER_NAME:-batch-gateway-dev}"
    }
    kubectl() {
        record "kubectl $*"
        case "$*" in
            'get pods '*)
                local arg release
                for arg in "$@"; do
                    if [[ "${arg}" == app.kubernetes.io/instance=* ]]; then
                        release="${arg#*=}"
                        release="${release%%,*}"
                    fi
                done
                printf '{"items":[{"metadata":{"name":"%s-pod"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}\n' "${release}"
                ;;
            'get pod '*'.imageID}')
                printf '%s\n' "${RUNTIME_IMAGE_ID:-${DISPATCHER_IMAGE}}"
                ;;
            'get pod '*'.image}')
                printf '%s\n' "${RUNTIME_IMAGE:-${DISPATCHER_IMAGE}}"
                ;;
            'get configmap '*)
                printf '%s\n' 'vllm-sim' # Scrape job already exists.
                ;;
            'get service '*)
                printf '%s\n' '{"metadata":{"namespace":"default"},"spec":{"selector":{"app":"redis"},"ports":[{"name":"redis","protocol":"TCP","port":6379,"targetPort":6379}]}}'
                ;;
            'apply -f -')
                builtin command jq -e '.kind == "Service" and .metadata.name == "redis-master-nodeport" and .metadata.namespace == "default" and .spec.type == "NodePort" and .spec.selector == {"app":"redis"} and .spec.ports == [{"name":"redis","protocol":"TCP","port":6379,"targetPort":6379,"nodePort":30479}]' >/dev/null
                ;;
        esac
    }
    helm() {
        record "helm $*"
        if [[ "$1" == status ]]; then
            [[ "${EXISTING_RELEASE:-false}" == true ]]
            return
        fi
        if [[ "$1 $2" == 'get values' ]]; then
            printf '%s\n' '{"processor":{"config":{"modelGateways":{"old":{}},"globalInferenceGateway":{},"asyncDispatch":{"models":{"old":{}}}}}}'
        fi
    }
    jq() {
        record "jq $*"
        builtin command jq "$@"
    }
    nc() { record "nc $*"; }
    make() { record "make $*"; }
    export -f record command docker podman kind kubectl helm jq nc make

    require_log() {
        if ! grep -Fq -- "$1" "${TEST_LOG}"; then
            printf 'missing expected call: %s\n' "$1" >&2
            exit 1
        fi
    }

    if [[ "${GIE_TEST_MODE:-}" == oci || "${GIE_TEST_MODE:-}" == local ]]; then
        if [[ "${GIE_TEST_MODE}" == local ]]; then
            ROUTER_REPO="${FIXTURE_ROOT}/router"
            mkdir -p "${ROUTER_REPO}/config/charts/llm-d-router-standalone"
        fi
        install_gie_crds
        install_gie_epp vllm-sim sim-model

        if [[ "${GIE_TEST_MODE}" == local ]]; then
            expected_router_crd_base="${ROUTER_REPO}/config/crd/bases"
            expected_chart_ref="${ROUTER_REPO}/config/charts/llm-d-router-standalone"
            require_log "helm dependency build ${expected_chart_ref}"
            require_log "helm install epp-sim-model ${expected_chart_ref} --namespace ${NAMESPACE}"
        else
            expected_router_crd_base="https://raw.githubusercontent.com/llm-d/llm-d-router/${ROUTER_CRD_REF}/config/crd/bases"
            expected_chart_ref="oci://ghcr.io/llm-d/charts/llm-d-router-standalone"
            require_log "helm install epp-sim-model ${expected_chart_ref} --version ${ROUTER_CHART_VERSION} --namespace ${NAMESPACE}"
        fi
        require_log "kubectl apply -f https://raw.githubusercontent.com/kubernetes-sigs/gateway-api-inference-extension/${GIE_VERSION}/config/crd/bases/inference.networking.k8s.io_inferencepools.yaml"
        require_log "kubectl apply -f ${expected_router_crd_base}/llm-d.ai_inferenceobjectives.yaml"
        require_log "kubectl apply -f ${expected_router_crd_base}/llm-d.ai_inferencemodelrewrites.yaml"
        require_log '--set router.monitoring.prometheus.auth.enabled=false --set router.proxy.presets.envoy.configMap.name=envoy-sim-model'
        require_log '--set router.modelServers.matchLabels.app=vllm-sim --set router.epp.resources.requests.cpu=100m'
        require_log '--set router.epp.resources.limits.memory=512Mi --set router.proxy.resources.requests.cpu=100m --set router.proxy.resources.requests.memory=128Mi'
        exit
    fi

    # No builds, certificates, real infrastructure, or HTTP calls. Keep main's
    # orchestration and both scripts' actual Helm commands under test.
    for fn in build_images pull_images ensure_cluster install_exchange install_postgresql \
        create_secret create_tls_secret install_seaweedfs create_pvc load_images \
        install_jaeger install_prometheus install_grafana install_vllm_sim \
        install_gie_crds install_gie_epp create_inference_objectives install_media_echo \
        verify_deployment create_nodeport_services print_usage; do
        eval "${fn}() { record '${fn}' \"\$@\"; }"
    done

    if [[ "${STANDALONE:-false}" == true ]]; then
        bash "${REPO_ROOT}/scripts/dev-deploy-dispatcher.sh"
    else
        main
        [[ "${IMAGE_TAG}" == gateway-test ]]
    fi
    exit
fi

TEST_TMP="$(mktemp -d)"
trap 'rm -rf "${TEST_TMP}"' EXIT
FAILURES=0

run_case() {
    local name="$1" expected="$2"
    shift 2
    local status=0
    TEST_LOG="${TEST_TMP}/calls"
    : > "${TEST_LOG}"
    env -i PATH="${PATH}" HOME="${HOME}" TEST_LOG="${TEST_LOG}" \
        IMAGE_TAG=gateway-test DISPATCHER_IMAGE=localhost:5000/async:dispatcher-test \
        "$@" bash "${BASH_SOURCE[0]}" --case > "${TEST_TMP}/output" 2>&1 || status=$?
    if [[ "${expected}" == ok && "${status}" == 0 ]]; then
        printf 'ok   - %s\n' "${name}"
    elif [[ "${expected}" == runtime-digest-error && "${status}" != 0 ]] && \
        grep -Fq 'expected digest sha256:' "${TEST_TMP}/output"; then
        printf 'ok   - %s (runtime verification rejected image)\n' "${name}"
    elif [[ "${expected}" == runtime-image-error && "${status}" != 0 ]] && \
        grep -Fq "image is ${RUNTIME_IMAGE_EXPECTED_IN_ERROR}, expected " "${TEST_TMP}/output"; then
        printf 'ok   - %s (runtime verification rejected image)\n' "${name}"
    elif [[ "${expected}" == resolve-error || "${expected}" == invalid-digest-error || "${expected}" == buildx-error ]] && \
        [[ "${status}" != 0 ]] && \
        grep -Fq "$(case "${expected}" in
            resolve-error) echo 'Could not resolve DISPATCHER_IMAGE' ;;
            invalid-digest-error) echo 'DISPATCHER_IMAGE resolved to an invalid digest' ;;
            buildx-error) echo 'Resolving DISPATCHER_IMAGE requires Docker Buildx' ;;
        esac)" "${TEST_TMP}/output" && \
        ! grep -Fq 'ensure_cluster' "${TEST_LOG}"; then
        printf 'ok   - %s (before cluster work)\n' "${name}"
    elif [[ "${expected}" != ok && "${status}" != 0 ]] && \
        grep -Fq "${expected}" "${TEST_TMP}/output" && [[ ! -s "${TEST_LOG}" ]]; then
        printf 'ok   - %s (before any actions)\n' "${name}"
    else
        printf 'FAIL - %s (status %s)\n' "${name}" "${status}"
        cat "${TEST_TMP}/output" "${TEST_LOG}"
        FAILURES=$((FAILURES + 1))
    fi
}

assert_log() {
    if ! grep -Fq -- "$1" "${TEST_LOG}"; then
        printf 'FAIL - missing call: %s\n' "$1"
        FAILURES=$((FAILURES + 1))
    fi
}

assert_no_log() {
    if grep -Fq -- "$1" "${TEST_LOG}"; then
        printf 'FAIL - unexpected call: %s\n' "$1"
        FAILURES=$((FAILURES + 1))
    fi
}

for existing in false true; do
    run_case "default sync (existing release: ${existing})" ok EXISTING_RELEASE="${existing}"
    assert_log 'processor.config.dispatchMode=sync'
    assert_log 'processor.config.asyncDispatch=null'
    assert_log 'processor.config.modelGateways.sim-model.url=http://vllm-sim.default.svc.cluster.local:8000'
    assert_log 'processor.config.modelGateways.sim-model-b.url=http://vllm-sim-b.default.svc.cluster.local:8000'
    assert_no_log 'dispatcher'
    assert_no_log 'docker buildx imagetools inspect'

    run_case "explicit async (existing release: ${existing})" ok ENABLE_DISPATCHER=true EXISTING_RELEASE="${existing}"
    assert_log 'helm upgrade --install dispatcher '
    assert_log 'helm upgrade --install dispatcher-scrape '
    assert_log 'helm upgrade --install dispatcher-prom '
    assert_log 'oci://ghcr.io/llm-d/charts/llm-d-async --version v1.2.0'
    assert_log '--set-string ap.image.repository=localhost:5000/async --set-string ap.image.tag=dispatcher-test@sha256:62a3e78320b0423c3c2ed327e6b870f786c3daf48f81a34f9e0332c80905663c --set-string ap.imagePullPolicy=IfNotPresent'
    assert_log 'docker buildx imagetools inspect --format {{.Manifest.Digest}} localhost:5000/async:dispatcher-test'
    for release in dispatcher dispatcher-scrape dispatcher-prom; do
        assert_log "kubectl get pods --namespace default --selector app.kubernetes.io/instance=${release},app.kubernetes.io/name=llm-d-async --field-selector status.phase=Running -o json"
        assert_log "kubectl get pod ${release}-pod --namespace default -o jsonpath={.status.containerStatuses[?(@.name==\"llm-d-async\")].imageID}"
    done
    assert_log 'kubectl get service redis-master --namespace default -o json'
    assert_log 'jq --arg name redis-master-nodeport --argjson nodePort 30479'
    assert_log 'kubectl apply -f -'
    assert_log 'nc -z localhost 6399'
    assert_no_log 'kubectl port-forward svc/redis'
    assert_log '/test/e2e/dispatcher/processor-async-values.yaml'
    assert_log 'apiserver.image.tag=gateway-test'
    assert_log 'processor.image.tag=gateway-test'
    assert_log 'gc.image.tag=gateway-test'
    assert_no_log 'processor.config.dispatchMode=sync'
    assert_no_log 'processor.config.modelGateways.'
    assert_no_log 'helm get values'
    # Exactly one gateway install/upgrade, after all dispatcher Helm calls.
    if ! awk '/^helm (install|upgrade) batch-gateway / { gateway++; if (dispatchers != 3) exit 1 }
        /^helm upgrade --install dispatcher/ { dispatchers++ }
        END { if (gateway != 1) exit 1 }' "${TEST_LOG}"; then
        printf 'FAIL - dispatcher/gateway Helm order or count\n'
        FAILURES=$((FAILURES + 1))
    fi
    if [[ "${existing}" == true ]]; then
        assert_log 'helm upgrade batch-gateway ./charts/batch-gateway --reset-values'
    else
        assert_log 'helm install batch-gateway ./charts/batch-gateway'
    fi

done

DIGEST=sha256:62a3e78320b0423c3c2ed327e6b870f786c3daf48f81a34f9e0332c80905663c
MEDIA_VALUES='/test/e2e/dispatcher/helm-values-media.yaml'
run_case 'all four releases use the same resolved main image' ok \
    ENABLE_DISPATCHER=true ENABLE_DISPATCHER_MEDIA=true DISPATCHER_IMAGE= \
    RUNTIME_IMAGE_ID="docker-pullable://ghcr.io/llm-d/llm-d-async@${DIGEST}"
assert_log 'install_media_echo'
assert_log "docker buildx imagetools inspect --format {{.Manifest.Digest}} ghcr.io/llm-d/llm-d-async:main"
for values in helm-values.yaml helm-values-scrape.yaml helm-values-prometheus.yaml helm-values-media.yaml; do
    assert_log "/test/e2e/dispatcher/${values} --set-string ap.image.repository=ghcr.io/llm-d/llm-d-async --set-string ap.image.tag=main@${DIGEST} --set-string ap.imagePullPolicy=IfNotPresent"
done
assert_log 'kubectl get pod dispatcher-media-pod --namespace default -o jsonpath={.status.containerStatuses[?(@.name=="llm-d-async")].imageID}'
assert_log '/test/e2e/dispatcher/processor-media-values.yaml'

run_case 'explicit DISPATCHER_IMAGE applies to media too' ok \
    ENABLE_DISPATCHER=true ENABLE_DISPATCHER_MEDIA=true
assert_log "${MEDIA_VALUES} --set-string ap.image.repository=localhost:5000/async --set-string ap.image.tag=dispatcher-test@${DIGEST}"

MEDIA_SOURCE="${TEST_TMP}/llm-d-async"
mkdir -p "${MEDIA_SOURCE}/charts/llm-d-async"
touch "${MEDIA_SOURCE}/charts/llm-d-async/Chart.yaml"
run_case 'DISPATCHER_SOURCE build runs in the media release too' ok \
    ENABLE_DISPATCHER=true ENABLE_DISPATCHER_MEDIA=true DISPATCHER_SOURCE="${MEDIA_SOURCE}"
assert_log "${MEDIA_VALUES} --set-string ap.image.repository=ghcr.io/llm-d/llm-d-async --set-string ap.image.tag=dev-local --set-string ap.imagePullPolicy=Never"
assert_no_log 'docker buildx imagetools inspect'

run_case 'registry resolution failure stops before cluster work' resolve-error \
    ENABLE_DISPATCHER=true RESOLVE_FAIL=true
run_case 'missing buildx rejected before cluster work' buildx-error \
    ENABLE_DISPATCHER=true BUILDX_MISSING=true
run_case 'invalid resolved digest stops before cluster work' invalid-digest-error \
    ENABLE_DISPATCHER=true MOCK_DIGEST=invalid
assert_no_log 'ensure_cluster'
for bad in "ghcr.io/llm-d/llm-d-async@${DIGEST}" 'ghcr.io/llm-d/llm-d-async:' 'localhost:5000/async'; do
    run_case "dispatcher image without a tag rejected: ${bad}" 'DISPATCHER_IMAGE must include a tag' \
        ENABLE_DISPATCHER=true DISPATCHER_IMAGE="${bad}"
done
for bad in 'x:t@' 'x:t@sha256:abc' "x:t@${DIGEST}@${DIGEST}" "x:t@${DIGEST^^}"; do
    run_case "malformed dispatcher digest rejected: ${bad}" 'DISPATCHER_IMAGE digest must be sha256:' \
        ENABLE_DISPATCHER=true DISPATCHER_IMAGE="${bad}"
done
run_case 'digest parsing preserves gateway image tag' ok \
    ENABLE_DISPATCHER=true \
    DISPATCHER_IMAGE="localhost:5000/async:v1.0.0@${DIGEST}" \
    RUNTIME_IMAGE_ID="docker-pullable://localhost:5000/async@${DIGEST}"
assert_log "--set-string ap.image.repository=localhost:5000/async --set-string ap.image.tag=v1.0.0@${DIGEST}"
assert_no_log 'docker buildx imagetools inspect'
assert_log 'apiserver.image.tag=gateway-test'
assert_log 'processor.image.tag=gateway-test'
assert_log 'gc.image.tag=gateway-test'

run_case 'runtime digest mismatch rejected' runtime-digest-error \
    ENABLE_DISPATCHER=true \
    DISPATCHER_IMAGE="localhost:5000/async:v1.0.0@${DIGEST}" \
    RUNTIME_IMAGE_ID='docker-pullable://localhost:5000/async@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
assert_no_log 'helm install batch-gateway '
assert_no_log 'helm upgrade batch-gateway '

# Same digest, different tag: what a chart that ignores the requested tag renders.
RUNTIME_IMAGE_EXPECTED_IN_ERROR="localhost:5000/async:v0.9.0@${DIGEST}"
run_case 'runtime image mismatch rejected' runtime-image-error \
    ENABLE_DISPATCHER=true \
    DISPATCHER_IMAGE="localhost:5000/async:v1.0.0@${DIGEST}" \
    RUNTIME_IMAGE="${RUNTIME_IMAGE_EXPECTED_IN_ERROR}" \
    RUNTIME_IMAGE_ID="docker-pullable://localhost:5000/async@${DIGEST}"
assert_no_log 'helm install batch-gateway '
assert_no_log 'helm upgrade batch-gateway '

run_case 'router EPP OCI wiring' ok GIE_TEST_MODE=oci
run_case 'router EPP local checkout wiring' ok GIE_TEST_MODE=local

run_case 'sync Router EPP' ok ENABLE_DISPATCHER=false ENABLE_GIE=true
assert_log 'processor.config.dispatchMode=sync'
assert_log 'processor.config.modelGateways.sim-model.url=http://epp-sim-model-epp.default.svc.cluster.local:8081'
assert_log 'processor.config.modelGateways.sim-model-b.url=http://epp-sim-model-b-epp.default.svc.cluster.local:8081'
assert_log 'processor.config.modelGateways.sim-model.inferenceObjective=batch-sheddable-sim-model'
assert_no_log 'dispatcher'

run_case 'standalone still reconfigures gateway' ok STANDALONE=true ENABLE_DISPATCHER=false
assert_log 'helm get values batch-gateway'
assert_log 'jq del(.processor.config.modelGateways, .processor.config.globalInferenceGateway, .processor.config.asyncDispatch)'
assert_log '--reset-values --values'
assert_log '/test/e2e/dispatcher/processor-async-values.yaml --wait'
assert_log 'kubectl config use-context kind-batch-gateway-dev'
assert_log 'kubectl rollout restart statefulset/batch-gateway-processor --namespace default'
assert_log 'kubectl rollout status statefulset/batch-gateway-processor --namespace default --timeout=60s'
assert_no_log 'deployment/batch-gateway-processor'

run_case 'combined GIE/async rejected' 'make dev-deploy-gie' ENABLE_DISPATCHER=true ENABLE_GIE=true
run_case 'invalid dispatcher flag rejected' 'must be true or false' ENABLE_DISPATCHER=typo
for setting in USE_KIND=false NAMESPACE=custom EXCHANGE_CLIENT_TYPE=valkey REDIS_RELEASE=custom \
    VLLM_SIM_NAME=custom VLLM_SIM_B_NAME=custom VLLM_SIM_MODEL=custom VLLM_SIM_B_MODEL=custom \
    JAEGER_NAME=custom PROMETHEUS_NAME=custom KIND_EXPERIMENTAL_PROVIDER=podman \
    DISPATCHER_SOURCE=/nonexistent; do
    run_case "async rejects ${setting}" 'ENABLE_DISPATCHER=false' ENABLE_DISPATCHER=true "${setting}"
    run_case "sync accepts ${setting}" ok ENABLE_DISPATCHER=false "${setting}"
done
for tool in jq nc docker; do
    run_case "async missing ${tool}" 'Missing required tools' ENABLE_DISPATCHER=true MISSING_TOOL="${tool}"
    run_case "sync preserves prerequisite check for ${tool}" ok ENABLE_DISPATCHER=false MISSING_TOOL="${tool}"
done
run_case 'async Docker daemon unavailable' 'requires running Docker' ENABLE_DISPATCHER=true DOCKER_DOWN=true
run_case 'standalone rejects custom namespace early' 'ENABLE_DISPATCHER=false' STANDALONE=true NAMESPACE=custom
run_case 'standalone rejects GIE early' 'make dev-deploy-gie' STANDALONE=true ENABLE_GIE=true
run_case 'standalone rejects the SQL transport early' 'DISPATCHER_TRANSPORT=sql make dev-deploy' STANDALONE=true DISPATCHER_TRANSPORT=sql

if [[ "${FAILURES}" != 0 ]]; then
    printf '%s dev-deploy test(s) failed\n' "${FAILURES}"
    exit 1
fi
printf 'All dev-deploy tests passed. No cluster or network actions performed.\n'
