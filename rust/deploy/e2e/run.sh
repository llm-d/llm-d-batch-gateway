#!/usr/bin/env bash
# The real-hardware e2e of the Rust batch gateway. Every command that talks to
# a cluster takes the kube context and namespace explicitly and prints each
# kubectl, helm and buildit call before running it.
#
#   run.sh build    --context C --build-namespace N --tag T
#   run.sh deploy   --context C --namespace N --transport redis|sql --image REF [--variant direct|gateway|audio] [--openshift] [--gateway-arch ARCH] [--pull-secret-from NS/NAME]
#   run.sh render   --namespace N --transport redis|sql [--variant direct|gateway|audio] [--openshift] [--gateway-arch ARCH] [--image REF]
#   run.sh status   --context C --namespace N
#   run.sh test     --context C --namespace N [--variant direct|gateway|audio] [--api-service NAME] [--local-port P] [--report PATH] [--lines N] [--scenario NAME]... [--skip-sdk] [--gcs-project P --gcs-name N]
#   run.sh teardown --context C --namespace N
#   run.sh delete-namespace --context C --namespace N
#   run.sh gcs-create --gcs-project P --gcs-name N
#   run.sh gcs-delete --gcs-project P --gcs-name N
#
# The direct variant (default) sends llm-d-async straight to the vllm Service.
# The gateway variant sends it through an Istio Gateway and the llm-d-router
# endpoint picker with flow control (release e2e-router), with Jaeger and span
# export on every hop; deploying one variant removes the other's pieces.
# The audio variant is the direct one with Whisper and llm-d-async's media
# transforms. gcs-create makes a private bucket and a service account that can
# only read it, both named N, and lets the caller sign as that account; test
# then also transcribes a signed GCS URL. gcs-delete removes both.
# --openshift drops the fixed UIDs its restricted security context refuses;
# --gateway-arch pins the gateway pods to nodes of the image's architecture.
# test runs every scenario of the variant unless --scenario names some.
# render prints every manifest deploy would apply, without a cluster. build
# pushes the image and prints its digest-pinned ref on the last stdout line.
# teardown deletes vLLM first so the GPU is released, then everything else the
# e2e created; the namespace stays until delete-namespace.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rust_root="$(cd "$here/../.." && pwd)"
chart="$here/../chart/batch-gateway"
manifests="$here/manifests"
readonly release="batch-gateway"
readonly router_release="e2e-router"
readonly router_chart="oci://ghcr.io/llm-d/charts/llm-d-router-gateway:v1.1.0@sha256:d9d95c9c41c8cc507dfd5f35d6cf969ea64f210f0e494503081de67f3a8e8ec6"
readonly inference_gateway="e2e-inference-gateway"
readonly part_of="app.kubernetes.io/part-of=batch-gateway-e2e"

usage() {
    sed -n '2,30p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

say() { printf '\n==> %s\n' "$*" >&2; }
run() {
    printf '+ %s\n' "$*" >&2
    "$@"
}

[[ $# -ge 1 ]] || usage
command="$1"
shift

context=""
namespace=""
build_namespace=""
tag=""
transport=""
variant="direct"
image=""
pull_secret_from=""
local_port="18000"
api_service="$release-api"
report="$rust_root/target/e2e/report.json"
lines="300"
scenarios=()
skip_sdk="false"
openshift="false"
gateway_arch=""
gcs_project=""
gcs_name=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --context) context="${2:-}"; shift 2 ;;
        --namespace) namespace="${2:-}"; shift 2 ;;
        --build-namespace) build_namespace="${2:-}"; shift 2 ;;
        --tag) tag="${2:-}"; shift 2 ;;
        --transport) transport="${2:-}"; shift 2 ;;
        --variant) variant="${2:-}"; shift 2 ;;
        --image) image="${2:-}"; shift 2 ;;
        --pull-secret-from) pull_secret_from="${2:-}"; shift 2 ;;
        --local-port) local_port="${2:-}"; shift 2 ;;
        --api-service) api_service="${2:-}"; shift 2 ;;
        --report) report="${2:-}"; shift 2 ;;
        --lines) lines="${2:-}"; shift 2 ;;
        --scenario) scenarios+=(--scenario "${2:-}"); shift 2 ;;
        --skip-sdk) skip_sdk="true"; shift ;;
        --openshift) openshift="true"; shift ;;
        --gateway-arch) gateway_arch="${2:-}"; shift 2 ;;
        --gcs-project) gcs_project="${2:-}"; shift 2 ;;
        --gcs-name) gcs_name="${2:-}"; shift 2 ;;
        *) usage ;;
    esac
done

require() {
    local name
    for name in "$@"; do
        if [[ -z "${!name}" ]]; then
            echo "$command needs --${name//_/-}" >&2
            exit 2
        fi
    done
}

kc() { run kubectl --context "$context" --namespace "$namespace" "$@"; }

check_variant() {
    case "$variant" in
        direct | gateway | audio) ;;
        *) echo "--variant must be direct, gateway or audio" >&2; exit 2 ;;
    esac
}

check_choices() {
    case "$transport" in
        redis | sql) ;;
        *) echo "--transport must be redis or sql" >&2; exit 2 ;;
    esac
    check_variant
}

# Print manifest $1, without fixed UIDs under --openshift.
manifest() {
    if [[ "$openshift" == "true" ]]; then
        sed -E '/^ +(runAsUser|runAsGroup|fsGroup): /d' "$1"
    else
        cat "$1"
    fi
}

# The vLLM and llm-d-async manifests of the variant and transport.
vllm_manifest() {
    case "$variant" in
        direct) echo "$manifests/vllm.yaml" ;;
        *) echo "$manifests/vllm-$variant.yaml" ;;
    esac
}
async_manifest() {
    case "$variant" in
        direct) echo "$manifests/llm-d-async-$transport.yaml" ;;
        *) echo "$manifests/llm-d-async-$variant-$transport.yaml" ;;
    esac
}

# The -f flags of the gateway release for the variant and transport.
gateway_values() {
    printf '%s\n' -f "$here/gateway/values-common.yaml" -f "$here/gateway/values-$transport.yaml"
    if [[ "$variant" != "direct" ]]; then
        printf '%s\n' -f "$here/gateway/values-$variant.yaml"
    fi
    if [[ "$openshift" == "true" ]]; then
        printf '%s\n' -f "$here/gateway/values-openshift.yaml"
    fi
    if [[ -n "$gateway_arch" ]]; then
        printf '%s\n' --set-string "nodeSelector.kubernetes\\.io/arch=$gateway_arch"
    fi
}

# The Helm --set flags that select image reference $1 (repo@sha256:..., repo:tag@sha256:... or repo:tag).
image_flags() {
    local ref="$1" repository digest="" tag_part=""
    if [[ "$ref" == *@* ]]; then
        repository="${ref%@*}"
        digest="${ref#*@}"
    else
        repository="$ref"
    fi
    if [[ "${repository##*/}" == *:* ]]; then
        tag_part="${repository##*:}"
        repository="${repository%:*}"
    fi
    printf '%s\n' --set-string "image.repository=$repository"
    if [[ -n "$digest" ]]; then
        printf '%s\n' --set-string "image.digest=$digest"
    elif [[ -n "$tag_part" ]]; then
        printf '%s\n' --set-string "image.tag=$tag_part"
    else
        echo "--image $ref has neither a tag nor a digest" >&2
        exit 2
    fi
}

cmd_build() {
    require context build_namespace tag
    say "build quay.io/wseaton/batch-gateway-rs:$tag on $context in namespace $build_namespace and push it"
    cd "$rust_root"
    run buildit build "quay.io/wseaton/batch-gateway-rs:$tag" \
        --kubecontext "$context" -n "$build_namespace" \
        -f difftest/Containerfile.rust -c .
}

cmd_deploy() {
    require context namespace transport image
    check_choices
    local flags values
    flags="$(image_flags "$image")"
    values="$(gateway_values)"

    if run kubectl --context "$context" get namespace "$namespace" >/dev/null 2>&1; then
        say "namespace $namespace exists in $context"
    else
        say "create namespace $namespace in $context"
        run kubectl --context "$context" create namespace "$namespace"
        run kubectl --context "$context" label namespace "$namespace" "$part_of"
    fi

    say "create missing secrets in $namespace"
    local secret_args=(--context "$context" --namespace "$namespace")
    if [[ -n "$pull_secret_from" ]]; then
        secret_args+=(--pull-secret-from "$pull_secret_from")
    fi
    run "$here/secrets.sh" "${secret_args[@]}"

    say "apply postgres and seaweedfs in $namespace"
    manifest "$manifests/postgres.yaml" | kc apply -f -
    kc apply -f "$manifests/seaweedfs.yaml"
    if [[ "$transport" == "redis" ]]; then
        say "apply redis in $namespace"
        manifest "$manifests/redis.yaml" | kc apply -f -
    fi

    if [[ "$variant" == "gateway" ]]; then
        say "apply jaeger, the Istio gateway and vllm without a Service in $namespace"
        kc delete service vllm --ignore-not-found
        kc apply -f "$manifests/jaeger.yaml" -f "$manifests/gateway.yaml" -f "$(vllm_manifest)"
        kc rollout status deployment/jaeger --timeout=5m
        say "install the endpoint picker release $router_release in $namespace"
        run helm upgrade --install "$router_release" "$router_chart" \
            --kube-context "$context" --namespace "$namespace" \
            -f "$here/router/values.yaml" --wait --timeout 10m
        kc wait --for=condition=Programmed "gateway/$inference_gateway" --timeout=5m
    else
        remove_gateway_variant
        say "apply vllm in $namespace"
        kc apply -f "$(vllm_manifest)"
    fi

    say "wait for postgres and seaweedfs"
    kc rollout status deployment/postgres --timeout=5m
    kc rollout status deployment/seaweedfs --timeout=5m
    if [[ "$transport" == "redis" ]]; then
        kc rollout status deployment/redis --timeout=5m
    fi

    say "create the bucket in $namespace"
    kc delete job seaweedfs-bucket --ignore-not-found
    kc apply -f "$manifests/seaweedfs-bucket.yaml"
    kc wait --for=condition=complete job/seaweedfs-bucket --timeout=5m

    say "wait for vllm (model download and load)"
    kc rollout status deployment/vllm --timeout=45m

    say "apply llm-d-async ($transport transport, $variant variant) in $namespace"
    kc apply -f "$(async_manifest)"
    kc rollout status deployment/llm-d-async --timeout=5m

    say "install the gateway release $release in $namespace"
    # shellcheck disable=SC2086
    run helm upgrade --install "$release" "$chart" \
        --kube-context "$context" --namespace "$namespace" \
        $values $flags --wait --timeout 10m
    kc get pods -o wide
}

# Delete the gateway variant's Jaeger, Istio gateway and endpoint picker.
remove_gateway_variant() {
    say "remove the gateway variant's pieces from $namespace, if any"
    run helm uninstall "$router_release" --kube-context "$context" --namespace "$namespace" --wait --ignore-not-found
    kc delete --ignore-not-found --wait=true -f "$manifests/gateway.yaml" -f "$manifests/jaeger.yaml"
}

cmd_render() {
    require namespace transport
    check_choices
    local flags="" values
    if [[ -n "$image" ]]; then
        flags="$(image_flags "$image")"
    fi
    values="$(gateway_values)"
    local file
    local files=("$manifests/postgres.yaml" "$manifests/seaweedfs.yaml" "$manifests/seaweedfs-bucket.yaml")
    if [[ "$transport" == "redis" ]]; then
        files+=("$manifests/redis.yaml")
    fi
    if [[ "$variant" == "gateway" ]]; then
        files+=("$manifests/jaeger.yaml" "$manifests/gateway.yaml")
    fi
    files+=("$(vllm_manifest)" "$(async_manifest)")
    for file in "${files[@]}"; do
        printf -- '---\n# Source: %s\n' "${file#"$rust_root"/}"
        manifest "$file"
    done
    if [[ "$variant" == "gateway" ]]; then
        helm template "$router_release" "$router_chart" --namespace "$namespace" -f "$here/router/values.yaml"
    fi
    # shellcheck disable=SC2086
    helm template "$release" "$chart" --namespace "$namespace" $values $flags
}

cmd_status() {
    require context namespace
    kc get deployments,pods,services,jobs -o wide
    kc get gateways.gateway.networking.k8s.io,httproutes.gateway.networking.k8s.io,inferencepools.inference.networking.k8s.io,inferenceobjectives.llm-d.ai
    run helm status "$release" --kube-context "$context" --namespace "$namespace" || true
    run helm status "$router_release" --kube-context "$context" --namespace "$namespace" || true
}

forward_pids=()

# Port-forward service $1 port $2 to 127.0.0.1:$3 in the background and wait
# until GET $4 on it answers.
forward() {
    local target="$1" remote="$2" local_port="$3" probe="$4"
    if curl -s -o /dev/null "http://127.0.0.1:$local_port/"; then
        echo "127.0.0.1:$local_port already answers; pick another --local-port" >&2
        exit 1
    fi
    printf '+ kubectl --context %s --namespace %s port-forward %s %s:%s\n' \
        "$context" "$namespace" "$target" "$local_port" "$remote" >&2
    kubectl --context "$context" --namespace "$namespace" \
        port-forward "$target" "$local_port:$remote" >/dev/null &
    forward_pids+=("$!")
    for _ in $(seq 1 30); do
        if curl -s -o /dev/null "http://127.0.0.1:$local_port$probe"; then
            return 0
        fi
        sleep 1
    done
    echo "port-forward of $target to 127.0.0.1:$local_port did not come up" >&2
    exit 1
}

stop_forwards() {
    local pid
    for pid in ${forward_pids[@]+"${forward_pids[@]}"}; do
        kill "$pid" 2>/dev/null || true
    done
}

# The gateway variant's preconditions: vLLM is reachable only through the
# InferencePool, and the pool fails closed.
check_gateway_path() {
    say "check that vllm has no Service and the pool fails closed"
    if kc get service vllm >/dev/null 2>&1; then
        echo "service/vllm exists: llm-d-async could bypass the gateway" >&2
        exit 1
    fi
    local mode
    mode="$(kc get "inferencepool.inference.networking.k8s.io/$router_release" \
        -o jsonpath='{.spec.endpointPickerRef.failureMode}')"
    if [[ "$mode" != "FailClose" ]]; then
        echo "InferencePool $router_release failureMode is '$mode', not FailClose" >&2
        exit 1
    fi
}

# Fail when the log of any e2e pod holds a signature listed in file $1.
search_logs() {
    local pod log found=0
    say "search the pod logs for signatures of the signed URLs used"
    if [[ ! -s "$1" ]]; then
        echo "no signature was recorded" >&2
        return 1
    fi
    for pod in $(kubectl --context "$context" --namespace "$namespace" get pods -o name); do
        if ! log="$(kubectl --context "$context" --namespace "$namespace" logs "$pod" --all-containers)"; then
            [[ -z "$(kubectl --context "$context" --namespace "$namespace" get "$pod" --ignore-not-found -o name)" ]] || return 1
            continue
        fi
        if grep -q -F -f "$1" <<<"$log"; then
            echo "$pod logged a signed URL" >&2
            found=1
        fi
    done
    return "$found"
}

# Run a command until it succeeds, for up to two minutes: IAM accepts a new
# service account and a new grant only after some seconds.
retry() {
    local error
    for _ in {1..24}; do
        if error="$("$@" 2>&1 >/dev/null)"; then return; fi
        sleep 5
    done
    echo "$error" >&2
    return 1
}

can_sign() {
    local directory status=0
    directory="$(mktemp -d)"
    echo probe >"$directory/in"
    gcloud iam service-accounts sign-blob "$directory/in" "$directory/out" --iam-account "$(gcs_account)" || status=$?
    rm -rf "$directory"
    return "$status"
}

gcs_account() { echo "$gcs_name@$gcs_project.iam.gserviceaccount.com"; }

cmd_gcs_create() {
    require gcs_project gcs_name
    local caller
    caller="$(gcloud config get-value account 2>/dev/null)"
    say "create private bucket gs://$gcs_name and service account $gcs_name in $gcs_project"
    run gcloud storage buckets create "gs://$gcs_name" --project "$gcs_project" \
        --uniform-bucket-level-access --public-access-prevention
    run gcloud storage buckets update "gs://$gcs_name" --update-labels=part-of=batch-gateway-e2e
    run gcloud iam service-accounts create "$gcs_name" --project "$gcs_project" --description "$part_of"
    say "let $gcs_name read the bucket and $caller sign as it"
    retry gcloud storage buckets add-iam-policy-binding "gs://$gcs_name" \
        --member "serviceAccount:$(gcs_account)" --role roles/storage.objectViewer
    retry gcloud iam service-accounts add-iam-policy-binding "$(gcs_account)" --project "$gcs_project" \
        --member "user:$caller" --role roles/iam.serviceAccountTokenCreator
    retry can_sign
}

cmd_gcs_delete() {
    require gcs_project gcs_name
    local label description
    label="$(gcloud storage buckets describe "gs://$gcs_name" --format 'value(labels.part-of)' 2>/dev/null || true)"
    if [[ "$label" == "batch-gateway-e2e" ]]; then
        run gcloud storage rm --recursive "gs://$gcs_name"
    else
        echo "gs://$gcs_name does not exist or was not created by gcs-create; not deleting it" >&2
    fi
    description="$(gcloud iam service-accounts describe "$(gcs_account)" --project "$gcs_project" --format 'value(description)' 2>/dev/null || true)"
    if [[ "$description" == "$part_of" ]]; then
        run gcloud iam service-accounts delete "$(gcs_account)" --project "$gcs_project" --quiet
    else
        echo "$(gcs_account) does not exist or was not created by gcs-create; not deleting it" >&2
    fi
}

cmd_test() {
    require context namespace
    check_variant
    local base_url="http://127.0.0.1:$local_port"
    kc get service "$api_service" >/dev/null
    trap stop_forwards EXIT

    say "port-forward service $api_service to $base_url"
    forward "service/$api_service" 8000 "$local_port" /health
    if [[ "$report" != /* ]]; then
        report="$PWD/$report"
    fi
    local acceptance_args=(--base-url "$base_url" --report "$report" --lines "$lines" --variant "$variant")
    acceptance_args+=(${scenarios[@]+"${scenarios[@]}"})
    if [[ "$variant" == "gateway" ]]; then
        check_gateway_path
        say "port-forward jaeger, the endpoint picker metrics, the inference gateway and llm-d-async metrics"
        forward service/jaeger 16686 "$((local_port + 1))" /
        forward "service/$router_release-epp" 9090 "$((local_port + 2))" /metrics
        forward "service/$inference_gateway-istio" 80 "$((local_port + 3))" /
        forward deployment/llm-d-async 9090 "$((local_port + 4))" /metrics
        acceptance_args+=(
            --jaeger-url "http://127.0.0.1:$((local_port + 1))"
            --epp-metrics-url "http://127.0.0.1:$((local_port + 2))/metrics"
            --inference-url "http://127.0.0.1:$((local_port + 3))"
            --async-metrics-url "http://127.0.0.1:$((local_port + 4))/metrics"
        )
    fi

    local signatures=""
    if [[ "$variant" == "audio" ]]; then
        skip_sdk="true"
        signatures="$(mktemp)"
        acceptance_args+=(--model openai/whisper-small --signatures "$signatures")
        if [[ -n "$gcs_name" ]]; then
            require gcs_project
            acceptance_args+=(--gcs-bucket "$gcs_name" --gcs-service-account "$(gcs_account)")
        fi
    fi

    local failed=0 proxy_token
    proxy_token="$(kc get secret e2e-proxy-token -o jsonpath='{.data.token}' | base64 --decode)"
    mkdir -p "$(dirname "$report")"
    say "acceptance test against $base_url, report $report"
    (cd "$here/acceptance" && E2E_PROXY_TOKEN="$proxy_token" run uv run python acceptance.py "${acceptance_args[@]}") || failed=1

    if [[ -n "$signatures" ]]; then
        search_logs "$signatures" || failed=1
        rm -f "$signatures"
    fi

    if [[ "$skip_sdk" != "true" ]]; then
        say "difftest SDK suite against $base_url"
        (cd "$rust_root/difftest/sdk" && \
            DIFFTEST_SDK_TARGETS="rust=$base_url" DIFFTEST_SDK_TENANT_HEADER=x-tenant-id \
            DIFFTEST_SDK_PROXY_TOKEN="$proxy_token" \
            run uv run pytest -k "not test_batch_runs_to_completion") || failed=1
    fi
    return "$failed"
}

cmd_teardown() {
    require context namespace
    say "delete vllm in $namespace first to release the GPU"
    kc delete deployment vllm --ignore-not-found --cascade=foreground --wait=true
    say "uninstall the gateway release $release from $namespace"
    run helm uninstall "$release" --kube-context "$context" --namespace "$namespace" --wait --ignore-not-found
    remove_gateway_variant
    say "delete the remaining e2e resources in $namespace"
    kc delete deployment,service,configmap,job,serviceaccount,secret -l "$part_of" --ignore-not-found --wait=true
}

cmd_delete_namespace() {
    require context namespace
    local label
    label="$(run kubectl --context "$context" get namespace "$namespace" \
        -o jsonpath='{.metadata.labels.app\.kubernetes\.io/part-of}')"
    if [[ "$label" != "batch-gateway-e2e" ]]; then
        echo "namespace $namespace was not created by run.sh deploy (no $part_of label); not deleting it" >&2
        exit 1
    fi
    say "delete namespace $namespace in $context"
    run kubectl --context "$context" delete namespace "$namespace" --wait=true
}

case "$command" in
    build) cmd_build ;;
    deploy) cmd_deploy ;;
    render) cmd_render ;;
    status) cmd_status ;;
    test) cmd_test ;;
    teardown) cmd_teardown ;;
    delete-namespace) cmd_delete_namespace ;;
    gcs-create) cmd_gcs_create ;;
    gcs-delete) cmd_gcs_delete ;;
    *) usage ;;
esac
