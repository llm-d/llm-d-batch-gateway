#!/usr/bin/env bash
# Verify that the Helm chart dry run packages locally and never authenticates
# or publishes. All external tools are stubbed; this test uses no network.
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TEST_DIR=$(mktemp -d)
trap 'rm -rf "${TEST_DIR}"' EXIT

mkdir -p \
  "${TEST_DIR}/scripts" \
  "${TEST_DIR}/charts/batch-gateway" \
  "${TEST_DIR}/release" \
  "${TEST_DIR}/bin"
cp "${ROOT_DIR}/scripts/publish-helm-chart.sh" "${TEST_DIR}/scripts/"
touch "${TEST_DIR}/charts/batch-gateway/Chart.yaml"
touch "${TEST_DIR}/charts/batch-gateway/values.yaml"
touch "${TEST_DIR}/release/SHA256SUMS"

cat > "${TEST_DIR}/bin/yq" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
exit 0
EOF

cat > "${TEST_DIR}/bin/helm" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
case "${1:-}" in
  package)
    output_dir="${4:?missing package output directory}"
    mkdir -p "${output_dir}"
    printf 'chart archive' > "${output_dir}/batch-gateway-${CHART_VERSION}.tgz"
    ;;
  registry|push)
    echo "unexpected publishing command: helm $*" >&2
    exit 99
    ;;
  *)
    echo "unexpected helm command: $*" >&2
    exit 98
    ;;
esac
EOF
chmod +x "${TEST_DIR}/bin/yq" "${TEST_DIR}/bin/helm"

(
  cd "${TEST_DIR}"
  PATH="${TEST_DIR}/bin:${PATH}" \
    VERSION=v1.2.3 \
    DRY_RUN=true \
    ./scripts/publish-helm-chart.sh >/dev/null
)

grep -q 'batch-gateway-1.2.3.tgz' "${TEST_DIR}/release/SHA256SUMS"
test -f "${TEST_DIR}/release/batch-gateway-1.2.3.tgz"

echo 'ok   - Helm chart dry run packages and checksums without publishing'
