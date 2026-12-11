#!/usr/bin/env bash
# Patch the Helm chart for a git release tag, package it, append the chart digest
# to SHA256SUMS, and push the chart to GHCR as OCI.
#
# Required environment:
#   VERSION       Git tag (e.g. v1.0.0)
# Optional environment:
#   DRY_RUN       Set to true to package and checksum without publishing
#
# Required for publishing (DRY_RUN=false, the default):
#   GITHUB_TOKEN  Token for helm registry login to ghcr.io
#   GITHUB_ACTOR  Username for registry login (e.g. github.actor in Actions)
#
# Chart is always pushed to oci://ghcr.io/llm-d/charts (not configurable).
#
# Requires: helm, yq (mikefarah). Run after make package-release so release/ exists.
set -euo pipefail

VERSION="${VERSION:?VERSION is required (e.g. v1.0.0)}"
DRY_RUN="${DRY_RUN:-false}"
CHART_VERSION="${VERSION#v}"
export VERSION
export CHART_VERSION

if [[ "${DRY_RUN}" != "true" && "${DRY_RUN}" != "false" ]]; then
  echo "DRY_RUN must be either true or false" >&2
  exit 1
fi

HELM_OCI_REGISTRY='oci://ghcr.io/llm-d/charts'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

command -v yq >/dev/null 2>&1 || {
  echo "yq is required (https://github.com/mikefarah/yq)" >&2
  exit 1
}
command -v helm >/dev/null 2>&1 || {
  echo "helm is required" >&2
  exit 1
}

yq -i '.apiserver.image.tag = strenv(VERSION) | .processor.image.tag = strenv(VERSION) | .gc.image.tag = strenv(VERSION)' charts/batch-gateway/values.yaml
yq -i '.version = strenv(CHART_VERSION) | .appVersion = strenv(CHART_VERSION)' charts/batch-gateway/Chart.yaml

helm package charts/batch-gateway -d release/

(cd release && sha256sum "batch-gateway-${CHART_VERSION}.tgz" >> SHA256SUMS && cat SHA256SUMS)

if [[ "${DRY_RUN}" == "true" ]]; then
  echo "Dry run: Helm chart packaged and checksummed; registry publish skipped."
  exit 0
fi

: "${GITHUB_TOKEN:?GITHUB_TOKEN is required when DRY_RUN=false}"
: "${GITHUB_ACTOR:?GITHUB_ACTOR is required when DRY_RUN=false}"

echo "${GITHUB_TOKEN}" | helm registry login ghcr.io -u "${GITHUB_ACTOR}" --password-stdin
helm push "release/batch-gateway-${CHART_VERSION}.tgz" "${HELM_OCI_REGISTRY}"

echo "Helm chart published: ${HELM_OCI_REGISTRY}/batch-gateway:${CHART_VERSION}"
