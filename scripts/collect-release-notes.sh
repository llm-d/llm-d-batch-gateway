#!/usr/bin/env bash
# Collects user-facing release notes from merged PR bodies in a tag range.
#
# Usage: ./scripts/collect-release-notes.sh <tag> [previous-tag]
#
# The previous tag is optional. When omitted, the newest final release before
# <tag> is used. Pre-release tags are skipped as range boundaries so changes
# from an RC are included in the final release highlights.

set -euo pipefail

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    sed -n '2,8p' "$0"
    exit 0
fi

if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo "Usage: $0 <tag> [previous-tag]" >&2
    exit 2
fi

TAG="$1"
PREVIOUS_TAG="${2:-}"

if ! git rev-parse --verify "${TAG}^{commit}" >/dev/null 2>&1; then
    echo "Error: tag ${TAG} does not exist locally." >&2
    exit 1
fi

if [[ -n "$PREVIOUS_TAG" ]]; then
    if ! git rev-parse --verify "${PREVIOUS_TAG}^{commit}" >/dev/null 2>&1; then
        echo "Error: previous tag ${PREVIOUS_TAG} does not exist locally." >&2
        exit 1
    fi
else
    PREVIOUS_TAG=$(git tag --list 'v*' --sort=-v:refname | awk -v current="$TAG" '
        $0 == current { found = 1; next }
        found && $0 !~ /-/ { print; exit }
    ')
fi

RANGE="${PREVIOUS_TAG:+${PREVIOUS_TAG}..}${TAG}"
echo "Collecting release notes from ${RANGE}." >&2

mapfile -t PR_NUMBERS < <(
    git log --format=%s "$RANGE" \
        | grep -oE '\(#[0-9]+\)$' \
        | grep -oE '[0-9]+' \
        | sort -nu
)

if [[ ${#PR_NUMBERS[@]} -eq 0 ]]; then
    echo "No merged PRs found in ${RANGE}." >&2
    printf '## Highlights\n\n- No user-facing release notes were declared.\n'
    exit 0
fi

NOTES_FILE=$(mktemp)
trap 'rm -f "$NOTES_FILE"' EXIT

for pr in "${PR_NUMBERS[@]}"; do
    PR_JSON=$(gh pr view "$pr" --json body,mergedAt,url)
    BODY=$(printf '%s' "$PR_JSON" | jq -r '.body // ""' | tr -d '\r')
    MERGED_AT=$(printf '%s' "$PR_JSON" | jq -r '.mergedAt')
    URL=$(printf '%s' "$PR_JSON" | jq -r '.url')

    # shellcheck disable=SC2016
    NOTE=$(printf '%s' "$BODY" \
        | sed -n '/^```release-note/,/^```/p' \
        | sed '1d;$d' \
        | tr '\n' ' ' \
        | sed 's/[[:space:]]\+/ /g; s/^ //; s/ $//')

    if [[ -z "$NOTE" ]]; then
        echo "Warning: PR #${pr} has no release-note block; skipping it." >&2
        continue
    fi
    if [[ "${NOTE,,}" == "none" ]]; then
        continue
    fi

    printf '%s\t%s\t%s\t%s\n' "$MERGED_AT" "$pr" "$URL" "$NOTE" >> "$NOTES_FILE"
done

printf '## Highlights\n\n'
if [[ ! -s "$NOTES_FILE" ]]; then
    printf -- '- No user-facing release notes were declared.\n'
    exit 0
fi

sort -k1,1 "$NOTES_FILE" -o "$NOTES_FILE"
while IFS=$'\t' read -r _ PR URL NOTE; do
    printf -- '- [#%s](%s): %s\n' "$PR" "$URL" "$NOTE"
done < "$NOTES_FILE"
