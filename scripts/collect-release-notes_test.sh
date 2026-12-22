#!/usr/bin/env bash
# Offline tests for collect-release-notes.sh. Git state is local and the gh CLI
# is stubbed, so no network or GitHub API access is required.

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET="${SCRIPT_DIR}/collect-release-notes.sh"
TEST_TMP="$(mktemp -d)"
trap 'rm -rf "$TEST_TMP"' EXIT
FAILURES=0

pass() { echo "ok   - $1"; }
fail() { echo "FAIL - $1"; FAILURES=$((FAILURES + 1)); }

setup_stub_gh() {
    STUB_DIR="${TEST_TMP}/bin"
    mkdir -p "$STUB_DIR"
    cat > "${STUB_DIR}/gh" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail

case "$3" in
    101)
        BODY=$'## Release note\n\n```release-note\nAdd feature A.\n```'
        URL="https://example.test/repo/pull/101"
        ;;
    102)
        BODY=$'## Release note\n\n```release-note\nNONE\n```'
        URL="https://example.test/repo/pull/102"
        ;;
    103)
        BODY="No release-note block."
        URL="https://example.test/repo/pull/103"
        ;;
    201)
        BODY=$'## Release note\n\n```release-note\nAdd feature B.\n\nSecond sentence.\n```'
        URL="https://example.test/repo/pull/201"
        ;;
    *)
        echo "unexpected PR number: $2" >&2
        exit 1
        ;;
esac

jq -cn \
    --arg body "$BODY" \
    --arg mergedAt "2026-12-22T12:00:00Z" \
    --arg url "$URL" \
    '{body: $body, mergedAt: $mergedAt, url: $url}'
STUB
    chmod +x "${STUB_DIR}/gh"
}

setup_repo() {
    REPO_DIR="${TEST_TMP}/repo"
    mkdir -p "$REPO_DIR"
    git -C "$REPO_DIR" init -q
    git -C "$REPO_DIR" config user.name "Test User"
    git -C "$REPO_DIR" config user.email "test@example.test"
    git -C "$REPO_DIR" config commit.gpgSign false

    commit() {
        printf '%s\n' "$2" > "${REPO_DIR}/$1"
        git -C "$REPO_DIR" add "$1"
        git -C "$REPO_DIR" commit -q -m "$3"
    }

    commit base.txt base "initial commit"
    git -C "$REPO_DIR" tag v1.0.0
    commit feature.txt feature "feat: add feature A (#101)"
    commit dependency.txt dependency "deps: update dependency (#102)"
    commit missing-note.txt missing "fix: no release-note block (#103)"
    git -C "$REPO_DIR" tag v1.1.0-rc1
    git -C "$REPO_DIR" tag v1.1.0

    commit feature-b.txt feature-b "feat: add feature B (#201)"
    git -C "$REPO_DIR" tag v1.2.0-rc1
}

run_collector() {
    (cd "$REPO_DIR" && PATH="${STUB_DIR}:${PATH}" "$TARGET" "$@")
}

setup_stub_gh
setup_repo

OUTPUT=$(run_collector v1.1.0 2>/dev/null)
if grep -Fq '## Highlights' <<<"$OUTPUT" \
    && grep -Fq '[#101](https://example.test/repo/pull/101): Add feature A.' <<<"$OUTPUT" \
    && ! grep -Fq '#102' <<<"$OUTPUT" \
    && ! grep -Fq '#103' <<<"$OUTPUT"; then
    pass "final release includes PR notes since the previous final tag"
else
    fail "final release includes PR notes since the previous final tag"
    printf '%s\n' "$OUTPUT"
fi

OUTPUT=$(run_collector v1.2.0-rc1 2>/dev/null)
if grep -Fq '[#201](https://example.test/repo/pull/201): Add feature B. Second sentence.' <<<"$OUTPUT" \
    && ! grep -Fq '#101' <<<"$OUTPUT" \
    && ! grep -Fq '#102' <<<"$OUTPUT" \
    && ! grep -Fq '#103' <<<"$OUTPUT"; then
    pass "pre-release boundary starts after the previous final tag"
else
    fail "pre-release boundary starts after the previous final tag"
    printf '%s\n' "$OUTPUT"
fi

OUTPUT=$(run_collector v1.1.0 v1.1.0-rc1 2>/dev/null)
if grep -Fq 'No user-facing release notes were declared.' <<<"$OUTPUT" \
    && ! grep -Fq '#101' <<<"$OUTPUT"; then
    pass "explicit previous tag controls the range"
else
    fail "explicit previous tag controls the range"
fi

if (cd "$REPO_DIR" && PATH="${STUB_DIR}:${PATH}" "$TARGET" no-such-tag >/dev/null 2>&1); then
    fail "missing tag is rejected"
else
    pass "missing tag is rejected"
fi

echo ""
if [[ "$FAILURES" -eq 0 ]]; then
    echo "✅ All collect-release-notes.sh tests passed!"
    exit 0
fi

echo "❌ ${FAILURES} collect-release-notes.sh test(s) failed"
exit 1
