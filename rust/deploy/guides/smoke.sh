#!/usr/bin/env bash
# Submit a two-line batch and check its terminal state and downloaded results.
set -euo pipefail
: "${BASE_URL:?set BASE_URL to the forwarded API URL}"
: "${MODEL:?set MODEL to a model served by llm-d}"
: "${PROXY_TOKEN_FILE:?set PROXY_TOKEN_FILE to the token file}"
: "${WORK:?set WORK to a writable directory for the report and JSONL files}"
mkdir -p "$WORK"
chmod 700 "$WORK"
headers=$(mktemp)
trap 'rm -f "$headers"' EXIT
chmod 600 "$headers"
printf 'x-tenant-id: guide-test\nx-gateway-token: %s\n' "$(cat "$PROXY_TOKEN_FILE")" > "$headers"
api() { curl --fail-with-body --silent --show-error --max-time 120 --header "@$headers" "$@"; }
api "$BASE_URL/v1/files" > "$WORK/files.json"
jq -nc --arg model "$MODEL" 'range(2) | {
  custom_id: ("guide-" + tostring), method: "POST", url: "/v1/chat/completions",
  body: {model: $model, messages: [{role: "user", content: "Reply with hello."}], max_tokens: 32}
}' > "$WORK/input.jsonl"
api -F purpose=batch -F "file=@$WORK/input.jsonl;type=application/jsonl" \
    "$BASE_URL/v1/files" > "$WORK/upload.json"
input_id=$(jq -er .id "$WORK/upload.json")
jq -nc --arg id "$input_id" '{input_file_id: $id, endpoint: "/v1/chat/completions", completion_window: "24h"}' \
    > "$WORK/create.json"
api -H 'content-type: application/json' --data-binary "@$WORK/create.json" \
    "$BASE_URL/v1/batches" > "$WORK/batch.json"
batch_id=$(jq -er .id "$WORK/batch.json")
for _ in $(seq 1 150); do
    api "$BASE_URL/v1/batches/$batch_id" > "$WORK/batch.json"
    status=$(jq -er .status "$WORK/batch.json")
    case "$status" in
        completed) break ;;
        failed|expired|cancelled)
            cat "$WORK/batch.json"
            exit 1 ;;
    esac
    sleep 2
done
jq -e '.status == "completed" and .request_counts.total == 2 and .request_counts.completed == 2 and .request_counts.failed == 0' \
    "$WORK/batch.json" > /dev/null
output_id=$(jq -er .output_file_id "$WORK/batch.json")
api "$BASE_URL/v1/files/$output_id/content" > "$WORK/output.jsonl"
jq -se 'length == 2 and (map(.custom_id) | sort) == ["guide-0", "guide-1"] and all(.[]; .response.status_code == 200 and .error == null)' \
    "$WORK/output.jsonl" > /dev/null
printf 'Batch %s completed; report and outputs: %s\n' "$batch_id" "$WORK"
