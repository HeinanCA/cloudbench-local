#!/usr/bin/env bash
# Smoke test: start the built binary on a free port and drive it with the aws CLI v2.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${CLOUDBENCH_BIN:-$ROOT/bin/cloudbench}"
WORK="$(mktemp -d)"
SERVER_PID=""

cleanup() {
  if [ -n "$SERVER_PID" ]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

fail() { echo "SMOKE FAIL: $*" >&2; exit 1; }

[ -x "$BIN" ] || fail "binary not found at $BIN (run 'make build')"
command -v aws >/dev/null || fail "aws CLI v2 not found"

export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_DEFAULT_REGION=us-east-1

# Port 0 asks the kernel for a free port; the server logs the one it got.
"$BIN" -addr 127.0.0.1:0 2>"$WORK/server.log" &
SERVER_PID=$!
ENDPOINT=""
for _ in $(seq 1 50); do
  ENDPOINT="$(sed -n 's/^cloudbench listening on //p' "$WORK/server.log")"
  [ -n "$ENDPOINT" ] && break
  kill -0 "$SERVER_PID" 2>/dev/null || fail "server exited: $(cat "$WORK/server.log")"
  sleep 0.1
done
[ -n "$ENDPOINT" ] || fail "server did not report an address"
echo "server up at $ENDPOINT"

awsc() { aws --endpoint-url "$ENDPOINT" --no-cli-pager "$@"; }

# --- SQS round trip ---
QUEUE_URL="$(awsc sqs create-queue --queue-name smoke --query QueueUrl --output text)"
awsc sqs send-message --queue-url "$QUEUE_URL" --message-body "hello smoke" >/dev/null
RECEIVED="$(awsc sqs receive-message --queue-url "$QUEUE_URL" --query 'Messages[0].[Body,ReceiptHandle]' --output text)"
BODY="$(printf '%s' "$RECEIVED" | cut -f1)"
HANDLE="$(printf '%s' "$RECEIVED" | cut -f2)"
[ "$BODY" = "hello smoke" ] || fail "SQS body mismatch: '$BODY'"
awsc sqs delete-message --queue-url "$QUEUE_URL" --receipt-handle "$HANDLE"
COUNT="$(awsc sqs get-queue-attributes --queue-url "$QUEUE_URL" --attribute-names All \
  --query 'Attributes.ApproximateNumberOfMessagesNotVisible' --output text)"
[ "$COUNT" = "0" ] || fail "expected 0 in-flight messages after delete, got $COUNT"
echo "sqs round trip OK"

# --- S3 round trip (random bytes, larger than one chunk) ---
head -c 300000 /dev/urandom >"$WORK/in.bin"
awsc s3api create-bucket --bucket smoke-bucket >/dev/null
awsc s3api put-object --bucket smoke-bucket --key dir/in.bin --body "$WORK/in.bin" >/dev/null
awsc s3api get-object --bucket smoke-bucket --key dir/in.bin "$WORK/out.bin" >/dev/null
cmp "$WORK/in.bin" "$WORK/out.bin" || fail "S3 object bytes differ"
awsc s3api get-object --bucket smoke-bucket --key dir/in.bin --range bytes=10-19 "$WORK/range.bin" >/dev/null
cmp <(dd if="$WORK/in.bin" bs=1 skip=10 count=10 2>/dev/null) "$WORK/range.bin" || fail "S3 range bytes differ"
KEYS="$(awsc s3api list-objects-v2 --bucket smoke-bucket --prefix dir/ --query 'Contents[].Key' --output text)"
[ "$KEYS" = "dir/in.bin" ] || fail "list-objects-v2 returned '$KEYS'"
awsc s3api delete-object --bucket smoke-bucket --key dir/in.bin
awsc s3api delete-bucket --bucket smoke-bucket
echo "s3 round trip OK"

echo "SMOKE PASS"
