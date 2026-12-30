#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=${1:?supply a new directory for NDJSON traces}
mkdir "$out"
export MINI_RAY_TRACE_DIR=$(cd "$out" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
"$here/apply.sh" "$tmp/repo"
cd "$tmp/repo"
timer=$(command -v timeout || command -v gtimeout)
"$timer" 300 cargo test --offline -p mini-ray-head --lib tla_capture:: -- --test-threads=1
for case in retry report_boundaries steal ordering exhaustion expiry lost_ack_retry lost_ack_zero; do
  test -s "$MINI_RAY_TRACE_DIR/$case.ndjson"
done
