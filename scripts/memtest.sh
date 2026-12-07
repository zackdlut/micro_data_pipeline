#!/usr/bin/env bash
# Hard memory-limit test: run pipelines inside a container capped at 128 MB with no swap.
#
#   bash scripts/memtest.sh            (or: make memtest)
#   LIMIT=96m bash scripts/memtest.sh  (tighter limit)
#   SKIP_BUILD=1 IMAGE=my-image bash scripts/memtest.sh   (reuse an image built elsewhere)
#
# Scenario 1: 1,000,000 synthetic records (~1 KB payload each, ~1 GB in total) through
#             field-mapper -> filter -> batch-aggregator -> file-sink.
# Scenario 2: 1,000,000 records into a deliberately slow sink (examples/plugins/slow_sink,
#             5 ms every 50 records, about 2 minutes): backpressure throttles ingestion.
# Scenario 3: unbounded source + slow sink (5 ms/record) for 10 s, then SIGTERM:
#             ingestion must be throttled to the sink rate and the drain must exit 0.
# A cgroup OOM kill shows up as exit code 137. The script prints the cgroup's peak memory.
set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE=${IMAGE:-pipeline-cli:memtest}
LIMIT=${LIMIT:-128m}
SLOW_SECONDS=${SLOW_SECONDS:-10}
SLOW_COUNT=${SLOW_COUNT:-1000000}

command -v docker >/dev/null || { echo "docker is not installed" >&2; exit 1; }
docker info >/dev/null 2>&1 || { echo "docker daemon is not reachable" >&2; exit 1; }

if [ -z "${SKIP_BUILD:-}" ]; then
  echo "==> building $IMAGE"
  BUILD_LOG=$(mktemp)
  if ! docker build -t "$IMAGE" . >"$BUILD_LOG" 2>&1; then
    tail -n 30 "$BUILD_LOG" >&2
    echo "docker build failed (full log: $BUILD_LOG). Behind a TLS-intercepting proxy, build the image" \
         "elsewhere and rerun with SKIP_BUILD=1 IMAGE=<image>." >&2
    exit 1
  fi
fi

# Peak memory of the container's cgroup (v2: memory.peak, v1: max_usage_in_bytes).
PEAK='p=$(cat /sys/fs/cgroup/memory.peak 2>/dev/null || cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes 2>/dev/null || echo 0); echo "cgroup memory peak: $((p / 1048576)) MB (limit '"$LIMIT"')"'

in_container() {
  docker run --rm --memory="$LIMIT" --memory-swap="$LIMIT" --entrypoint sh "$IMAGE" -c "$1"
}

status=0

echo "==> scenario 1: 1,000,000 records, ~1 KB each, memory limit $LIMIT"
in_container '
  pipeline-cli run --config examples/stress-1m.yaml \
      --set source.params.payload_bytes=1024 \
      --set sink.params.path=/tmp/out.jsonl --set dead_letter.params.path=/tmp/dlq.jsonl \
      --metrics-interval 5 > /tmp/run.log 2>&1
  code=$?
  grep -E "\"event\": \"(metrics|summary)\"" /tmp/run.log | cut -c1-220
  echo "exit code: $code, batches written: $(wc -l < /tmp/out.jsonl), dead letters: $(wc -l < /tmp/dlq.jsonl)"
  '"$PEAK"'
  exit $code
' || status=$?

echo "==> scenario 2: ${SLOW_COUNT} records into a slow sink, memory limit $LIMIT"
in_container '
  pipeline-cli run --source synthetic-source -p count='"$SLOW_COUNT"' -p seed=1 \
      --plugin-dir examples/plugins --sink slow-sink -p delay_ms=5 -p every=50 \
      --dead-letter dead-letter-sink -p path=/tmp/dlq.jsonl \
      --metrics-interval 10 > /tmp/run.log 2>&1
  code=$?
  grep -E "\"event\": \"(metrics|summary)\"|slow-sink received" /tmp/run.log | cut -c1-220
  echo "exit code: $code"
  '"$PEAK"'
  exit $code
' || status=$?

echo "==> scenario 3: slow sink backpressure for ${SLOW_SECONDS}s, then SIGTERM"
in_container '
  timeout --preserve-status -s TERM '"$SLOW_SECONDS"' \
      pipeline-cli run --config examples/slow-sink.yaml --metrics-interval 2 \
      --set dead_letter.params.path=/tmp/dlq.jsonl > /tmp/run.log 2>&1
  code=$?
  grep -E "\"event\": \"(metrics|summary)\"" /tmp/run.log | cut -c1-220
  echo "exit code after SIGTERM: $code"
  '"$PEAK"'
  exit $code
' || status=$?

if [ "$status" -ne 0 ]; then
  echo "FAILED (exit $status; 137 means the container was OOM-killed)" >&2
  exit "$status"
fi
echo "OK: all scenarios completed within $LIMIT"
