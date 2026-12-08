#!/usr/bin/env bash
# Run a compiled release-mode gateway unit-test binary, never cargo itself.
# Each mode uses the same binary and runs in a new process.
set -euo pipefail
if [[ $# -ne 2 ]]; then
  echo "usage: $0 <release-test-binary> <new-output-directory>" >&2
  exit 2
fi
bench_binary="$1"
bench_output="$2"
[[ -x "$bench_binary" ]] || { echo "test binary is not executable" >&2; exit 2; }
[[ ! -e "$bench_output" ]] || { echo "output directory already exists" >&2; exit 2; }
mkdir -p "$bench_output"
{
  date -u
  uname -a
  git rev-parse HEAD
  shasum -a 256 "$bench_binary"
  echo "warmup_seconds=2 sample_seconds=8 repeats=6 backgrounds=0,100000"
  echo "4 bulk clients, 2 latency clients (1ms pause), 2 churn clients (10ms pause), 4 scrapers, 4 Tokio workers"
} > "$bench_output/config.txt"
if [[ "$(uname -s)" == Darwin ]]; then
  time_args=(-l)
else
  time_args=(-v)
fi
round=0
# Every mode occupies every position twice. Background order also alternates.
for order in \
  'counters registered sampled' \
  'sampled registered counters' \
  'registered sampled counters' \
  'counters sampled registered' \
  'sampled counters registered' \
  'registered counters sampled'; do
  round=$((round+1))
  backgrounds='0 100000'
  if (( round % 2 == 0 )); then backgrounds='100000 0'; fi
  for background in $backgrounds; do
    for mode in $order; do
      name="round-$round-background-$background-$mode"
      set +e
      ADX_SAMPLER_BENCH_MODE="$mode" ADX_SAMPLER_BENCH_BACKGROUND="$background" \
        ADX_SAMPLER_BENCH_SECONDS=8 /usr/bin/time "${time_args[@]}" \
        "$bench_binary" common::traffic::sampling_bench::traffic_sampler_ab \
        --exact --ignored --nocapture --test-threads=1 > "$bench_output/$name.log" 2>&1
      status=$?
      set -e
      echo "$name=$status" >> "$bench_output/exit-codes"
      if (( status != 0 )); then
        echo "FAILED $name; see $bench_output/$name.log" >&2
        exit "$status"
      fi
      # Store the complete machine-readable measurement, without Cargo output.
      awk '/SAMPLER_AB / { sub(/^.*SAMPLER_AB /, ""); print }' \
        "$bench_output/$name.log" >> "$bench_output/results.jsonl"
      echo "completed $name"
      sleep 1
    done
  done
done
