#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

STAMP="$(date +"%Y%m%d-%H%M%S")"
OUT_DIR="$ROOT_DIR/.benchmarks/$STAMP"
mkdir -p "$OUT_DIR"

INPROC_DIR="/tmp/fzykv-bench-inproc-$STAMP"
TCP_DIR="/tmp/fzykv-bench-tcp-$STAMP"
TCP_ADDR="127.0.0.1:4320"

if command -v tput >/dev/null 2>&1 && [ "${TERM:-}" != "dumb" ]; then
  BOLD="$(tput bold || true)"
  GREEN="$(tput setaf 2 || true)"
  BLUE="$(tput setaf 4 || true)"
  RED="$(tput setaf 1 || true)"
  RESET="$(tput sgr0 || true)"
else
  BOLD=""
  GREEN=""
  BLUE=""
  RED=""
  RESET=""
fi

log() {
  printf "%s%s%s\n" "$BLUE" "$1" "$RESET"
}

ok() {
  printf "%s%s%s\n" "$GREEN" "$1" "$RESET"
}

fail() {
  printf "%s%s%s\n" "$RED" "$1" "$RESET" >&2
}

run_and_log() {
  local name="$1"
  shift
  local log_file="$OUT_DIR/$name.log"
  log "${BOLD}==>${RESET} $name"
  printf "Command: %q " "$@" > "$log_file"
  printf "\n\n" >> "$log_file"
  if "$@" 2>&1 | tee -a "$log_file"; then
    ok "completed: $name"
  else
    fail "failed: $name"
    exit 1
  fi
}

run_json() {
  local name="$1"
  shift
  local json_file="$OUT_DIR/$name.json"
  local log_file="$OUT_DIR/$name.log"
  log "${BOLD}==>${RESET} $name"
  printf "Command: %q " "$@" > "$log_file"
  printf "\n\n" >> "$log_file"
  local output
  if output="$("$@" 2>&1)"; then
    printf "%s\n" "$output" | tee -a "$log_file"
    printf "%s\n" "$output" > "$json_file"
    ok "completed: $name"
  else
    printf "%s\n" "$output" | tee -a "$log_file" >&2
    fail "failed: $name"
    exit 1
  fi
}

cat <<EOF
${BOLD}fzykv benchmark harness${RESET}
output dir: $OUT_DIR
in-proc dir: $INPROC_DIR
tcp dir:    $TCP_DIR
tcp addr:   $TCP_ADDR
EOF

run_and_log cargo-test cargo test -q

run_json bench-prod-inproc \
  cargo run -q -p cli -- \
  --dir "$INPROC_DIR" \
  bench-prod \
  --mode inproc \
  --warmup-secs 2 \
  --run-secs 6 \
  --sample-windows 3 \
  --rounds 2 \
  --hot-batch 10 \
  --large-batch 5000 \
  --fsync-never

run_json bench-prod-tcp \
  cargo run -q -p cli -- \
  --dir "$TCP_DIR" \
  bench-prod \
  --mode tcp \
  --tcp-addr "$TCP_ADDR" \
  --warmup-secs 2 \
  --run-secs 6 \
  --sample-windows 3 \
  --rounds 2 \
  --hot-batch 10 \
  --large-batch 5000 \
  --fsync-never

run_json fozzy-doctor \
  fozzy doctor --deep --scenario tests/verification.release_gate.fozzy.json --runs 5 --seed 1337 --json

run_json fozzy-test \
  fozzy test --det --strict \
  tests/run.pass.fozzy.json \
  tests/kv.cas.fozzy.json \
  tests/kv.ttl.fozzy.json \
  tests/kv.backup_restore.fozzy.json \
  tests/verification.release_gate.fozzy.json \
  --json

run_json fozzy-run \
  fozzy run tests/verification.release_gate.fozzy.json --det --record "$OUT_DIR/bench.fozzy" --json

run_json fozzy-trace-verify \
  fozzy trace verify "$OUT_DIR/bench.fozzy" --strict --json

run_json fozzy-replay \
  fozzy replay "$OUT_DIR/bench.fozzy" --json

run_json fozzy-ci \
  fozzy ci "$OUT_DIR/bench.fozzy" --json

run_json fozzy-host-run \
  fozzy run tests/verification.release_gate.fozzy.json --proc-backend host --fs-backend host --http-backend host --json

cat <<EOF

${GREEN}${BOLD}All benchmark steps completed.${RESET}
Artifacts:
  $OUT_DIR

Key files:
  $OUT_DIR/bench-prod-inproc.json
  $OUT_DIR/bench-prod-tcp.json
  $OUT_DIR/fozzy-doctor.json
  $OUT_DIR/fozzy-test.json
  $OUT_DIR/bench.fozzy
EOF
