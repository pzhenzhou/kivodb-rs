#!/bin/sh
set -eu

mode=${1:-infrastructure}
case "$mode" in
  infrastructure|rust) ;;
  *) printf 'Usage: %s [infrastructure|rust]\n' "$0" >&2; exit 2 ;;
esac

cd "$(dirname "$0")/.."
checker=scripts/check-test-paths.py
analytics_filter=analytics_checkpoint_s3
mkdir -p tmp/s3-e2e
run_dir=$(mktemp -d "$PWD/tmp/s3-e2e/s3-e2e-XXXXXXXX")
project="kivodb-rs-$(basename "$run_dir" | tr '[:upper:]' '[:lower:]')"
# Automatic runs use an ephemeral host port and isolated Compose resources.
KIVODB_E2E_PORT=0
export KIVODB_E2E_PORT
compose() {
  docker compose -p "$project" -f test/e2e/compose.yaml "$@"
}
cleanup() {
  result=$?
  trap - EXIT HUP INT TERM
  compose logs --no-color > "$run_dir/compose.log" 2>&1 || true
  if ! compose down --volumes --remove-orphans; then
    printf 'Fixture cleanup failed for project %s\n' "$project" >&2
    result=1
  fi
  printf 'Fixture logs: %s/compose.log\n' "$run_dir"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' HUP TERM

compose up -d seaweedfs
compose run --build --rm --no-deps s3-check

if [ "$mode" = rust ]; then
  KIVODB_E2E_S3_ADDR=$(compose port seaweedfs 8333)
  export KIVODB_E2E_S3_ADDR
  cargo test --locked --test s3_catalog -- --list --ignored > "$run_dir/catalog-list.txt" 2> "$run_dir/catalog-list-build.log"
  cargo test --locked --lib -- --list --ignored > "$run_dir/lib-list.txt" 2> "$run_dir/lib-list-build.log"
  python3 "$checker" select --list "$run_dir/catalog-list.txt"
  python3 "$checker" select --list "$run_dir/lib-list.txt" --filter "$analytics_filter"
  # Keep loopback fixture traffic inside the deterministic fault proxy. An
  # inherited corporate/system proxy can otherwise inject unrelated failures.
  if ! NO_PROXY="${NO_PROXY:+$NO_PROXY,}127.0.0.1,localhost,::1" \
    no_proxy="${no_proxy:+$no_proxy,}127.0.0.1,localhost,::1" \
    cargo test --locked --test s3_catalog -- --ignored --test-threads=1 > "$run_dir/rust-tests.log" 2>&1; then
    cat "$run_dir/rust-tests.log"
    exit 1
  fi
  cat "$run_dir/rust-tests.log"
  python3 "$checker" select --list "$run_dir/catalog-list.txt" --log "$run_dir/rust-tests.log"
  if ! NO_PROXY="${NO_PROXY:+$NO_PROXY,}127.0.0.1,localhost,::1" \
    no_proxy="${no_proxy:+$no_proxy,}127.0.0.1,localhost,::1" \
    cargo test --locked --lib "$analytics_filter" -- --ignored --test-threads=1 --nocapture > "$run_dir/analytics-tests.log" 2>&1; then
    cat "$run_dir/analytics-tests.log"
    exit 1
  fi
  cat "$run_dir/analytics-tests.log"
  python3 "$checker" select --list "$run_dir/lib-list.txt" --filter "$analytics_filter" --log "$run_dir/analytics-tests.log"
fi
