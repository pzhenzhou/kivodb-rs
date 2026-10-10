#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
mkdir -p tmp
run_dir=$(mktemp -d "$PWD/tmp/s3-e2e-XXXXXXXX")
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
