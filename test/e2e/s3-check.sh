#!/bin/sh
set -eu

: "${KIVODB_E2E_ENDPOINT:?fixture endpoint required}"
: "${KIVODB_E2E_BUCKET:?fixture bucket required}"
: "${AWS_ACCESS_KEY_ID:?fixture access key required}"
: "${AWS_SECRET_ACCESS_KEY:?fixture secret required}"
: "${AWS_REGION:?fixture region required}"

scratch=$(mktemp -d)
object="${KIVODB_E2E_ENDPOINT}/${KIVODB_E2E_BUCKET}/rust-e2e/$(date +%s)-$(basename "$scratch")/CURRENT"
request() {
  status=$(curl --silent --show-error --connect-timeout 2 --max-time 5 \
    --aws-sigv4 "aws:amz:${AWS_REGION}:s3" \
    --user "${AWS_ACCESS_KEY_ID}:${AWS_SECRET_ACCESS_KEY}" \
    --dump-header "$scratch/headers" --output "$scratch/body" \
    --write-out '%{http_code}' "$@")
}
expect() {
  if [ "$status" != "$1" ]; then
    printf 'Expected HTTP %s, received %s\n' "$1" "$status" >&2
    cat "$scratch/body" >&2
    exit 1
  fi
}
cleanup() {
  result=$?
  trap - EXIT HUP INT TERM
  request --request DELETE "$object" || true
  rm -f "$scratch/body" "$scratch/headers"
  rmdir "$scratch"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' HUP TERM

# A running container is not proof that the S3 API accepts signed requests.
attempt=0
until request "${KIVODB_E2E_ENDPOINT}/" && [ "$status" = 200 ]; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 20 ]; then
    printf 'S3 readiness timed out\n' >&2
    exit 1
  fi
  sleep 1
done

request --request PUT "${KIVODB_E2E_ENDPOINT}/${KIVODB_E2E_BUCKET}"
case "$status" in 200|409) ;; *) expect 200 ;; esac
request "${KIVODB_E2E_ENDPOINT}/${KIVODB_E2E_BUCKET}"
expect 200

request --request PUT --header 'If-None-Match: *' --data-binary 'fixture-v1' "$object"
expect 200
etag=$(awk 'tolower($1) == "etag:" {gsub("\r", ""); print $2}' "$scratch/headers")
[ -n "$etag" ] || { printf 'Missing object ETag\n' >&2; exit 1; }

request --request PUT --header 'If-None-Match: *' --data-binary 'unexpected' "$object"
expect 412
request "$object"
expect 200
[ "$(cat "$scratch/body")" = fixture-v1 ]

request --request PUT --header "If-Match: $etag" --data-binary 'fixture-v2' "$object"
expect 200
request --request PUT --header "If-Match: $etag" --data-binary 'stale-write' "$object"
expect 412
request "$object"
expect 200
[ "$(cat "$scratch/body")" = fixture-v2 ]

request --request DELETE "$object"
expect 204
request "$object"
expect 404
printf 'S3 fixture passed: bucket, PUT/GET/DELETE, conditional create and ETag update.\n'
