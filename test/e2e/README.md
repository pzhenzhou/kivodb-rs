# Local S3 test infrastructure

This fixture uses SeaweedFS 4.44, as in the Go reference repository. It prepares
S3 infrastructure for future checkpoint tests. It does not test a Rust S3 adapter
or checkpoint implementation. No application container or Rust build is needed.

Requirements: Docker with Compose v2, a POSIX shell, and Make. The first run
downloads SeaweedFS and the pinned curl image. The Dockerfile builds only the
signed S3 verification client.

## Commands

| Command | Effect |
| --- | --- |
| `make e2e` or `make e2e-s3` | Start an isolated fixture, run S3 checks, and remove its containers and volumes. |
| `make e2e-up` | Start and verify a persistent development fixture. |
| `make e2e-logs` | Show logs for the persistent fixture. |
| `make e2e-down` | Stop the persistent fixture and retain data. |
| `make e2e-clean` | Remove the persistent fixture and delete its test data. |

Run commands from the repository root. Automatic runs use separate project names,
volumes, networks, and ephemeral host ports. Logs remain in `tmp/s3-e2e-*/`.
Cleanup runs after success, failure, or a handled termination signal. SIGKILL or
a Docker daemon failure can require manual cleanup of the reported project.

The persistent project defaults to `kivodb-rs-e2e`. Override it with
`E2E_PROJECT=kivodb-rs-mytest`. Use the same value for start, logs, and cleanup.
Set `KIVODB_E2E_PORT=18335` to select another persistent host port. Use
`SEAWEEDFS_IMAGE` only when explicitly testing another backend version.

## Connection settings

| Setting | Value |
| --- | --- |
| Host endpoint | `http://127.0.0.1:18334` |
| Compose network endpoint | `http://seaweedfs:8333` |
| Bucket | `kivodb-rs-tests` |
| Region | `us-east-1` |
| Access key | `kivodb-rs-dev` |
| Secret key | `local-test-only` |
| Addressing | Path style |

The port binds only to loopback. These credentials are for local test data.
The fixture uses its own volume and bucket, separate from the Go fixture.
The checker receives explicit fixture credentials, not host AWS credentials.

## Verification and checkpoint integration

The checker waits for authenticated S3 readiness with bounded requests and
attempts. It verifies bucket access, object round trips, conditional creation
with `If-None-Match: *`, ETag updates with `If-Match`, rejection of stale writes,
and object deletion. Every run uses a separate object prefix and removes its
probe object. A failed check returns a nonzero exit code.

Future Rust checkpoint tests should use a unique `rust-e2e/<test-run>/` object
prefix and a temporary local WAL/checkpoint directory. Keep the S3 endpoint and
credentials explicit. Add those tests when the object-store adapter and
checkpoint owner exist. The current `CURRENT` probe checks S3 conditional-write
behavior only; it does not validate manifest publication, recovery, or AWS parity.
