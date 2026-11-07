# Local S3 test infrastructure

This fixture uses SeaweedFS 4.44, as in the Go reference repository. The Rust
tests use the production S3 adapter, Catalog, C=0 lifecycle, and local WAL.
A host-side HTTP proxy injects response loss after actual backend completion.
This does not verify nonempty checkpoint publication or AWS parity.

Requirements: Docker with Compose v2, a POSIX shell, Make, and the pinned Rust
toolchain. The first run
downloads SeaweedFS and the pinned curl image. The Dockerfile builds only the
signed S3 verification client.

## Commands

| Command | Effect |
| --- | --- |
| `make e2e` or `make e2e-rust` | Run the real Rust adapter and Catalog tests in an isolated fixture, then remove its containers and volumes. |
| `make e2e-s3` | Run only the signed shell infrastructure checks. No Rust acceptance evidence. |
| `make e2e-up` | Start and verify a persistent development fixture. |
| `make e2e-logs` | Show logs for the persistent fixture. |
| `make e2e-down` | Stop the persistent fixture and retain data. |
| `make e2e-clean` | Remove the persistent fixture and delete its test data. |

Run commands from the repository root. Automatic runs use separate project names,
volumes, networks, and ephemeral host ports. Logs remain in `tmp/s3-e2e/s3-e2e-*/`.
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

## Verification

The checker waits for authenticated S3 readiness with bounded requests and
attempts. It verifies bucket access, object round trips, conditional creation
with `If-None-Match: *`, ETag updates with `If-Match`, rejection of stale writes,
and object deletion. Every run uses a separate object prefix and removes its
probe object. A failed check returns a nonzero exit code.

The four Rust tests use unique `rust-e2e/<test-run>/` prefixes, explicit fixture
credentials, and temporary local WAL directories. They verify atomic conditions,
opaque version tokens, pinned reads, bounded sources, CREATE receipts, restart
fencing, missing authority rejection, and preparation capacity. Response-loss
tests cover confirmed and unresolved remote commits. A held response verifies
that preparation does not activate a table and caller cancellation does not
cancel accepted work. Close drains that work before releasing the WAL lock.

Ordinary `cargo test --locked` marks these four infrastructure tests as ignored.
Use `make e2e-rust` to execute them. Against an existing isolated fixture, use:

```sh
KIVODB_E2E_S3_ADDR=127.0.0.1:18334 cargo test --locked --test s3_catalog -- --ignored --test-threads=1
```

Catalog unit fault tests separately verify definite rejection and post-commit
activation failure. Neither the shell probe nor the unit doubles replace the
real Rust tests. The Catalog fixture also verifies native Put, Q winner publication,
ReadView retention across Close, and C=0 WAL-to-Q recovery with original results.
Nonempty checkpoint recovery and persisted-index loading remain separate gates.

## Checkpoint publication

The Rust suite also publishes local checkpoint artifacts through the production
S3 adapter. The proxy can target table CURRENT independently of Catalog CURRENT.
Lost, hidden, and held successful CAS replies exercise exact confirmation,
Unknown, canceled observers, Close, and fenced reopen with a newer WAL tail.
No shell probe substitutes for these Engine-to-adapter tests.

The runner excludes loopback hosts from inherited HTTP proxies. This keeps local
fixture traffic within the controlled fault proxy and does not change transport
retry policy or proxy routing for external endpoints.

The Rust fixture also verifies durable DROP with a committed response hidden,
fenced restart, and a canceled DROP observer while Close drains the real PUT.
The proxy uses blocking accepted sockets explicitly because Darwin can inherit
the listener's nonblocking mode. Conditional requests are still sent once.
