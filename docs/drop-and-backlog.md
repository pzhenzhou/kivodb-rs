# DROP and bounded write admission

## Durable name removal

Catalog owns DROP publication. `drop_table` takes a caller-known operation ID.
The normalized name and `if_exists` option define the request digest. A retry
with that ID returns the original receipt. An ID reused for a different request
or DDL kind fails. An absent name with `if_exists` produces a durable no-op
receipt with no history identity. Receipts use the configured retention period.

Catalog constructs and validates the next snapshot before sealing the table.
The snapshot removes the name and records its immutable definition, history,
DROP operation, publication identity, and retirement deadline. Catalog then
sets the runtime's pending-DROP barrier. Accepted Put work retains responsibility
for its original result. DROP does not wait for that work before publishing.

The CURRENT proposal retains the original bytes, condition, and publication ID.
A definite non-fencing rejection removes only its matching pending barrier.
Close cannot be undone. Unknown keeps the barrier and the original proposal.
An old CURRENT or a retry precondition failure is not rejection evidence.
`resolve_drop` resolves the exact proposal. Fenced startup reads authoritative
Catalog state before activation.

Confirmed publication removes the name and marks its runtime Dropped. New calls
through that handle fail. A new CREATE can use the name with fresh table and
history identities, subject to resource capacity. Accepted old tickets still
finish in the old history. Shared WAL Close is a database operation.

## Retirement and ownership

One service-owned worker drains dropped runtime work. It releases the runtime's
published roots after Close completes. Externally returned ReadViews and RunPins
retain their owners and block history retirement. Escaped Arrow arrays retain
their data independently. No remote garbage collection occurs.

Retirement requires confirmed DROP, completed local work, the persisted retention
deadline, released ReadView pins, and released WAL consumers. The worker persists
logical compaction and the retirement marker in one synced WAL batch. Physical
purge touches only that history backend. The executor then closes the retired
backend and releases its open-history slot. Permanent identity metadata prevents history reuse.
A retirement I/O failure quarantines the task and requires restart; it does not
infer success. Startup validates tombstones against WAL metadata, fences dropped
table CURRENT when retirement is pending, and resumes eligible cleanup. Missing
tombstoned WAL metadata is corruption, not a new database.

Live dropped runtimes continue to consume history slots until retirement. The
single cleanup lane can wait behind a slow accepted operation. Tombstones and
identity markers remain bounded by Catalog snapshot capacity; they do not expire
with DDL receipts. This implementation does not promise unlimited CREATE/DROP churn.
Close joins actual cleanup work but does not wait for a future retention deadline.

## Backlog policy

`common::config::BacklogConfig` is separate from governor settings. It is opt-in
through `backlog.enabled`. The disabled default preserves the previous admission
behavior. Enable and size this policy for a capacity-managed deployment. Neither
setting alone establishes unattended sustained-service acceptance.

Before assigning an operation ID, admission observes uncheckpointed logical
bytes, retained-view debt, complete result count, and optional per-history WAL usage.
High watermarks pause new acceptance. Admission resumes only after applicable
low watermarks are met. A pause requests maintenance even when regular byte and
interval triggers are not due. Unknown publication and terminal checkpoint
capacity errors remain separate barriers.

Each accepted request also reserves a conservative logical completion charge:
input memory twice, the Dynamic output bound, two WAL record bounds, per-row
metadata allowance, and fixed overhead. The charge remains until actual work
completion. Preparation verifies that the staged increase fits this charge
before WAL append. `pending_bytes` limits the sum of these charges per table.
Thus uncovered logical bytes cannot grow beyond `high_bytes + pending_bytes`
from newly accepted work after a high-watermark observation. This is not an
Arrow allocation permit or an RSS bound. Existing recovery debt can already be
above the high watermark and then blocks new acceptance immediately.

The result check includes accepted requests. Complete results never expire to
make room. Reaching result capacity requires explicit operator remediation or a
new history. Full checkpoint rewrite still has independent workspace, row, file,
object, and resident limits. A terminal impossible rewrite blocks admission;
restarting does not make its data smaller. Existing accepted results remain
resolvable from WAL and checkpoint recovery.

Optional WAL watermarks use per-history backend segment-span estimates sampled on the blocking
maintenance lane. Missing observations, observations older than three retry
intervals, and high usage pause admission. Zero disables this observation gate.
Backend preallocation, consumer retention, sampling delay, and
pending writes can exceed a watermark. This is not a filesystem quota or proof
that purge can reach the low watermark. A threshold below mandatory backend
metadata requires operator correction. Restart samples again before accepting.

`backlog_sample` reports pause reason, pending and peak charges, last WAL bytes,
and observation age. `maintenance_sample` reports Q/C lag, uncovered bytes and
ages, result capacity, retained-view debt, and reclaim progress. These samples
are observations, not an exported monitoring service.

## Delivery boundary

The acceptance and measurements are recorded in
[the delivery audit](../tmp/stage9-acceptance-audit.md) and
[the performance report](../tmp/stage9-performance.md).
Full rewrites and complete resident result history define a finite envelope.
The measured scenarios do not establish arbitrary table capacity, a hard RSS
limit, remote-only disaster recovery, SQL execution, or unattended operation.
SD1 remains a separate protocol/design task for incremental checkpoints, result
segments, and compaction.
