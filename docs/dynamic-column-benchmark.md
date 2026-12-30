# Dynamic column benchmark

> Looking for the general mixed-workload benchmark (`device-rich.toml`)? See [Benchmark](benchmark.md).

**Background compaction stayed enabled during warmup and all three load rounds** (`compaction.enabled = true`). KivoDB persisted single-path `Dynamic` updates (`UpdatePaths`) into subcolumn patches without rewriting untouched sibling attributes, compacted overlapping base Vortex files, and recorded **zero physical index pauses (0 µs)** and **zero advancing priority index pauses (0 µs)**.

The `dynamic-focus-path` benchmark passed all three rounds and all ten correctness checks on one AWS EC2 `m5.xlarge` with Amazon S3. At 12,000 write rows/s and 24 queries/s, all six dynamic analytical query families stayed at **23.9–66.1 ms p99**, and the selective full-document JSON detail query (`whole`, top 100 rows) had the highest query p99 at **258.9 ms** in `indexed` mode (**141.4 ms** in `wait_indexed` mode). The measurements come from `report.json` and `intervals.jsonl` for run `2fb80712-d0d7-40ad-afae-be9914307d84` at commit `4d9270a`.

## Scenario and dataset

The driver ran a wide-document event workload in one application process. It combined single-field `Dynamic` path updates (`$.dense`), full-row corrections, inserts, deletes, and seven dynamic SQL query families covering dense, sparse, missing, mixed-type, multi-attribute, `IN`-filtered, and selective JSON document reads.

- **Preload.** The driver loaded 3.00M rows in 117.9 s (25,450 rows/s). The data spans about 42.9 event-hours at 70,000 rows/event-hour. The generator models 100,000 devices with 20% hot skew, 200,000 active mutable keys, 256 sites and four event names (`view`, `action`, `request`, `error`).
- **Checkpoint and warmup.** The initial checkpoint took 14.7 s after write acknowledgement and left 56 base files. The driver completed 1,440 read-only queries in 60 s. No physical rewrites ran during warmup. The base file count stayed at 56.
- **Load.** Each round ran for 240 s at 24 queries/s. Writes increased from 0 to 6,000 to 12,000 rows/s. The rounds ended with 3.00M, 4.20M and 6.60M active rows. After the final drain, 135 base Vortex files remained. Of the 645 data files produced, 145 contained shredded fields. The engine recorded zero shredding workspace skips.
- **Write mix.** The driver used 16 writers and batches of 100 rows. It assigned 85% of batches to inserts (`Put` upserts), 10% to single-path `Dynamic` updates (`UpdatePaths` on `value.$.dense`, 16 B logical value per row without touching sibling attributes), 3% to full-row corrections that rewrite the full document and 2% to deletes.
- **Read mix.** Twelve readers ran seven SQL query families across 1-hour windows within a 24-hour lookback (`70%` hot window). The `indexed` and `real_time` modes use `Visibility::Indexed` and `Visibility::RealTime`. In `wait_indexed`, the client calls `await_queryable` on the latest committed write before it starts an indexed query. [Query SQL](#b-query-sql)

### Schema and 136-path `Dynamic` documents

The table ([dynamic-focus.sql](../test/bench/workloads/dynamic-focus.sql)) declares **6 top-level columns** (5 static columns plus 1 `Dynamic` `Variant` column).

```sql
CREATE TABLE dynamic_events (
    event_id BIGINT NOT NULL PRIMARY KEY,
    "timestamp" TIMESTAMP NOT NULL,
    device_id VARCHAR NOT NULL,
    site_id INT NOT NULL,
    event_name VARCHAR NOT NULL,
    value DYNAMIC NULL,
    KEY by_time ("timestamp"),
    KEY by_device (device_id)
) WITH (
    model = 'hybrid',
    bloom_keys = 'by_device'
) CLUSTER BY ("timestamp", event_id);
```

Across the run, `value` contained **136 distinct attribute paths** (equivalent to a 141-column logical table with the 5 static columns). The schema required no `ALTER TABLE`.

- **8 dense attributes (present on 100% of full documents):**
  - `dense` (`VARCHAR`, 16 B hex token — target of `UpdatePaths`),
  - `category` (`VARCHAR`, 8 categories — target of `IN` predicates),
  - `mixed_val` (`MIXED` — 80% `BIGINT`, 20% `VARCHAR`),
  - `p0`–`p4` (`VARCHAR`, five 64 B sibling payloads totaling 320 B per document).
- **128 sparse attributes (`attr_000..attr_127`):**
  - Preload and Round 1 activate `attr_000..attr_063` (one random path per row, **72 distinct paths**, **9 dynamic fields per row**).
  - Halfway through Round 2 (`120 s`, batch 7,200), online path evolution activates `attr_064..attr_127` on about 25% of new rows (**136 distinct paths**, **9–10 dynamic fields per full row**).
- **Why this workload stresses `Dynamic` storage.** Each document carries 320 B of untouched sibling strings (`p0`–`p4`) alongside a hot updated field (`dense`) and 128 sparse tail paths. Subcolumn patches isolate `$.dense` writes from `p0`–`p4` and `category`, selection-aware root reads avoid full-block reconstruction on selective JSON queries, and generalized scan-boundary JSON rendering avoids decoding rejected rows.

## Environment

| Item | Value |
| --- | --- |
| Instance / OS | AWS EC2 `m5.xlarge` (`4 vCPU`, `16 GiB RAM`), Linux `7.0.0-1021-aws` (`x86_64`), release build |
| Benchmark binary SHA-256 | `9d3b08abec6429bf095e24d56f4643c3783109afd83b49f77f6f059776e26055` |
| CPU and driver | The benchmark detected `4` logical CPUs and used `2` driver threads. |
| Object store / allocator | Amazon S3 (`ap-southeast-2`), `mimalloc` (`--features mimalloc`) |
| Engine limits | `memory_limit = 12 GiB`, `local_disk_space = 32 GiB`, `threads.total = 9` (`read=4`, `write=2`, `index/ckpt/maint=1`) |
| Checkpoint / shredding | `interval = 30s`, `rows_per_file = 65,536`, `upload_concurrency = 4`, `shred_max_fields = 16`, `shred_min_percent = 5` |
| **Compaction** | `compaction.enabled = true`, `workers = 1`, `fan_in = 4`, `merge_base = 2`, `target_bytes = 16 MiB`, `target_rows = 131,072`, `interval = 1m`. Checkpoints and compaction shared one encoder (`analytics_write.jobs = 1`). Garbage collection was off (`gc.enabled = false`). |
| Pass criteria | Completion `>= 99%`, `0` errors or timeouts, `p99 <= 1,000 ms`, bounded backlog |

## Results at a glance

The driver completed all 60,480 planned operations with zero errors, timeouts or unsent operations.

**[Background compaction](write-path.md#background-column-maintenance) stayed enabled in every round.** The engine published no physical rewrites in Rounds 1 and 2. In Round 3 it published two overlap physical rewrites (584,791 moved rows).

Latency starts at planned arrival. It ends at cursor exhaustion for queries and at completion for writes. Each range shows the lowest and highest percentile across all seven query families in the indicated visibility modes; parentheses show the six dynamic analytical families excluding full-document JSON `whole`.

The first file count is the number of base files after drain. The second counts all data files produced since preload began, including subcolumn patches and compaction output, even if unpublished. The skip count tracks shredding workspace limits. Between the Round 2 drain and the Round 3 start, the counts changed from 81 / 241 to 82 / 242.

| Metric | Round 1 (read-only) | Round 2 (6k write rows/s) | Round 3 (12k write rows/s) |
| --- | ---: | ---: | ---: |
| Write rate / read rate | `0 rows/s` / `24.0 QPS` | `6,000 rows/s` / `24.0 QPS` | `12,000 rows/s` / `24.0 QPS` |
| Active rows (start → end) | `3.00M → 3.00M` | `3.00M → 4.20M` | `4.20M → 6.60M` |
| **Compaction enabled** (physical / ordinal publications) | **Yes** · 0 / 0 | **Yes** · 0 / 0 | **Yes** · 2 / 0 |
| Files after drain (base / total produced) | `56 / 56` (0 skips) | `81 / 241` (0 skips) | `135 / 645` (0 skips) |
| **Query `indexed` / `real_time` p50** | **`5.3–23.9 ms`** | **`9.3–43.8 ms`** | **`11.2–58.4 ms`** |
| **Query `indexed` / `real_time` p99** (excl. `whole`) | **`6.3–57.8 ms`** (`6.3–11.5 ms`) | **`16.9–100.2 ms`** (`16.9–35.4 ms`) | **`24.5–258.9 ms`** (`24.5–66.1 ms`) |
| **Query `wait_indexed` p50 / p99** (excl. `whole`) | **`6.0–24.4` / `6.8–43.0 ms`** (`6.8–13.7 ms`) | **`8.9–40.1` / `16.3–66.8 ms`** (`16.3–35.2 ms`) | **`10.6–58.2` / `23.9–141.4 ms`** (`23.9–62.4 ms`) |
| **Write `insert` p50 / p99** (85%) | — | **`6.4` / `11.1 ms`** | **`7.1` / `14.8 ms`** |
| **Write `update` p50 / p99** (10%, `$.dense` path) | — | **`5.1` / `10.5 ms`** | **`5.6` / `15.2 ms`** |
| **Write `correct` p50 / p99** (3%, full row) | — | **`6.5` / `11.7 ms`** | **`7.2` / `15.6 ms`** |
| **Write `delete` p50 / p99** (2%) | — | **`4.4` / `10.4 ms`** | **`4.6` / `14.3 ms`** |
| Host CPU (avg / p95 / peak) | `5.7% / 7.0% / 50.0%` | `22.2% / 43.8% / 48.6%` | `47.4% / 64.6% / 74.1%` |
| Peak RSS / min available RAM | `2.51 GiB` / `12.05 GiB` | `4.84 GiB` / `9.16 GiB` | `8.97 GiB` / `3.98 GiB` |
| Peak local disk | `590.6 MiB` | `747.5 MiB` | `977.1 MiB` |

## Conclusions and CPU sizing

### Compaction and subcolumn updates under load

- **Subcolumn `UpdatePaths` isolation.** Updating `value.$.dense` wrote only the 16 B target path without rewriting `p0`–`p4` or `category`. In Round 3, `write/update` stayed at **5.6 ms p50 / 15.2 ms p99**, and checkpoint column preparation spent **16.9 s** across the 240 s load.
- **Read-only load.** Round 1 started and ended with 56 base files. Host CPU averaged 5.7%. Peak RSS was 2.51 GiB. The highest query p99 was 57.8 ms (`whole`), and all six analytical families stayed below 13.7 ms.
- **Full write load.** At 12,000 rows/s, advancing checkpoints had priority on the single encoder. Compaction selected three overlap builds, yielded the encoder 39 times, published two physical rewrites (584,791 moved rows, 135.9 MiB encoded) and hit the encoding deadline on one build (`terminal_rejections_encode_deadline = 1`). Round 3 recorded 29 advancing checkpoint switch races and zero priority pauses.

### Observed resource usage

- **CPU.** Round 3 host CPU averaged 47.4%. The p95 was 64.6% and the peak was 74.1%. Four vCPUs supplied 960 CPU-s during the 240 s load. Through drain, read workers used 147.4 CPU-s, checkpoint workers 114.5 and maintenance workers 74.9. The driver used 54.3 CPU-s, write workers 41.6, index workers 24.4 and other threads 4.2. Across the three rounds, the process used 729.3 CPU-s including drain (`process_cpu_seconds`).
- **Memory.** Peak process RSS reached 4.84 GiB in Round 2 and 8.97 GiB in Round 3, about 56.1% of the host's nominal 16 GiB. Available host RAM stayed at or above 3.98 GiB. Wide dynamic columns naturally filled the configured 6.8 GiB read cache budget during Round 3 (`6.07 GiB` resident cache charge after drain, including `4.93 GiB` decoded columns), keeping Round 3 S3 read traffic to **10 GETs (5.6 MiB)**.
- **Local disk.** Round 3 had the highest peak at 977.1 MiB. This was 3.0% of the 32 GiB engine limit.

### CPU sizing scope

The tested configuration used 4 vCPUs, 16 GiB RAM and nine runtime workers (`read_ratio = 0.67`). Four threads served reads, two served writes and one each served indexing, checkpoints and maintenance. This configuration sustained 12,000 write rows/s and 24 queries/s with zero queries exceeding 500 ms across all three rounds.

The test used one instance size. Allow for the embedding application's CPU and memory use when sizing a host. Runtime workers share the available CPU cores.

## Scope

This report covers one run of three load rounds on one `m5.xlarge` with a warm read cache and `mimalloc`. The highest tested load passed. The test did not determine the maximum sustainable capacity. Whole-document overwrite workloads, cold object-store reads, larger working sets, other query mixes, and different host contention can produce different latencies.

---

## Appendix: detailed breakdown

### A. Round 3 per-operation latency (`12,000 rows/s` write + `24 QPS` read, `4.20M → 6.60M` rows)

| Operation | Policy / kind | Completed | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| `dense` | `indexed` | 371 | 21.9 | 30.2 | 40.5 |
| `dense` | `real_time` | 397 | 21.3 | 30.7 | 39.1 |
| `dense` | `wait_indexed` | 432 | 21.2 | 29.5 | 35.1 |
| `dynamic-in` | `indexed` | 282 | 14.0 | 22.4 | 27.5 |
| `dynamic-in` | `real_time` | 259 | 13.5 | 19.4 | 25.6 |
| `dynamic-in` | `wait_indexed` | 298 | 13.4 | 21.2 | 43.1 |
| `missing` | `indexed` | 183 | 13.2 | 28.7 | 38.4 |
| `missing` | `real_time` | 195 | 12.9 | 27.1 | 36.1 |
| `missing` | `wait_indexed` | 166 | 12.2 | 24.9 | 37.2 |
| `mixed` | `indexed` | 319 | 11.7 | 18.1 | 24.5 |
| `mixed` | `real_time` | 291 | 11.5 | 17.7 | 27.5 |
| `mixed` | `wait_indexed` | 268 | 10.6 | 17.8 | 23.9 |
| `multi` | `indexed` | 389 | 25.6 | 41.5 | 66.1 |
| `multi` | `real_time` | 394 | 24.5 | 38.2 | 63.7 |
| `multi` | `wait_indexed` | 361 | 24.4 | 34.6 | 62.4 |
| `sparse` | `indexed` | 293 | 11.3 | 18.1 | 38.8 |
| `sparse` | `real_time` | 283 | 11.2 | 20.0 | 26.8 |
| `sparse` | `wait_indexed` | 276 | 11.1 | 18.8 | 26.5 |
| `whole` (JSON top 100) | `indexed` | 83 | 58.4 | 117.2 | 258.9 |
| `whole` (JSON top 100) | `real_time` | 101 | 57.1 | 98.4 | 149.1 |
| `whole` (JSON top 100) | `wait_indexed` | 119 | 58.2 | 105.0 | 141.4 |
| `write/insert` (100 rows/batch) | write (85%) | 24,494 | 7.1 | 11.8 | 14.8 |
| `write/delete` (100 rows/batch) | write (2%) | 573 | 4.6 | 10.0 | 14.3 |
| `write/correct` (100 rows/batch) | write (3%) | 841 | 7.2 | 12.4 | 15.6 |
| `write/update` (100 rows, `$.dense`) | write (10%) | 2,892 | 5.6 | 10.8 | 15.2 |

### B. Query SQL

```sql
-- 1. dense (20% weight, 1h window across 24h lookback)
SELECT event_name, count(*) AS events,
       sum(length(try_variant_get(value, '$.dense', 'VARCHAR'))) AS token_bytes
FROM dynamic_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
  AND event_name <> 'probe'
GROUP BY event_name
ORDER BY event_name
LIMIT 4;

-- 2. sparse (15% weight, 1h window across 24h lookback)
SELECT event_name, count(*) AS events,
       count(try_variant_get(value, '$.attr_000', 'BIGINT')) AS populated
FROM dynamic_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
  AND event_name <> 'probe'
GROUP BY event_name
ORDER BY event_name
LIMIT 4;

-- 3. missing (10% weight, 1h window across 24h lookback)
SELECT event_name, count(*) AS events,
       count(*) - count(
         try_variant_get(value, '$.missing', 'BIGINT')
       ) AS absent
FROM dynamic_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
  AND event_name <> 'probe'
GROUP BY event_name
ORDER BY event_name
LIMIT 4;

-- 4. mixed (15% weight, 1h window across 24h lookback)
SELECT event_name, count(*) AS events,
       count(try_variant_get(value, '$.mixed_val', 'BIGINT')) AS numeric_values,
       count(*) - count(try_variant_get(value, '$.mixed_val', 'BIGINT')) AS nonnumeric_values
FROM dynamic_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
  AND event_name <> 'probe'
GROUP BY event_name
ORDER BY event_name
LIMIT 4;

-- 5. multi (20% weight, 1h window across 24h lookback)
SELECT event_name, count(*) AS events,
       sum(length(try_variant_get(value, '$.dense', 'VARCHAR'))) AS token_bytes,
       count(try_variant_get(value, '$.mixed_val', 'BIGINT')) AS numeric_values,
       count(try_variant_get(value, '$.attr_000', 'BIGINT')) AS populated
FROM dynamic_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
  AND event_name <> 'probe'
GROUP BY event_name
ORDER BY event_name
LIMIT 4;

-- 6. dynamic-in (15% weight, 1h window across 24h lookback)
SELECT event_name, count(*) AS matching_events
FROM dynamic_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
  AND event_name <> 'probe'
  AND try_variant_get(value, '$.category', 'VARCHAR') IN (
    'checkout', 'transfer', 'purchase', 'register'
  )
GROUP BY event_name
ORDER BY event_name
LIMIT 4;

-- 7. whole (5% weight, 1h window across 24h lookback)
SELECT event_id, "timestamp", variant_to_json(value) AS document
FROM dynamic_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
  AND event_name = 'error'
  AND try_variant_get(value, '$.category', 'VARCHAR') IN (
    'checkout', 'transfer', 'purchase', 'register'
  )
ORDER BY "timestamp" DESC
LIMIT 100;
```

### C. Watermarks, CPU, cache, and checkpoint breakdown

`I`, `Q` and `C` are the committed, indexed and checkpointed revisions. Host CPU, revision gaps, backlog and retained view statistics use 240 load intervals per round. Averages use the arithmetic mean. Percentiles use nearest rank. Thread CPU totals and resource peaks for memory and disk include drain. Cumulative maxima include preload and run through the end of each load window.

The checkpoint build counts show changes in `checkpoint_builds` during load and drain. Round 1 had no builds. `C` stayed at 3,000. The compaction row includes drain and excludes warmup. It shows physical and ordinal publications, encoder yields and encode-deadline rejections. The last pair gives the physical and advancing priority index pause times.

`diagnostics.after_drain` reports the total cache charge (`resident_cache_bytes`) and its decoded portion (`decoded_charged_bytes`). Both include evicted buffers that readers still pin. Round 3 recorded 2,658 physical and 1,389 resolved column fills through drain (4,047 total). Selection-aware root overlay kept Round 3 output column fill time to **6.05 s** across 24.24M rows.

| Metric (load-window deltas unless noted) | Round 1 | Round 2 | Round 3 |
| --- | ---: | ---: | ---: |
| Checkpoint builds (load + drain) / drain time | `0 + 0 / 6 ms` | `13 + 1 / 3,820 ms` | `25 + 1 / 16,577 ms` |
| **Compaction** (physical / ordinal publications · encoder yields / encode-deadline rejections · physical / advancing priority pause) | `0 / 0 · 0 / 0 · 0 / 0 µs` | `0 / 0 · 0 / 0 · 0 / 0 µs` | `2 / 0 · 39 / 1 · 0 / 0 µs` |
| `Q − C` avg / max (revisions) | `0 / 0` | `896 / 1,621` | `1,387 / 2,413` |
| `I − Q` p95 / max (revisions) | `0 / 0` | `1 / 1` | `1 / 1` |
| Max index backlog / retained view | `0.0 KiB / 0.0 MiB` | `63.1 KiB / 64.0 MiB` | `63.1 KiB / 64.0 MiB` |
| Engine CPU (read / checkpoint / write / index) | `51.2 / 0.0 / 0.0 / 0.0 s` | `110.6 / 46.3 / 18.8 / 10.8 s` | `147.4 / 114.5 / 41.6 / 24.4 s` |
| Other CPU (maintenance / driver / other) | `0.1 / 0.9 / 2.1 s` | `0.1 / 23.6 / 3.0 s` | `74.9 / 54.3 / 4.2 s` |
| First object opens (`scan_files`) / segment requests | `55 / 1,973` | `754 / 10,853` | `1,556 / 21,879` |
| Memory cache hits / misses / CRC32C bytes checked | `0.30 GiB / 0 B / 0.0 MiB` | `0.80 GiB / 0 B / 276.4 MiB` | `1.78 GiB / 5.6 MiB / 852.6 MiB` |
| Cache charge after drain (total / decoded) | `1.61 GiB / 0.96 GiB` | `3.32 GiB / 2.39 GiB` | `6.07 GiB / 4.93 GiB` |
| Tail rows after first filter / dynamic rows extracted / cumulative max poll | `0.0M / 0.0M / 0.00 ms` | `229.2M / 28.0M / 23.16 ms` | `260.9M / 31.2M / 25.03 ms` |
| Read queue wait (async / blocking, total) | `110.6 / 0.0 ms` | `138.2 / 0.9 ms` | `456.8 / 22.1 ms` |
| Checkpoint stages (sort / encode / upload / freeze) | `0.0 / 0.0 / 0.0 / 0.0 s` | `6.8 / 23.5 / 8.1 / 37.1 s` | `22.2 / 51.8 / 19.6 / 90.5 s` |
| PK directory shards uploaded (count / total time / slowest cumulative) | `0 / 0.0 ms / 622.6 ms` | `8 / 1,459.1 ms / 877.3 ms` | `17 / 3,243.4 ms / 877.3 ms` |

### D. Benchmark command line

Build the release benchmark binary with `mimalloc`.

```sh
BIN=$(cargo bench --locked --features mimalloc --no-run --bench kivodb-bench --message-format=json \
  | python3 -c 'import json,sys; print([m["executable"] for m in map(json.loads,sys.stdin) if m.get("reason")=="compiler-artifact" and m["target"]["name"]=="kivodb-bench" and m.get("executable")][-1])')
```

Run the three-round workload from the repository root.

```sh
"$BIN" \
  --run-kind performance \
  --instance-type m5.xlarge \
  --engine-config <path/to/engine.toml> \
  --schema test/bench/workloads/dynamic-focus.sql \
  --workload test/bench/workloads/dynamic-focus-path.toml \
  --output <output-dir> \
  --local-root <local-root-dir> \
  --preload-rows 3000000 \
  --preload-batch-rows 1000 \
  --rows-per-event-hour 70000 \
  --active-rows 200000 \
  --batch-rows 100 \
  --insert-weight 85 --update-weight 10 --correct-weight 3 --delete-weight 2 \
  --steps 0.5,1.0 \
  --write-batches-per-sec 120 \
  --read-qps 24 \
  --read-concurrency 12 \
  --write-concurrency 16 \
  --policies real_time,indexed,wait_indexed \
  --hot-window-percent 70 \
  --warmup-seconds 60 \
  --seed 47 \
  --perf-round 3 --perf-seconds 60 \
  --duration 12m \
  --drain-seconds 180 \
  --rss-limit-mib 14336 \
  --local-disk-limit-mib 32768
```
