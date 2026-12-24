# Benchmark

**Background compaction stayed enabled during warmup and all three load rounds** (`compaction.enabled = true`). KivoDB ran physical compaction of base Vortex files and ordinal consolidation of column patches. Ordinal consolidation preserves row positions and the checkpointed revision (`C`). The engine recorded **zero physical index pauses (0 µs)** across the run.

The `device-rich` benchmark passed all three rounds and all four correctness checks on one AWS EC2 `m5.xlarge` with Amazon S3. At 12,000 write rows/s and 24 queries/s, the highest query p99 was **98.0 ms**. The measurements come from `report.json` and `intervals.jsonl` for run `f363a457-9072-439b-b3c0-f94b6d57a722` at commit `57144f7`.

## Scenario and dataset

The driver ran a device telemetry service in one application process. The service ingested keyed mutations while it ran SQL aggregations, time-window scans and batch primary-key lookups.

- **Preload.** The driver loaded 3.00M rows in 87.4 s (34,328 rows/s). The data spans about 42.9 event-hours at 70,000 rows/event-hour. The generator models 100,000 devices with 20% hot skew, 200,000 active mutable keys, 32 device models, 256 sites and 16 event types.
- **Checkpoint and warmup.** The initial checkpoint took 24.5 s after write acknowledgement and left 67 base files. The driver completed 1,440 read-only queries in 60 s. During warmup, four physical compaction jobs packed small files and reduced the base file count to 51.
- **Load.** Each round ran for 240 s at 24 queries/s. Writes increased from 0 to 6,000 to 12,000 rows/s. The rounds ended with 3.00M, 4.20M and 6.60M active rows. After the final drain, 89 base Vortex files remained. Of the 564 data files produced, 179 contained shredded fields. The engine recorded zero shredding workspace skips.
- **Write mix.** The driver used 16 writers and batches of 100 rows. It assigned 85% of batches to inserts (`Put` upserts), 10% to partial updates (`site_id`, `is_fault`, `fault_code`), 3% to full-row corrections that change dynamic values and 2% to deletes.
- **Read mix.** Twelve readers ran seven SQL query families. The `indexed` and `real_time` modes use `Visibility::Indexed` and `Visibility::RealTime`. In `wait_indexed`, the client calls `await_queryable` on the latest committed write before it starts an indexed query. [Query SQL](#b-query-sql)

### Schema and variable-size `Dynamic` records

The table ([device-rich.sql](../test/bench/workloads/device-rich.sql)) combines 8 static columns (`~67–77 B` per row) with one `Dynamic` (`Variant`) column:

```sql
CREATE TABLE device_events (
    event_id BIGINT PRIMARY KEY, "timestamp" TIMESTAMP NOT NULL,
    device_id VARCHAR NOT NULL, event_name VARCHAR NOT NULL,
    device_model VARCHAR NOT NULL, site_id INT NOT NULL,
    is_fault BOOLEAN NOT NULL, fault_code VARCHAR, value DYNAMIC NULL,
    KEY by_time ("timestamp"), KEY by_device (device_id)
) WITH (model = 'hybrid', bloom_keys = 'by_device')
CLUSTER BY ("timestamp", event_id);
```

Across the run, `value` spans **139 distinct attribute paths** with `3` to `13` populated fields per row and no `ALTER TABLE`:
- **Dense (`70%–100%`)**: `os_ver` (`100%`), `app_ver` (`100%`), `net_type` (`90%`), `carrier` (`80%`), `battery` (`75%`), `mem_mb` (`70%`).
- **Conditional (`15%–45%`)**: `lat_ms` (`45%`), `http_code` (`30%`), `ab_group` (`~25%`), `trace_id` (`20%`, 16-char hex), `err_kind` (`15%`).
- **Sparse long-tail (`128` paths)**: each row adds one base path from `attr_000..attr_063`; after schema evolution begins, `25%` of new rows add a second path from `attr_064..attr_127` (`75` active paths in preload → `139` by Round 3).

Because each row activates a different attribute subset, `value` varies by **>4×** (`61 B` to `263 B` compact JSON) and total logical row size varies by **~2.7×** (`~128 B` to `~340 B`):

1. **Compact row (3 dynamic fields — `value`: `61 B`, row `~128 B`)**
   - Static: `event_id=1048592`, `timestamp=2025-01-01 12:14:08`, `device_id="A3F19C04E2B87D156A9014C8E7B23F10"`, `event_name="hb_ping"`, `device_model="model-14"`, `site_id=42`, `is_fault=false`, `fault_code=NULL`
   - `value`: `{"os_ver":"iOS-18.1","app_ver":"4.14.0","attr_016":"val-312"}`
2. **Typical row (8 dynamic fields — `value`: `137 B`, row `~206 B`)**
   - Static: `event_id=2194031`, `timestamp=2025-01-02 03:41:22`, `device_id="7C2E41B90D5F8A613E04B9C2F18A7D53"`, `event_name="api_req"`, `device_model="model-07"`, `site_id=118`, `is_fault=false`, `fault_code=NULL`
   - `value`: `{"os_ver":"Android-14","app_ver":"4.22.0","net_type":"5g","carrier":"verizon","battery":64,"mem_mb":3072,"lat_ms":142.8,"attr_041":48.25}`
3. **Wide fault + trace + evolved row (13 dynamic fields — `value`: `263 B`, row `~340 B`)**
   - Static: `event_id=3812097`, `timestamp=2025-01-03 18:09:55`, `device_id="F091A6C3B4E28D70519C2A8E6F3B4D12"`, `event_name="net_err"`, `device_model="model-23"`, `site_id=205`, `is_fault=true`, `fault_code="fault-12"`
   - `value`: `{"os_ver":"Android-15","app_ver":"4.29.0","net_type":"wifi","carrier":"tmobile","battery":19,"mem_mb":4096,"lat_ms":3842.5,"http_code":503,"ab_group":"experiment-3","err_kind":"timeout","trace_id":"9f4c2a18e0b75d31","attr_009":84729104821934,"attr_091":"val-987"}`

**Why unpredictable row size makes this harder than fixed-width benchmarks**:
- **Byte-accurate budgeting**: A 100-row batch has no fixed memory or I/O footprint; backpressure credits, WAL flushes, checkpoints, and cache eviction must track real retained bytes.
- **Online path evolution**: New sparse attributes (`attr_064..attr_127`) appear mid-run without schema changes. KivoDB shreds frequent paths (`>= 5%`, up to `16` fields/file) into typed Vortex columns and keeps sparse paths in the Variant residual.
- **Mixed column and document queries**: Queries extract single typed paths (`try_variant_get`), group on multiple dynamic fields, and serialize full rows (`variant_to_json`) over the same column.

## Environment

| Item | Value |
| --- | --- |
| Instance / OS | AWS EC2 `m5.xlarge` (`4 vCPU`, `16 GiB RAM`), Linux `7.0.0-1018-aws` (`x86_64`), release build |
| Benchmark binary SHA-256 | `55eee28e4e1348a65fa9ef7e57ef3a91f9c02fc2c5267146e885ec63a1cf6b95` |
| CPU and driver | The benchmark detected `4` logical CPUs and used `2` driver threads. |
| Object store / allocator | Amazon S3 (`ap-southeast-2`), `mimalloc` (`--features mimalloc`) |
| Engine limits | `memory_limit = 12 GiB`, `local_disk_space = 32 GiB`, `threads.total = 9` (`read=4`, `write=2`, `index/ckpt/maint=1`) |
| Checkpoint / shredding | `interval = 30s`, `rows_per_file = 65,536`, `upload_concurrency = 4`, `shred_max_fields = 16`, `shred_min_percent = 5` |
| **Compaction** | `compaction.enabled = true`, `workers = 1`, `fan_in = 4`, `merge_base = 2`, `target_bytes = 16 MiB`, `target_rows = 131,072`, `interval = 1m`. Checkpoints and compaction shared one encoder (`analytics_write.jobs = 1`). Garbage collection was off (`gc.enabled = false`). |
| Pass criteria | Completion `>= 99%`, `0` errors or timeouts, `p99 <= 1,000 ms`, bounded backlog |

## Results at a glance

The driver completed all 60,480 planned operations with zero errors, timeouts or unsent operations.

**[Background compaction](write-path.md#background-column-maintenance) stayed enabled in every round.** The engine packed small files during warmup and Rounds 1 and 2. It installed nine ordinal consolidations in Round 2 and 12 in Round 3. No physical build completed in Round 3.

Latency starts at planned arrival. It ends at cursor exhaustion for queries and at completion for writes. Each range shows the lowest and highest percentile across the indicated query families and visibility modes.

The first file count is the number of base files after drain. The second counts all data files produced since preload began, including column patches and compaction output, even if unpublished. The skip count tracks shredding workspace limits. Between the Round 2 drain and the Round 3 start, the counts changed from 44 / 242 to 45 / 243.

| Metric | Round 1 (read-only) | Round 2 (6k write rows/s) | Round 3 (12k write rows/s) |
| --- | ---: | ---: | ---: |
| Write rate / read rate | `0 rows/s` / `24.0 QPS` | `6,000 rows/s` / `24.0 QPS` | `12,000 rows/s` / `24.0 QPS` |
| Active rows (start → end) | `3.00M → 3.00M` | `3.00M → 4.20M` | `4.20M → 6.60M` |
| **Compaction enabled** (physical / ordinal publications) | **Yes** · 5 / 0 | **Yes** · 3 / 9 | **Yes** · 0 / 12 |
| Files after drain (base / total produced) | `32 / 102` (0 skips) | `44 / 242` (0 skips) | `89 / 564` (0 skips) |
| **Query `indexed` / `real_time` p50** | **`5.2–40.2 ms`** | **`6.0–42.1 ms`** | **`6.6–50.0 ms`** |
| **Query `indexed` / `real_time` p99** | **`8.6–61.4 ms`** | **`16.1–76.9 ms`** | **`23.1–89.3 ms`** |
| **Query `wait_indexed` p50 / p99** | **`5.6–39.4` / `9.6–60.6 ms`** | **`6.8–42.7` / `14.9–60.6 ms`** | **`7.1–48.5` / `22.5–98.0 ms`** |
| **Write `insert` p50 / p99** (85%) | — | **`6.1` / `15.1 ms`** | **`6.5` / `16.8 ms`** |
| **Write `update` p50 / p99** (10%) | — | **`4.9` / `15.5 ms`** | **`5.0` / `23.6 ms`** |
| **Write `correct` p50 / p99** (3%) | — | **`6.2` / `16.0 ms`** | **`6.4` / `17.2 ms`** |
| **Write `delete` p50 / p99** (2%) | — | **`4.5` / `18.3 ms`** | **`4.6` / `23.1 ms`** |
| Host CPU (avg / p95 / peak) | `21.4% / 43.2% / 50.9%` | `33.9% / 53.9% / 60.6%` | `48.5% / 67.9% / 78.0%` |
| Peak RSS / min available RAM | `3.57 GiB` / `10.78 GiB` | `5.66 GiB` / `8.40 GiB` | `8.41 GiB` / `5.15 GiB` |
| Peak local disk | `769.9 MiB` | `855.9 MiB` | `822.8 MiB` |

## Conclusions and CPU sizing

### Compaction under load

- **Physical compaction.** Through Round 2, the engine completed and published all 12 physical builds (100%). It published four during warmup, five in Round 1 and three in Round 2. One build started in warmup and finished in Round 1. No commit was discarded for lack of benefit (`commit_no_benefit = 0`).
- **Read-only load.** Round 1 had no client writes, but compaction continued to use CPU and memory. Packing reduced the base file count from 51 to 32 in the first 69 s. Host CPU averaged 34.0% over those 69 intervals and 16.2% over the remaining 171. Peak RSS was 3.57 GiB during the first period and 3.54 GiB afterward. All seven intervals with a per-operation query p99 above 60 ms occurred in that early period. The highest full-round query p99 was 61.4 ms.
- **Full write load.** At 12,000 rows/s, advancing checkpoints had priority on the sole encoder. All 11 physical build attempts stopped at encoding for lack of capacity. Capacity limits also blocked eight requests at admission. A waiting checkpoint can preempt a physical build during encoding. The counters group several resource limits, so the exact number of preemptions is unknown.
- **Ordinal consolidation.** The engine installed all 21 completed column-patch consolidations (nine in Round 2 and 12 in Round 3). These jobs preserved `C` and required no index pause. Across all phases, physical compaction also recorded zero pauses and 0 µs of pause time.

### Observed resource usage

- **CPU.** Round 3 host CPU averaged 48.5%. The p95 was 67.9% and the peak was 78.0%. Four vCPUs supplied 960 CPU-s during the 240 s load. Through drain, read workers used 227.1 CPU-s, checkpoint workers 75.3 and maintenance workers 46.2. The driver used 46.8 CPU-s, write workers 35.4, index workers 26.1 and other threads 4.3.
- **Memory.** Peak process RSS reached 8.41 GiB, about 52.6% of the host's nominal 16 GiB. Available host RAM stayed at or above 5.15 GiB. The memory tier of `ReadCache` served 2.69 GiB of segment and whole-object hits during the Round 3 load. This includes repeated reads. After drain, decoded columns accounted for 5.03 GiB of the 5.63 GiB cache charge.
- **Local disk.** Round 3 used up to 822.8 MiB, or 2.5% of the 32 GiB engine limit. Round 2 had the highest peak across the run at 855.9 MiB.

### CPU sizing scope

The tested configuration used 4 vCPUs, 16 GiB RAM and nine runtime workers (`read_ratio = 0.67`). Four threads served reads, two served writes and one each served indexing, checkpoints and maintenance. This configuration sustained 12,000 write rows/s and 24 queries/s. The largest per-operation p99 was 98.0 ms for `distinct-devices` in `wait_indexed` mode.

The test used one instance size. Allow for the embedding application's CPU and memory use when sizing a host. Runtime workers share the available CPU cores.

## Scope

This report measures three load rounds on one `m5.xlarge` with a warm read cache and `mimalloc`. The highest tested load passed. The test did not determine the maximum sustainable capacity. Cold object-store reads, larger working sets, other query mixes, and different host contention can produce different latencies.

---

## Appendix: detailed breakdown

### A. Round 3 per-operation latency (`12,000 rows/s` write + `24 QPS` read, `4.20M → 6.60M` rows)

| Operation | Policy / kind | Completed | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| `fault-distribution` | `indexed` | 371 | 9.8 | 16.6 | 24.2 |
| `fault-distribution` | `real_time` | 397 | 10.5 | 15.0 | 23.1 |
| `fault-distribution` | `wait_indexed` | 432 | 10.1 | 15.6 | 24.0 |
| `pk-point-lookup` (16 keys) | `indexed` | 285 | 6.6 | 17.4 | 28.4 |
| `pk-point-lookup` (16 keys) | `real_time` | 272 | 7.2 | 17.6 | 25.9 |
| `pk-point-lookup` (16 keys) | `wait_indexed` | 289 | 7.1 | 17.0 | 22.5 |
| `error-prefix-scan` | `indexed` | 212 | 17.6 | 30.0 | 35.5 |
| `error-prefix-scan` | `real_time` | 211 | 18.5 | 30.7 | 34.0 |
| `error-prefix-scan` | `wait_indexed` | 174 | 18.1 | 25.2 | 37.7 |
| `experiment-version` | `indexed` | 290 | 17.1 | 27.2 | 34.2 |
| `experiment-version` | `real_time` | 275 | 19.1 | 30.6 | 42.5 |
| `experiment-version` | `wait_indexed` | 260 | 17.1 | 27.9 | 37.5 |
| `wide-site-summary` | `indexed` | 173 | 28.1 | 40.1 | 45.0 |
| `wide-site-summary` | `real_time` | 190 | 27.9 | 42.0 | 71.5 |
| `wide-site-summary` | `wait_indexed` | 221 | 27.5 | 38.7 | 54.0 |
| `device-timeline` | `indexed` | 296 | 13.4 | 23.8 | 31.9 |
| `device-timeline` | `real_time` | 292 | 14.1 | 27.3 | 40.2 |
| `device-timeline` | `wait_indexed` | 268 | 13.4 | 23.1 | 35.6 |
| `distinct-devices` | `indexed` | 293 | 47.2 | 71.4 | 86.7 |
| `distinct-devices` | `real_time` | 283 | 50.0 | 71.5 | 89.3 |
| `distinct-devices` | `wait_indexed` | 276 | 48.5 | 76.0 | 98.0 |
| `write/insert` (100 rows/batch) | write (85%) | 24,494 | 6.5 | 13.4 | 16.8 |
| `write/delete` (100 rows/batch) | write (2%) | 573 | 4.6 | 14.1 | 23.1 |
| `write/correct` (100 rows/batch) | write (3%) | 841 | 6.4 | 13.9 | 17.2 |
| `write/update` (100 rows/batch) | write (10%) | 2,892 | 5.0 | 15.1 | 23.6 |

### B. Query SQL

```sql
-- 1. fault-distribution (20% weight, 1h hot window)
SELECT device_model, event_name, site_id, count(*) AS c,
       avg(try_variant_get(value, '$.lat_ms', 'DOUBLE'))
FROM device_events
WHERE "timestamp" >= $1 AND "timestamp" < $2 AND is_fault
GROUP BY device_model, event_name, site_id
ORDER BY c DESC LIMIT 20;

-- 2. distinct-devices (15% weight, 4h window across 24h lookback)
SELECT event_name, count(*) AS c, count(DISTINCT device_id) AS uniq_dev
FROM device_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
GROUP BY event_name
ORDER BY c DESC;

-- 3. experiment-version (15% weight, 4h window across 24h lookback)
SELECT try_variant_get(value, '$.os_ver', 'VARCHAR'),
       try_variant_get(value, '$.app_ver', 'VARCHAR'),
       count(*) AS c,
       avg(try_variant_get(value, '$.battery', 'BIGINT'))
FROM device_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
  AND try_variant_get(value, '$.ab_group', 'VARCHAR') = $3
GROUP BY try_variant_get(value, '$.os_ver', 'VARCHAR'),
         try_variant_get(value, '$.app_ver', 'VARCHAR')
ORDER BY c DESC LIMIT 20;

-- 4. device-timeline (15% weight, 24h window, Bloom + clustering)
SELECT event_id, "timestamp", device_id, event_name, is_fault, fault_code,
       variant_to_json(value)
FROM device_events
WHERE device_id = $1 AND "timestamp" >= $2 AND "timestamp" < $3
ORDER BY "timestamp" DESC, event_id DESC LIMIT 100;

-- 5. pk-point-lookup (15% weight, 16-key batch lookup via local bbtree)
SELECT event_id, "timestamp", device_id, event_name, site_id, is_fault,
       variant_to_json(value)
FROM device_events
WHERE event_id IN ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16);

-- 6. error-prefix-scan (10% weight, 6h window across 24h lookback)
SELECT try_variant_get(value, '$.err_kind', 'VARCHAR'), count(*) AS c
FROM device_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
  AND event_name IN ('net_err', 'crash_lg', 'oom_warn')
  AND fault_code LIKE 'fault-1%'
GROUP BY try_variant_get(value, '$.err_kind', 'VARCHAR')
ORDER BY c DESC;

-- 7. wide-site-summary (10% weight, 12h window across 24h lookback)
SELECT site_id, count(*) AS c,
       sum(CASE WHEN is_fault THEN 1 ELSE 0 END) AS faults,
       max(try_variant_get(value, '$.lat_ms', 'DOUBLE'))
FROM device_events
WHERE "timestamp" >= $1 AND "timestamp" < $2
GROUP BY site_id
ORDER BY c DESC LIMIT 50;
```

### C. Watermarks, CPU, cache, and checkpoint breakdown

`I`, `Q` and `C` are the committed, indexed and checkpointed revisions. Host CPU, watermark, backlog and retained view statistics use 240 load intervals per round. Averages use the arithmetic mean. Percentiles use nearest rank. Thread CPU totals and resource peaks for memory and disk include drain. Cumulative maxima include preload and run through the end of each load window.

The checkpoint build counts come from changes in `checkpoint_builds` during load and drain. Round 1 had two exact-directory rollovers at the same `C`. Neither advanced the checkpoint. The checkpointed revision stayed at 3,000. The compaction row counts publications, capacity rejections and physical index pause time through drain. It excludes warmup.

`scan_files` counts the first successful physical open of each base or patch object per query. A query can use cached decoded columns without opening the object. Segment requests can use the cache. Neither counter measures S3 requests. The CRC32C counter measures segment bytes checked across the process.

The report lists `resident_cache_bytes` in `unavailable_metrics`. The interval and round engine snapshots leave it null. The separate `diagnostics.after_drain` snapshot reports the total cache charge (`resident_cache_bytes`) and its decoded portion (`decoded_charged_bytes`). These charges include evicted buffers that readers still pin. The report gives no separate decoded-column hit rate.

| Metric (load-window deltas unless noted) | Round 1 | Round 2 | Round 3 |
| --- | ---: | ---: | ---: |
| Checkpoint builds (load + drain) / drain time | `2 + 0 / 9 ms` | `11 + 1 / 3,924 ms` | `21 + 1 / 4,744 ms` |
| **Compaction** (physical / ordinal publications · encode / admission capacity rejections · index pause) | `5 / 0 · 0 / 0 · 0 µs` | `3 / 9 · 0 / 0 · 0 µs` | `0 / 12 · 11 / 8 · 0 µs` |
| `Q − C` avg / max (revisions) | `0 / 0` | `911 / 1,624` | `1,355 / 2,361` |
| `I − Q` p95 / max (revisions) | `0 / 0` | `1 / 1` | `1 / 1` |
| Max index backlog / retained view | `0.0 KiB / 0.0 MiB` | `31.7 KiB / 37.0 MiB` | `32.5 KiB / 37.7 MiB` |
| Engine CPU (read / checkpoint / write / index) | `152.8 / 15.5 / 0.0 / 0.0 s` | `201.4 / 40.4 / 17.5 / 12.1 s` | `227.1 / 75.3 / 35.4 / 26.1 s` |
| Other CPU (maintenance / driver / other) | `30.6 / 1.2 / 2.3 s` | `26.0 / 22.8 / 3.4 s` | `46.2 / 46.8 / 4.3 s` |
| First object opens (`scan_files`) / segment requests | `276 / 11,883` | `792 / 19,471` | `2,071 / 29,936` |
| Memory cache hits / misses / CRC32C bytes checked | `2.52 GiB / 0 B / 169.9 MiB` | `2.54 GiB / 0 B / 185.6 MiB` | `2.69 GiB / 0 B / 322.4 MiB` |
| Cache charge after drain (total / decoded) | `2.24 GiB / 1.93 GiB` | `3.61 GiB / 3.16 GiB` | `5.63 GiB / 5.03 GiB` |
| Tail rows after first filter / dynamic rows extracted / max poll (cumulative) | `0.0M / 0.0M / 0.00 ms` | `138.2M / 13.3M / 8.91 ms` | `193.7M / 18.4M / 16.42 ms` |
| Read queue wait (async / blocking, total) | `205.3 / 20.0 ms` | `363.8 / 35.4 ms` | `966.3 / 96.5 ms` |
| Checkpoint stages (sort / encode / upload / freeze) | `0.0 / 0.0 / 2.1 / 20.4 s` | `5.9 / 14.4 / 4.4 / 36.6 s` | `17.7 / 40.6 / 6.5 / 65.9 s` |
| PK directory shards uploaded (count / total time / slowest cumulative) | `15 / 2,156.6 ms / 868.2 ms` | `10 / 1,669.8 ms / 868.2 ms` | `10 / 1,931.0 ms / 868.2 ms` |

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
  --schema test/bench/workloads/device-rich.sql \
  --workload test/bench/workloads/device-rich.toml \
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
  --warmup-seconds 60 \
  --seed 47 \
  --perf-round 3 --perf-seconds 60 \
  --duration 12m \
  --drain-seconds 180 \
  --rss-limit-mib 14336 \
  --local-disk-limit-mib 32768
```
