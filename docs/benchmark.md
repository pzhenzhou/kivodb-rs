# Benchmark

> Looking for the wide `Dynamic` column subcolumn-update benchmark (`dynamic-focus-path.toml`)? See [Dynamic column benchmark](dynamic-column-benchmark.md).

**Background compaction stayed enabled during warmup and all three load rounds** (`compaction.enabled = true`). KivoDB compacted base Vortex files and consolidated column patches. Ordinal consolidation preserves row positions and the checkpointed revision (`C`). The engine recorded **zero physical index pauses (0 µs)** and **zero advancing priority index pauses (0 µs)**.

The `device-rich` benchmark passed all three rounds and all four correctness checks on one AWS EC2 `m5.xlarge` with Amazon S3. At 12,000 write rows/s and 24 queries/s, `wide-site-summary` had the highest `indexed` / `real_time` query p99 at **177.2 ms** in `real_time` mode (`distinct-devices` was **139.5 ms**). The highest `wait_indexed` p99 was **177.4 ms** for `distinct-devices`. The measurements come from `report.json` and `intervals.jsonl` for run `b5d1ed09-def9-40c1-b14f-f35e841de7e1` at commit `4d9270a`.

## Scenario and dataset

The driver ran a device telemetry service in one application process. The service ingested keyed mutations while it ran SQL aggregations, time-window scans and batch primary-key lookups.

- **Preload.** The driver loaded 3.00M rows in 88.6 s (33,877 rows/s). The data spans about 42.9 event-hours at 70,000 rows/event-hour. The generator models 100,000 devices with 20% hot skew, 200,000 active mutable keys, 32 device models, 256 sites and 16 event types.
- **Checkpoint and warmup.** The initial checkpoint took 24.8 s after write acknowledgement and left 67 base files. The driver completed 1,440 read-only queries in 60 s. With the small-file target aligned to the checkpoint row limit, the engine ran no physical rewrites during warmup. The base file count stayed at 67.
- **Load.** Each round ran for 240 s at 24 queries/s. Writes increased from 0 to 6,000 to 12,000 rows/s. The rounds ended with 3.00M, 4.20M and 6.60M active rows. After the final drain, 127 base Vortex files remained. Of the 650 data files produced, 144 contained shredded fields. The engine recorded zero shredding workspace skips.
- **Write mix.** The driver used 16 writers and batches of 100 rows. It assigned 85% of batches to inserts (`Put` upserts), 10% to partial updates (`site_id`, `is_fault`, `fault_code`), 3% to full-row corrections that change dynamic values and 2% to deletes.
- **Read mix.** Twelve readers ran seven SQL query families. The `indexed` and `real_time` modes use `Visibility::Indexed` and `Visibility::RealTime`. In `wait_indexed`, the client calls `await_queryable` on the latest committed write before it starts an indexed query. [Query SQL](#b-query-sql)

### Schema and variable-size `Dynamic` records

The table ([device-rich.sql](../test/bench/workloads/device-rich.sql)) combines 8 static columns (about 67–77 B of logical values per row) with one `Dynamic` (`Variant`) column.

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

Across the run, `value` contained **139 distinct attribute paths**. Each row had `3` to `13` populated fields. The schema required no `ALTER TABLE`.
- **Dense fields (70%–100%)** include `os_ver` (100%), `app_ver` (100%), `net_type` (90%), `carrier` (80%), `battery` (75%) and `mem_mb` (70%).
- **Conditional fields (15%–45%)** include `lat_ms` (45%), `http_code` (30%), `ab_group` (about 25%), `trace_id` (20%, 16 hex digits) and `err_kind` (15%).
- **Sparse fields (128 paths)** include one path per row from `attr_000..attr_063`. After path evolution starts, 25% of new rows add a second path from `attr_064..attr_127`. The number of active paths rose from 75 at preload to 139 by Round 3.

In the following examples, compact JSON size varies by **more than 4×** (61 B to 263 B). Estimated logical row size varies by **about 2.7×** (128 B to 340 B). These examples illustrate the workload. The benchmark does not measure individual row sizes.

1. **Compact row (3 dynamic fields — `value`: `61 B`, row `~128 B`)**
   - Static: `event_id=1048592`, `timestamp=2025-01-01 12:14:08`, `device_id="A3F19C04E2B87D156A9014C8E7B23F10"`, `event_name="hb_ping"`, `device_model="model-14"`, `site_id=42`, `is_fault=false`, `fault_code=NULL`
   - `value`: `{"os_ver":"iOS-18.1","app_ver":"4.14.0","attr_016":"val-312"}`
2. **Typical row (8 dynamic fields — `value`: `137 B`, row `~206 B`)**
   - Static: `event_id=2194031`, `timestamp=2025-01-02 03:41:22`, `device_id="7C2E41B90D5F8A613E04B9C2F18A7D53"`, `event_name="api_req"`, `device_model="model-07"`, `site_id=118`, `is_fault=false`, `fault_code=NULL`
   - `value`: `{"os_ver":"Android-14","app_ver":"4.22.0","net_type":"5g","carrier":"verizon","battery":64,"mem_mb":3072,"lat_ms":142.8,"attr_041":48.25}`
3. **Wide fault + trace + evolved row (13 dynamic fields — `value`: `263 B`, row `~340 B`)**
   - Static: `event_id=3812097`, `timestamp=2025-01-03 18:09:55`, `device_id="F091A6C3B4E28D70519C2A8E6F3B4D12"`, `event_name="net_err"`, `device_model="model-23"`, `site_id=205`, `is_fault=true`, `fault_code="fault-12"`
   - `value`: `{"os_ver":"Android-15","app_ver":"4.29.0","net_type":"wifi","carrier":"tmobile","battery":19,"mem_mb":4096,"lat_ms":3842.5,"http_code":503,"ab_group":"experiment-3","err_kind":"timeout","trace_id":"9f4c2a18e0b75d31","attr_009":84729104821934,"attr_091":"val-987"}`

**Why row size matters**
- **Byte budgets.** The size of a 100-row batch varies. Backpressure, WAL flushes, checkpoints and cache eviction must account for the bytes they retain.
- **Online path evolution.** New sparse attributes (`attr_064..attr_127`) appear without schema changes. KivoDB stores frequent paths (at least 5%, up to 16 fields per file) in typed Vortex columns. It keeps sparse paths in the Variant residual.
- **Mixed queries.** Queries extract typed paths (`try_variant_get`), group on multiple dynamic fields and serialize the full document (`variant_to_json`) from the same column.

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

**[Background compaction](write-path.md#background-column-maintenance) stayed enabled in every round.** The engine published no physical rewrites in Round 1. In Round 2 it published one small-file physical rewrite and 10 ordinal consolidations. In Round 3 it published three overlap physical rewrites and 16 ordinal consolidations.

Latency starts at planned arrival. It ends at cursor exhaustion for queries and at completion for writes. Each range shows the lowest and highest percentile across the indicated query families and visibility modes.

The first file count is the number of base files after drain. The second counts all data files produced since preload began, including column patches and compaction output, even if unpublished. The skip count tracks shredding workspace limits. Between the Round 2 drain and the Round 3 start, the counts changed from 86 / 254 to 87 / 255.

| Metric | Round 1 (read-only) | Round 2 (6k write rows/s) | Round 3 (12k write rows/s) |
| --- | ---: | ---: | ---: |
| Write rate / read rate | `0 rows/s` / `24.0 QPS` | `6,000 rows/s` / `24.0 QPS` | `12,000 rows/s` / `24.0 QPS` |
| Active rows (start → end) | `3.00M → 3.00M` | `3.00M → 4.20M` | `4.20M → 6.60M` |
| **Compaction enabled** (physical / ordinal publications) | **Yes** · 0 / 0 | **Yes** · 1 / 10 | **Yes** · 3 / 16 |
| Files after drain (base / total produced) | `67 / 67` (0 skips) | `86 / 254` (0 skips) | `127 / 650` (0 skips) |
| **Query `indexed` / `real_time` p50** | **`4.8–31.3 ms`** | **`6.1–39.3 ms`** | **`6.8–50.8 ms`** |
| **Query `indexed` / `real_time` p99** | **`7.2–38.0 ms`** | **`14.9–67.1 ms`** | **`25.3–177.2 ms`** |
| **Query `wait_indexed` p50 / p99** | **`5.1–30.9` / `7.2–38.1 ms`** | **`6.0–38.6` / `12.8–58.3 ms`** | **`7.5–52.1` / `28.5–177.4 ms`** |
| **Write `insert` p50 / p99** (85%) | — | **`5.9` / `15.7 ms`** | **`6.5` / `17.9 ms`** |
| **Write `update` p50 / p99** (10%) | — | **`4.6` / `17.1 ms`** | **`5.0` / `25.1 ms`** |
| **Write `correct` p50 / p99** (3%) | — | **`5.9` / `17.0 ms`** | **`6.6` / `18.8 ms`** |
| **Write `delete` p50 / p99** (2%) | — | **`4.4` / `19.0 ms`** | **`4.6` / `22.3 ms`** |
| Host CPU (avg / p95 / peak) | `18.5% / 25.3% / 50.0%` | `32.7% / 55.1% / 62.7%` | `51.2% / 69.9% / 77.7%` |
| Peak RSS / min available RAM | `2.03 GiB` / `12.55 GiB` | `3.65 GiB` / `10.63 GiB` | `6.99 GiB` / `6.59 GiB` |
| Peak local disk | `479.5 MiB` | `687.5 MiB` | `879.3 MiB` |

## Conclusions and CPU sizing

### Compaction under load

- **Physical compaction.** Level 3 (L3) uses the smaller of `checkpoint.rows_per_file` and `compaction.target_rows` to identify small files. Here the limit was 65,536 rows. In Round 2 the engine merged four small files (130,552 rows) into one base file.
- **Read-only load.** Round 1 started and ended with 67 base files. No checkpoint build or physical rewrite ran. Host CPU averaged 18.5%. Peak resident set size (RSS) was 2.03 GiB. The highest query p99 was 38.1 ms.
- **Full write load.** At 12,000 rows/s, advancing checkpoints had priority on the single encoder. The engine selected four physical builds to reduce file overlap. Compaction yielded the encoder eight times. The engine published three rewrites (769,363 moved rows) and rejected one build at upload because of the workspace limit (`terminal_rejections_upload_capacity = 1`, `workspace_budget = 1`).
- **Ordinal consolidation.** The engine installed all 26 completed consolidations (10 in Round 2 and 16 in Round 3). They preserved `C`. Round 3 recorded 27 advancing checkpoint switch races. None required a priority pause.

### Observed resource usage

- **CPU.** Round 3 host CPU averaged 51.2%. The p95 was 69.9% and the peak was 77.7%. Four vCPUs supplied 960 CPU-s during the 240 s load. Through drain, read workers used 238.7 CPU-s, checkpoint workers 99.0 and maintenance workers 32.7. The driver used 48.6 CPU-s, write workers 35.2, index workers 26.3 and other threads 4.2. Across the three rounds, the process used 974.9 CPU-s including drain (`process_cpu_seconds`).
- **Memory.** Peak process RSS reached 6.99 GiB in Round 3, about 43.7% of the host's nominal 16 GiB. Available host RAM stayed at or above 6.59 GiB. The memory tier of `ReadCache` served 2.83 GiB of segment and whole-object hits during the Round 3 load, with zero S3 read GETs. After drain, decoded columns accounted for 3.96 GiB of the 4.37 GiB cache charge.
- **Local disk.** Round 3 had the highest peak at 879.3 MiB. This was 2.7% of the 32 GiB engine limit.

### CPU sizing scope

The tested configuration used 4 vCPUs, 16 GiB RAM and nine runtime workers (`read_ratio = 0.67`). Four threads served reads, two served writes and one each served indexing, checkpoints and maintenance. This configuration sustained 12,000 write rows/s and 24 queries/s. The largest per-operation p99 was 177.4 ms for `distinct-devices` in `wait_indexed` mode (177.2 ms for `wide-site-summary` in `real_time` mode).

The test used one instance size. Allow for the embedding application's CPU and memory use when sizing a host. Runtime workers share the available CPU cores.

## Scope

This report covers one run of three load rounds on one `m5.xlarge` with a warm read cache and `mimalloc`. The highest tested load passed. The test did not determine the maximum sustainable capacity. Cold object-store reads, larger working sets, other query mixes, and different host contention can produce different latencies.

---

## Appendix: detailed breakdown

### A. Round 3 per-operation latency (`12,000 rows/s` write + `24 QPS` read, `4.20M → 6.60M` rows)

| Operation | Policy / kind | Completed | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| `fault-distribution` | `indexed` | 371 | 10.1 | 19.6 | 26.2 |
| `fault-distribution` | `real_time` | 397 | 9.5 | 19.6 | 30.6 |
| `fault-distribution` | `wait_indexed` | 432 | 10.4 | 18.6 | 28.5 |
| `pk-point-lookup` (16 keys) | `indexed` | 285 | 7.2 | 20.4 | 59.0 |
| `pk-point-lookup` (16 keys) | `real_time` | 272 | 6.8 | 19.3 | 25.3 |
| `pk-point-lookup` (16 keys) | `wait_indexed` | 289 | 7.5 | 21.3 | 42.6 |
| `error-prefix-scan` | `indexed` | 212 | 19.6 | 30.8 | 55.8 |
| `error-prefix-scan` | `real_time` | 211 | 19.1 | 34.5 | 39.5 |
| `error-prefix-scan` | `wait_indexed` | 174 | 20.1 | 40.3 | 119.7 |
| `experiment-version` | `indexed` | 290 | 18.1 | 30.6 | 42.4 |
| `experiment-version` | `real_time` | 275 | 19.1 | 32.0 | 52.1 |
| `experiment-version` | `wait_indexed` | 260 | 19.0 | 30.6 | 40.2 |
| `wide-site-summary` | `indexed` | 173 | 28.5 | 53.1 | 127.5 |
| `wide-site-summary` | `real_time` | 190 | 27.1 | 48.1 | 177.2 |
| `wide-site-summary` | `wait_indexed` | 221 | 28.0 | 43.4 | 81.1 |
| `device-timeline` | `indexed` | 296 | 14.1 | 30.1 | 47.1 |
| `device-timeline` | `real_time` | 292 | 14.1 | 28.1 | 35.5 |
| `device-timeline` | `wait_indexed` | 268 | 15.0 | 31.9 | 68.2 |
| `distinct-devices` | `indexed` | 293 | 49.0 | 84.4 | 118.1 |
| `distinct-devices` | `real_time` | 283 | 50.8 | 90.2 | 139.5 |
| `distinct-devices` | `wait_indexed` | 276 | 52.1 | 89.8 | 177.4 |
| `write/insert` (100 rows/batch) | write (85%) | 24,494 | 6.5 | 14.0 | 17.9 |
| `write/delete` (100 rows/batch) | write (2%) | 573 | 4.6 | 14.4 | 22.3 |
| `write/correct` (100 rows/batch) | write (3%) | 841 | 6.6 | 14.5 | 18.8 |
| `write/update` (100 rows/batch) | write (10%) | 2,892 | 5.0 | 16.0 | 25.1 |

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

`I`, `Q` and `C` are the committed, indexed and checkpointed revisions. Host CPU, revision gaps, backlog and retained view statistics use 240 load intervals per round. Averages use the arithmetic mean. Percentiles use nearest rank. Thread CPU totals and resource peaks for memory and disk include drain. Cumulative maxima include preload and run through the end of each load window.

The checkpoint build counts show changes in `checkpoint_builds` during load and drain. Round 1 had no builds. `C` stayed at 3,000. The compaction row includes drain and excludes warmup. It shows physical and ordinal publications, encoder yields and upload capacity rejections. The last pair gives the physical and advancing priority index pause times.

`scan_files` counts the first successful physical open of each base or patch object per query. A query can use cached decoded columns without opening the object. Segment requests can use the cache. These counts do not measure S3 requests. The CRC32C counter measures segment bytes checked across the process.

The report lists `resident_cache_bytes` in `unavailable_metrics`. The interval and round engine snapshots leave it null. `diagnostics.after_drain` reports the total cache charge (`resident_cache_bytes`) and its decoded portion (`decoded_charged_bytes`). Both include evicted buffers that readers still pin. Round 3 recorded 6,252 physical and 4,504 resolved column fills through drain (10,756 total). A dense replacement counts as a physical fill. A sparse resolution counts separately from the physical fills it needs. The report gives no separate decoded-column hit rate.

| Metric (load-window deltas unless noted) | Round 1 | Round 2 | Round 3 |
| --- | ---: | ---: | ---: |
| Checkpoint builds (load + drain) / drain time | `0 + 0 / 7 ms` | `12 + 1 / 3,764 ms` | `21 + 1 / 5,249 ms` |
| **Compaction** (physical / ordinal publications · encoder yields / upload capacity rejections · physical / advancing priority pause) | `0 / 0 · 0 / 0 · 0 / 0 µs` | `1 / 10 · 0 / 0 · 0 / 0 µs` | `3 / 16 · 8 / 1 · 0 / 0 µs` |
| `Q − C` avg / max (revisions) | `0 / 0` | `890 / 1,611` | `1,376 / 2,303` |
| `I − Q` p95 / max (revisions) | `0 / 0` | `1 / 1` | `1 / 6` |
| Max index backlog / retained view | `0.0 KiB / 0.0 MiB` | `32.1 KiB / 37.5 MiB` | `190.4 KiB / 37.5 MiB` |
| Engine CPU (read / checkpoint / write / index) | `173.2 / 0.0 / 0.0 / 0.0 s` | `213.9 / 39.5 / 16.9 / 12.1 s` | `238.7 / 99.0 / 35.2 / 26.3 s` |
| Other CPU (maintenance / driver / other) | `0.1 / 1.0 / 2.0 s` | `4.9 / 22.8 / 3.1 s` | `32.7 / 48.6 / 4.2 s` |
| First object opens (`scan_files`) / segment requests | `45 / 1,409` | `844 / 14,288` | `1,845 / 32,425` |
| Memory cache hits / misses / CRC32C bytes checked | `1.78 GiB / 0 B / 0.0 MiB` | `2.12 GiB / 0 B / 82.1 MiB` | `2.83 GiB / 0 B / 224.3 MiB` |
| Cache charge after drain (total / decoded) | `1.12 GiB / 0.98 GiB` | `2.14 GiB / 1.91 GiB` | `4.37 GiB / 3.96 GiB` |
| Tail rows after first filter / dynamic rows extracted / cumulative max poll | `0.0M / 0.0M / 0.00 ms` | `135.5M / 13.5M / 9.94 ms` | `195.0M / 18.1M / 17.49 ms` |
| Read queue wait (async / blocking, total) | `108.8 / 11.0 ms` | `194.9 / 31.3 ms` | `705.6 / 168.2 ms` |
| Checkpoint stages (sort / encode / upload / freeze) | `0.0 / 0.0 / 0.0 / 0.0 s` | `9.8 / 16.6 / 3.9 / 27.2 s` | `25.2 / 36.2 / 8.9 / 70.9 s` |
| PK directory shards uploaded (count / total time / slowest cumulative) | `0 / 0.0 ms / 581.9 ms` | `4 / 636.0 ms / 635.9 ms` | `29 / 5,403.2 ms / 877.3 ms` |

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
