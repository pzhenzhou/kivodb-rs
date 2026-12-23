# Benchmark

This page reports KivoDB's mixed analytical benchmark (`device-rich`) on a single AWS EC2 `m5.xlarge` instance backed by Amazon S3.

The benchmark passed all four correctness checks and all three load rounds. This report uses `report.json` and `intervals.jsonl`.

## Scenario and dataset

`kivodb-bench` (`device-rich`) models a device telemetry and event service running inside one application process (`4 vCPU`, `16 GiB RAM`, S3 `ap-southeast-2`). The service ingests continuous keyed mutations while running concurrent SQL aggregations, window scans, and batch primary-key lookups inside fixed memory and local disk limits.

- **Preload.** The driver loaded 3.00M rows in 90.8 s (33,000 rows/s). The data spans about 42.9 event-hours at 70,000 rows/event-hour. The generator models 100,000 devices with 20% hot skew, 200,000 active mutable keys, 32 device models, 256 sites and 16 event types.
- **Checkpoint and warmup.** The initial checkpoint took 26.0 s. The driver then completed 1,440 read-only queries in 60 s.
- **Load.** Each of the three rounds ran for 240 s at 24 queries/s. Writes stepped from 0 to 6,000 to 12,000 rows/s. The rounds ended with 3.00M, 4.20M and 6.60M active rows, respectively. After the final drain, the table had 123 base Vortex files.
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
| Benchmark binary SHA-256 | `ab385b79395c13d6a6ad1120d69bf01881b7426952edcea49cf4c2d428a11960` |
| CPU and driver | The benchmark detected `4` logical CPUs and used `2` driver threads. |
| Object store / allocator | Amazon S3 (`ap-southeast-2`), `mimalloc` (`--features mimalloc`) |
| Engine limits | `memory_limit = 12 GiB`, `local_disk_space = 32 GiB`, `threads.total = 9` (`read=4`, `write=2`, `index/ckpt/maint=1`) |
| Checkpoint / shredding | `interval = 30s`, `rows_per_file = 65,536`, `upload_concurrency = 4`, `shred_max_fields = 16`, `shred_min_percent = 5` |
| Pass criteria | Completion `>= 99%`, `0` errors or timeouts, `p99 <= 1,000 ms`, bounded backlog |

## Results at a glance

All three rounds passed. The driver completed all 60,480 planned operations with zero errors, timeouts or unsent operations. The tables use end-to-end `latency`. Query latency runs from planned arrival through cursor exhaustion. Write latency runs from planned arrival through write completion. Each range gives the lowest and highest per-operation percentile for the indicated read modes.

The first file count (`base_files`) shows the base files in the table after each drain. The second (`data_files`) counts files produced since preload began. It includes base files, column patch files (overrides) and compaction output. Compaction can replace several base files. The production count also includes output that the engine did not publish.

Of the 578 files produced, 183 contained shredded fields (`shredded_data_files`). The engine recorded zero shredding workspace skips. Round 2 ended with 80 base files and 232 files produced. At the start of Round 3, these counts were 81 and 233.

| Metric | Round 1 (read-only) | Round 2 (6k write rows/s) | Round 3 (12k write rows/s) |
| --- | ---: | ---: | ---: |
| Write rate / read rate | `0 rows/s` / `24.0 QPS` | `6,000 rows/s` / `24.0 QPS` | `12,000 rows/s` / `24.0 QPS` |
| Active rows (`start → end`) | `3.00M → 3.00M` | `3.00M → 4.20M` | `4.20M → 6.60M` |
| Files after drain (`base / total produced`) | `67 / 67` (`0` skips) | `80 / 232` (`0` skips) | `123 / 578` (`0` skips) |
| **Query `indexed` / `real_time` p50** | **`5.1–33.8 ms`** | **`6.3–41.3 ms`** | **`7.2–55.2 ms`** |
| **Query `indexed` / `real_time` p99** | **`6.7–39.2 ms`** | **`14.7–81.3 ms`** | **`30.0–140.0 ms`** |
| **Query `wait_indexed` p50 / p99** | **`5.5–33.3` / `7.3–39.9 ms`** | **`6.9–42.0` / `17.8–74.4 ms`** | **`7.0–54.7` / `31.3–156.9 ms`** |
| **Write `insert` p50 / p99** (`85%`) | — | **`6.2` / `15.4 ms`** | **`6.8` / `18.3 ms`** |
| **Write `update` p50 / p99** (`10%`) | — | **`4.9` / `16.0 ms`** | **`5.1` / `26.8 ms`** |
| **Write `correct` p50 / p99** (`3%`) | — | **`6.3` / `15.0 ms`** | **`6.6` / `17.4 ms`** |
| **Write `delete` p50 / p99** (`2%`) | — | **`4.5` / `17.5 ms`** | **`4.7` / `22.6 ms`** |
| Host CPU (`avg / p95 / peak`) | `17.8% / 24.2% / 29.0%` | `35.1% / 54.4% / 65.0%` | `54.0% / 77.1% / 86.8%` |
| Peak RSS / min available RAM | `1.98 GiB` / `12.57 GiB` | `4.31 GiB` / `9.90 GiB` | `7.35 GiB` / `6.26 GiB` |
| Peak local disk | `483.1 MiB` | `791.5 MiB` | `965.1 MiB` |

## Conclusions and CPU sizing

### Observed resource usage

- **CPU usage rose under mixed load.** At 12,000 write rows/s and 24 queries/s, Round 3 host CPU averaged 54.0%. The p95 was 77.1% and the peak was 86.8%. The four vCPUs supplied 960 CPU-s during the 240 s load. Including drain, read workers used 237.2 CPU-s, checkpoint workers 87.1 and maintenance workers 74.4. The driver used 48.5 CPU-s, write workers 37.6, index workers 27.6 and other threads 4.5.
- **Memory had headroom.** Peak process RSS was 7.35 GiB, about 46% of the host's nominal 16 GiB. Available host RAM stayed at or above 6.26 GiB. The memory tier of `ReadCache` served 2.74 GiB of segment and whole-object hits during the Round 3 load. This total includes repeated reads. After drain, decoded columns accounted for 4.15 GiB of the 4.74 GiB cache charge.
- **Local disk had headroom.** Peak local disk usage was 965.1 MiB, or 2.9% of the 32 GiB engine limit.

### CPU sizing scope

The tested configuration used `4 vCPU`, `16 GiB RAM` and `threads.total = 9` with `read_ratio = 0.67` (`read=4`, `write=2`, `index/ckpt/maint=1`). It sustained 12,000 write rows/s and 24 queries/s. The largest per-operation p99 was 156.9 ms for `distinct-devices` in `wait_indexed` mode. Peak host CPU usage was 86.8%.

Larger instances were not tested in this report. A follow-up test could measure how more CPU capacity affects throughput and tail latency. An embedded deployment must also account for its application's CPU and memory use. Runtime worker counts are not dedicated CPU cores.

## Scope

This report measures three load rounds on one `m5.xlarge` with a warm read cache and `mimalloc`. The highest tested load passed. The test did not determine the maximum sustainable capacity. Cold object-store reads, larger working sets, other query mixes, and different host contention can produce different latencies.

---

## Appendix: detailed breakdown

### A. Round 3 per-operation latency (`12,000 rows/s` write + `24 QPS` read, `4.20M → 6.60M` rows)

| Operation | Policy / kind | Completed | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| `fault-distribution` | `indexed` | 371 | 11.3 | 21.6 | 30.0 |
| `fault-distribution` | `real_time` | 397 | 10.7 | 18.7 | 33.6 |
| `fault-distribution` | `wait_indexed` | 432 | 10.4 | 21.2 | 31.3 |
| `pk-point-lookup` (16 keys) | `indexed` | 285 | 7.8 | 19.6 | 41.5 |
| `pk-point-lookup` (16 keys) | `real_time` | 272 | 7.2 | 17.4 | 33.2 |
| `pk-point-lookup` (16 keys) | `wait_indexed` | 289 | 7.0 | 20.0 | 34.9 |
| `error-prefix-scan` | `indexed` | 212 | 21.2 | 37.5 | 76.1 |
| `error-prefix-scan` | `real_time` | 211 | 20.3 | 36.1 | 68.7 |
| `error-prefix-scan` | `wait_indexed` | 174 | 20.8 | 33.6 | 54.9 |
| `experiment-version` | `indexed` | 290 | 19.1 | 32.0 | 57.0 |
| `experiment-version` | `real_time` | 275 | 20.4 | 38.1 | 59.8 |
| `experiment-version` | `wait_indexed` | 260 | 19.7 | 38.6 | 79.4 |
| `wide-site-summary` | `indexed` | 173 | 31.1 | 69.4 | 118.5 |
| `wide-site-summary` | `real_time` | 190 | 29.1 | 61.7 | 122.6 |
| `wide-site-summary` | `wait_indexed` | 221 | 29.8 | 59.5 | 96.8 |
| `device-timeline` | `indexed` | 296 | 15.0 | 27.4 | 42.8 |
| `device-timeline` | `real_time` | 292 | 14.6 | 31.3 | 57.5 |
| `device-timeline` | `wait_indexed` | 268 | 14.6 | 32.3 | 43.3 |
| `distinct-devices` | `indexed` | 293 | 55.2 | 86.8 | 140.0 |
| `distinct-devices` | `real_time` | 283 | 54.4 | 95.7 | 129.6 |
| `distinct-devices` | `wait_indexed` | 276 | 54.7 | 92.7 | 156.9 |
| `write/insert` (100 rows/batch) | write (85%) | 24,494 | 6.8 | 14.2 | 18.3 |
| `write/delete` (100 rows/batch) | write (2%) | 573 | 4.7 | 15.0 | 22.6 |
| `write/correct` (100 rows/batch) | write (3%) | 841 | 6.6 | 13.5 | 17.4 |
| `write/update` (100 rows/batch) | write (10%) | 2,892 | 5.1 | 17.2 | 26.8 |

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

`I`, `Q` and `C` are the committed, indexed and checkpointed revisions. Host CPU, watermark, backlog and retained view statistics use 240 load intervals per round. Averages use the arithmetic mean. Percentiles use nearest rank. Thread CPU totals and resource peaks for memory and disk include drain. Checkpoint counts use changes in `checkpoint_builds` during load and drain. Cumulative maxima include preload and cover the run through the end of the load window.

`scan_files` counts the first successful physical open of each base or patch object per query. A query can use cached decoded columns without opening the object. Segment requests can use the cache. Neither counter measures S3 requests. The CRC32C counter measures segment bytes checked across the process.

The report lists `resident_cache_bytes` in `unavailable_metrics`. The interval and round engine snapshots leave it null. The separate `diagnostics.after_drain` snapshot reports the total cache charge (`resident_cache_bytes`) and its decoded portion (`decoded_charged_bytes`). These charges include evicted buffers that readers still pin. The report gives no separate decoded-column hit rate.

| Metric (load-window deltas unless noted) | Round 1 | Round 2 | Round 3 |
| --- | ---: | ---: | ---: |
| Checkpoints (`load + drain`) / drain time | `0 + 0` / `9 ms` | `11 + 1` / `4,411 ms` | `21 + 1` / `6,676 ms` |
| `Q - C` avg / max (revisions) | `0 / 0` | `928 / 1,694` | `1,512 / 2,626` |
| `I - Q` p95 / max (revisions) | `0 / 0` | `1 / 1` | `1 / 2` |
| Max `index_backlog` / `retained_view` | `0.0 KiB` / `0.0 MiB` | `32.4 KiB` / `37.0 MiB` | `64.2 KiB` / `37.7 MiB` |
| Engine thread CPU (`read / checkpoint / write / index`) | `166.3 / 0.0 / 0.0 / 0.0 s` | `206.7 / 43.3 / 17.8 / 12.3 s` | `237.2 / 87.1 / 37.6 / 27.6 s` |
| Other thread CPU (`maintenance / driver / other`) | `0.1 / 1.2 / 2.3 s` | `27.6 / 23.4 / 3.4 s` | `74.4 / 48.5 / 4.5 s` |
| First object opens (`scan_files`) / segment requests | `43 / 1,275` | `952 / 20,401` | `1,952 / 30,286` |
| Memory cache hits / misses / CRC32C bytes checked | `1.78 GiB` / `0 B` / `0.0 MiB` | `2.49 GiB` / `0 B` / `188.1 MiB` | `2.74 GiB` / `0 B` / `439.3 MiB` |
| Cache charge after drain (`total / decoded`) | `1.13 GiB` / `0.98 GiB` | `2.53 GiB` / `2.23 GiB` | `4.74 GiB` / `4.15 GiB` |
| Tail rows after first filter / dynamic rows extracted / max poll (only max is cumulative) | `0.0M / 0.0M / 0.00 ms` | `139.8M / 13.3M / 19.21 ms` | `216.0M / 18.9M / 26.26 ms` |
| Read queue wait (`async / blocking`, total) | `151.8 / 11.7 ms` | `387.8 / 52.7 ms` | `1,446.0 / 151.4 ms` |
| Checkpoint stages (`sort / encode / upload / freeze`) | `0.0 / 0.0 / 0.0 / 0.0 s` | `6.1 / 15.2 / 5.1 / 41.7 s` | `18.1 / 51.3 / 10.1 / 82.9 s` |
| PK directory shards uploaded (`count / total / slowest cumulative`) | `0 / 0.0 ms / 598.1 ms` | `4 / 709.1 ms / 709.1 ms` | `18 / 3,752.5 ms / 830.4 ms` |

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
