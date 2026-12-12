# Benchmark

This page reports KivoDB's mixed analytical benchmark (`device-rich`) on a single AWS EC2 `m5.xlarge` instance backed by Amazon S3.

Report: `35071363-fcc0-426b-96bd-7225c9f481da` (`report.json` and `intervals.jsonl`). The values below come from this measured run. The report passed correctness and all three load rounds.

## Scenario and dataset

`kivodb-bench` (`device-rich`) models a device telemetry and event service running inside one application process (`4 vCPU`, `16 GiB RAM`, S3 `ap-southeast-2`). The service ingests continuous keyed mutations while running concurrent SQL aggregations, window scans, and batch primary-key lookups inside fixed memory and local disk limits.

- **Preload.** The driver loaded 3.00M rows in 116.6 s (25,735 rows/s). The data spans about 42.9 event-hours at 70,000 rows/event-hour. The generator models 100,000 devices with 20% hot skew, 200,000 active mutable keys, 32 device models, 256 sites and 16 event types.
- **Checkpoint and warmup.** The initial checkpoint took 33.3 s. The driver then completed 1,440 read-only queries in 60 s.
- **Load.** Each of the three rounds ran for 240 s at 24 queries/s. Writes stepped from 0 to 6,000 to 12,000 rows/s. The rounds ended with 3.00M, 4.20M and 6.60M active rows, respectively. The final drain left 136 Vortex files.
- **Write mix.** The driver used 16 writers and batches of 100 rows. It assigned 85% of batches to inserts (`Put` upserts), 10% to partial updates (`site_id`, `is_fault`, `fault_code`), 3% to dynamic corrections and 2% to deletes.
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
- **Online path evolution**: New sparse attributes (`attr_064..attr_127`) appear mid-run without schema changes. KivoDB shreds frequent paths (`>= 5%`, up to `16` fields/file) into typed Vortex columns (`136/136` files shredded, `0` skips) and keeps sparse paths in the Variant residual.
- **Mixed column and document queries**: Queries extract single typed paths (`try_variant_get`), group on multiple dynamic fields, and serialize full rows (`variant_to_json`) over the same column.

## Environment

| Item | Value |
| --- | --- |
| Instance / OS | AWS EC2 `m5.xlarge` (`4 vCPU`, `16 GiB RAM`), Linux `7.0.0-1018-aws` (`x86_64`), release build |
| Benchmark binary SHA-256 | `abf399e557b44170d2e175594d0d4a4700c13f93261a045601b7f55814c0f34d` |
| CPU topology (`lscpu`) | `x86_64`; `4 vCPU` = `2` physical cores × `2` threads per core; `1` socket; NUMA node `0`: CPUs `0-3` |
| Object store / allocator | Amazon S3 (`ap-southeast-2`), `mimalloc` (`--features mimalloc`) |
| Engine limits | `memory_limit = 12 GiB`, `local_disk_space = 32 GiB`, `threads.total = 9` (`read=4`, `write=2`, `index/ckpt/maint=1`) |
| Checkpoint / shredding | `interval = 30s`, `rows_per_file = 65,536`, `upload_concurrency = 4`, `shred_max_fields = 16`, `shred_min_percent = 5` |
| Pass criteria | Completion `>= 99%`, `0` errors or timeouts, `p99 <= 1,000 ms`, bounded backlog |

## Results at a glance

All three rounds passed. The driver completed 100% of planned operations with zero errors, timeouts or unsent operations. All latency tables use the report's end-to-end `latency` field, not `engine_latency`. Query latency runs from planned arrival through cursor exhaustion. Write latency runs from planned arrival through write completion. Each range gives the lowest and highest per-operation percentile for the indicated read modes.

| Metric | Round 1 (read-only) | Round 2 (6k write rows/s) | Round 3 (12k write rows/s) |
| --- | ---: | ---: | ---: |
| Write rate / read rate | `0 rows/s` / `24.0 QPS` | `6,000 rows/s` / `24.0 QPS` | `12,000 rows/s` / `24.0 QPS` |
| Active rows (`start → end`) | `3.00M → 3.00M` | `3.00M → 4.20M` | `4.20M → 6.60M` |
| Data files after drain (`shredded / total`) | `68 / 68` (`0` skips) | `91 / 91` (`0` skips) | `136 / 136` (`0` skips) |
| **Query `indexed` / `real_time` p50** | **`6.5–35.3 ms`** | **`6.5–43.0 ms`** | **`7.4–55.9 ms`** |
| **Query `indexed` / `real_time` p99** | **`9.1–42.0 ms`** | **`14.9–81.1 ms`** | **`28.7–150.7 ms`** |
| **Query `wait_indexed` p50 / p99** | **`6.1–34.6` / `7.5–41.4 ms`** | **`7.2–44.6` / `14.8–79.4 ms`** | **`7.7–54.6` / `30.6–125.2 ms`** |
| **Write `insert` p50 / p99** (`85%`) | — | **`6.1` / `14.8 ms`** | **`6.6` / `19.3 ms`** |
| **Write `update` p50 / p99** (`10%`) | — | **`11.4` / `31.0 ms`** | **`13.0` / `53.6 ms`** |
| **Write `correct` p50 / p99** (`3%`) | — | **`6.1` / `14.5 ms`** | **`6.5` / `17.3 ms`** |
| **Write `delete` p50 / p99** (`2%`) | — | **`4.4` / `17.3 ms`** | **`4.9` / `23.9 ms`** |
| Host CPU (`avg / p95 / peak`) | `18.3% / 25.2% / 28.8%` | `34.9% / 57.1% / 64.7%` | `51.1% / 68.9% / 79.8%` |
| Peak RSS / min available RAM | `2.14 GiB` / `12.55 GiB` | `3.74 GiB` / `10.69 GiB` | `6.52 GiB` / `7.47 GiB` |
| Peak local disk | `606.5 MiB` | `837.8 MiB` | `1.19 GiB` |

## Conclusions and CPU sizing

### Observed resource usage

- **CPU usage rose under mixed load.** At 12,000 write rows/s and 24 queries/s, Round 3 host CPU averaged 51.1%. The p95 was 68.9% and the peak was 79.8%. The four vCPUs supplied 960 CPU-s over the 240 s load window. Including drain, read workers used 257.8 CPU-s, checkpoint workers 100.2, write workers 42.3 and index workers 28.4. Maintenance used 3.9 CPU-s and the benchmark driver used 49.0. Read and checkpoint workers accounted for the largest CPU shares.
- **Memory had headroom.** Peak process RSS was 6.52 GiB, about 41% of the host's nominal 16 GiB. Available host RAM stayed at or above 7.47 GiB. This Linux run used `--features mimalloc`. The memory tier of `ReadCache` served 9.04 GiB of hit traffic in Round 3. Repeated reads count toward this total. The report gives no separate hit or residency figure for decoded physical columns.
- **Local disk had headroom.** Peak local disk usage was 1.19 GiB (1,218.4 MiB), less than 4% of the 32 GiB engine limit.

### CPU sizing scope

The tested configuration was `4 vCPU`, `16 GiB RAM`, and `threads.total = 9` with `read_ratio = 0.67` (`read=4`, `write=2`, `index/ckpt/maint=1`). It completed the measured 12,000 write rows/s and 24 queries/s workload. The largest per-operation p99 was 150.7 ms, with a peak host CPU usage of 79.8%.

Larger instances were not tested in this report. More CPU capacity is a candidate for a follow-up sizing test, not a measured guarantee of higher throughput or flat tail latency. An embedded deployment must also account for its application's CPU and memory use; runtime worker counts are not dedicated CPU cores.

## Scope

This report measures three load rounds on one `m5.xlarge` with a warm read cache and `mimalloc`. The highest tested load passed; the test did not determine the maximum sustainable capacity. Cold object-store reads, larger working sets, other query mixes, and different host contention can produce different latencies.

---

## Appendix: detailed breakdown

### A. Round 3 per-operation latency (`12,000 rows/s` write + `24 QPS` read, `4.20M → 6.60M` rows)

| Operation | Policy / kind | Completed | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| `fault-distribution` | `indexed` | 371 | 9.7 | 22.3 | 30.4 |
| `fault-distribution` | `real_time` | 397 | 10.2 | 17.1 | 28.7 |
| `fault-distribution` | `wait_indexed` | 432 | 10.0 | 19.5 | 30.6 |
| `pk-point-lookup` (16 keys) | `indexed` | 285 | 7.4 | 16.0 | 29.3 |
| `pk-point-lookup` (16 keys) | `real_time` | 272 | 8.1 | 17.6 | 29.8 |
| `pk-point-lookup` (16 keys) | `wait_indexed` | 289 | 7.7 | 18.6 | 42.3 |
| `error-prefix-scan` | `indexed` | 212 | 16.2 | 30.4 | 54.3 |
| `error-prefix-scan` | `real_time` | 211 | 17.1 | 29.3 | 38.2 |
| `error-prefix-scan` | `wait_indexed` | 174 | 17.5 | 33.0 | 75.1 |
| `experiment-version` | `indexed` | 290 | 21.2 | 34.6 | 47.9 |
| `experiment-version` | `real_time` | 275 | 22.6 | 40.1 | 53.2 |
| `experiment-version` | `wait_indexed` | 260 | 21.9 | 42.2 | 125.2 |
| `wide-site-summary` | `indexed` | 173 | 27.8 | 40.6 | 80.3 |
| `wide-site-summary` | `real_time` | 190 | 28.1 | 47.4 | 70.1 |
| `wide-site-summary` | `wait_indexed` | 221 | 28.3 | 43.0 | 82.2 |
| `device-timeline` | `indexed` | 296 | 15.2 | 30.9 | 44.2 |
| `device-timeline` | `real_time` | 292 | 15.7 | 35.6 | 42.9 |
| `device-timeline` | `wait_indexed` | 268 | 15.6 | 35.9 | 122.9 |
| `distinct-devices` | `indexed` | 293 | 54.6 | 85.3 | 122.6 |
| `distinct-devices` | `real_time` | 283 | 55.9 | 90.9 | 150.7 |
| `distinct-devices` | `wait_indexed` | 276 | 54.6 | 89.2 | 117.9 |
| `write/insert` (100 rows/batch) | write (85%) | 24,494 | 6.6 | 14.6 | 19.3 |
| `write/delete` (100 rows/batch) | write (2%) | 573 | 4.9 | 15.7 | 23.9 |
| `write/correct` (100 rows/batch) | write (3%) | 841 | 6.5 | 14.3 | 17.3 |
| `write/update` (100 rows/batch) | write (10%) | 2,892 | 13.0 | 33.4 | 53.6 |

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

I, Q and C are the ingested, queryable and checkpointed revisions. Host CPU averages and peaks use 240 load-interval samples per round. The averages use the arithmetic mean. Host CPU and watermark percentiles use nearest rank over the same samples. Thread CPU totals and resource peaks for memory and disk include drain. Checkpoint counts show load and drain separately. Cumulative maxima include preload and cover the run through the end of that load window.

| Metric (load-window deltas unless noted) | Round 1 | Round 2 | Round 3 |
| --- | ---: | ---: | ---: |
| Checkpoints (`load + drain`) / drain time | `0 + 0` / `9 ms` | `11 + 1` / `6,876 ms` | `19 + 1` / `8,602 ms` |
| `Q - C` avg / max (revisions) | `0 / 0` | `1,633 / 2,517` | `2,077 / 3,392` |
| `I - Q` p95 / max (revisions) | `0 / 0` | `1 / 1` | `1 / 10` |
| Max `index_backlog` / `retained_view` | `0.0 KiB` / `0.0 MiB` | `32.3 KiB` / `41.3 MiB` | `317.1 KiB` / `55.8 MiB` |
| Engine thread CPU (`read / checkpoint / write / index`) | `169.4 / 0.0 / 0.0 / 0.0 s` | `224.5 / 43.4 / 20.8 / 13.9 s` | `257.8 / 100.2 / 42.3 / 28.4 s` |
| Other thread CPU (`maintenance / driver / other`) | `0.9 / 1.4 / 2.4 s` | `2.3 / 24.5 / 3.7 s` | `3.9 / 49.0 / 4.8 s` |
| Base files scanned / segment requests | `833 / 30,484` | `805 / 19,239` | `1,739 / 41,094` |
| Memory cache hits / misses / boundary CRC32C verified | `2.88 GiB` / `0 B` / `176.8 MiB` | `3.80 GiB` / `0 B` / `507.3 MiB` | `9.04 GiB` / `0 B` / `706.2 MiB` |
| Tail rows after first filter / dynamic rows extracted / max poll (cumulative) | `0.0M / 0.0M / 0.00 ms` | `258.4M / 19.0M / 13.19 ms` | `300.7M / 23.0M / 15.43 ms` |
| Read queue wait (`async / blocking`, total) | `171.4 / 10.6 ms` | `442.3 / 41.9 ms` | `1,125.8 / 131.6 ms` |
| Checkpoint stages (`sort / encode / upload / freeze`) | `0.0 / 0.0 / 0.0 / 0.0 s` | `1.3 / 16.8 / 1.8 / 27.1 s` | `3.3 / 38.2 / 3.5 / 61.6 s` |
| PK directory shards uploaded (`count / total / slowest cumulative`) | `0 / 0.0 ms / 1,910.9 ms` | `2 / 2,129.3 ms / 2,129.3 ms` | `7 / 6,462.1 ms / 4,043.3 ms` |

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
