# Benchmark

This page reports KivoDB's mixed analytical benchmark (`device-rich`) on a single AWS EC2 `m5.xlarge` instance backed by Amazon S3.

## Scenario and dataset

`kivodb-bench` (`device-rich`) models a device telemetry and event service running inside one application process (`4 vCPU`, `16 GiB RAM`, S3 `ap-southeast-2`). The service ingests continuous keyed mutations while running concurrent SQL aggregations, window scans, and batch primary-key lookups inside fixed memory and local disk limits.

- **Scale and steps**: Preload loads `3.00M` rows (`125.2 s`, `23,962 rows/s`, `70,000 rows/event-hour`, `~42.9` event-hours) across `100,000` devices (`20%` hot skew, `200,000` active mutable keys, `32` models, `256` sites, `16` event types), followed by a `28.7 s` checkpoint and `60 s` read-only cache warmup (`1,440` queries). Three `240 s` rounds then step write load from `0 rows/s` (Round 1, `3.00M` rows) to `6,000 rows/s` (Round 2, `4.20M` rows) and `12,000 rows/s` (Round 3, `6.60M` rows, `136` Vortex files after drain) at a steady `24 QPS` read rate.
- **Write mix (`100 rows/batch`, `16` writers)**: `85%` insert (`Put` upsert), `10%` partial update (`site_id`, `is_fault`, `fault_code`), `3%` dynamic correction, `2%` delete.
- **Read mix (`24 QPS`, `12` readers)**: 7 SQL query families (see [Appendix B](#b-query-sql)) executed across 3 benchmark read modes: `indexed` (`Visibility::Indexed`), `real_time` (`Visibility::RealTime`), and `wait_indexed` (the client calls `await_queryable` on the latest committed write before running `Visibility::Indexed`).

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
| Object store / allocator | Amazon S3 (`ap-southeast-2`), `mimalloc` (`--features mimalloc`) |
| Engine limits | `memory_limit = 12 GiB`, `local_disk_space = 32 GiB`, `threads.total = 9` (`read=4`, `write=2`, `index/ckpt/maint=1`) |
| Checkpoint / shredding | `interval = 30s`, `rows_per_file = 65,536`, `upload_concurrency = 4`, `shred_max_fields = 16`, `shred_min_percent = 5` |
| Pass criteria | Completion `>= 99%`, `0` errors or timeouts, `p99 <= 1,000 ms`, bounded backlog |

## Results at a glance

All three rounds pass with `0` errors, `0` timeouts, and `100%` completion.

| Metric | Round 1 (Read-only) | Round 2 (Mixed 6k/s) | Round 3 (Mixed 12k/s) |
| --- | ---: | ---: | ---: |
| Write rate / read rate | `0 rows/s` / `24.0 QPS` | `6,000 rows/s` / `24.0 QPS` | `12,000 rows/s` / `24.0 QPS` |
| Active rows (`start → end`) | `3.00M → 3.00M` | `3.00M → 4.20M` | `4.20M → 6.60M` |
| Data files after drain (`shredded / total`) | `68 / 68` (`0` skips) | `91 / 91` (`0` skips) | `136 / 136` (`0` skips) |
| **Query `indexed` / `real_time` p50** | **`9.4–46.5 ms`** | **`11.4–62.5 ms`** | **`15.5–94.3 ms`** |
| **Query `indexed` / `real_time` p99** | **`15.4–58.9 ms`** | **`34.5–259.7 ms`** | **`102.0–470.8 ms`** |
| **Query `wait_indexed` p50 / p99** | **`9.7–45.8` / `15.8–57.5 ms`** | **`11.0–62.3` / `35.6–214.3 ms`** | **`14.9–98.8` / `197.4–546.3 ms`** |
| **Write `insert` p50 / p99** (`85%`) | — | **`8.6` / `23.1 ms`** | **`12.2` / `39.1 ms`** |
| **Write `update` p50 / p99** (`10%`) | — | **`25.8` / `61.4 ms`** | **`33.6` / `125.2 ms`** |
| **Write `correct` / `delete` p99** (`5%`) | — | **`20.8` / `18.9 ms`** | **`50.8` / `69.1 ms`** |
| Host CPU (`avg / p95 / peak`) | `33.7% / 41.9% / 47.5%` | `54.9% / 75.4% / 98.8%` | `76.8% / 93.5% / 98.5%` |
| Peak RSS / min free RAM | `1.03 GiB` / `13.60 GiB` | `1.81 GiB` / `12.76 GiB` | `2.29 GiB` / `12.45 GiB` |
| Peak local disk | `591.5 MiB` | `797.5 MiB` | `1.19 GiB` |

## Allocator impact (`system` vs `mimalloc`)

Building with `--features mimalloc` cuts process RSS by more than half under mixed Arrow, DataFusion, and Variant allocations. On an identical `m5.xlarge` A/B run (`1.20M → 4.20M` rows, `50,000 rows/event-hour`, `0 → 5,000 → 10,000 rows/s` write + `20 QPS` read), both allocators passed all three rounds with `0` errors while `mimalloc` reduced peak RSS by `2.12×` to `2.86×`:

| Metric (`1.20M → 4.20M` rows, `10k/s + 20 QPS`) | `system` allocator | `mimalloc` (`--features mimalloc`) | Delta |
| --- | ---: | ---: | ---: |
| Round 1 peak RSS (`1.20M` rows) | `2.00 GiB` | **`0.70 GiB`** | **-65.0% (`2.86×` lower)** |
| Round 2 peak RSS (`2.20M` rows) | `2.62 GiB` | **`1.19 GiB`** | **-54.6% (`2.20×` lower)** |
| Round 3 peak RSS (`4.20M` rows) | `3.53 GiB` | **`1.67 GiB`** | **-52.7% (`2.12×` lower, `-1.86 GiB`)** |
| Round 3 min free RAM | `11.79 GiB` | **`12.95 GiB`** | `+1.16 GiB` |
| Round 3 query `indexed` / `real_time` p99 | `19.5–70.4 ms` | `18.6–91.7 ms` | Both `< 100 ms` |
| Round 3 write `insert` / `update` p99 | `20.1` / `37.7 ms` | `21.5` / `41.1 ms` | Parity |

With `mimalloc`, even the larger `6.60M`-row / `12,000 rows/s + 24 QPS` workload reported above uses only `2.29 GiB` peak RSS (`< 15%` of host RAM). We recommend enabling `--features mimalloc` for Linux production builds.

## Conclusions and CPU sizing

### Bottleneck analysis

On this `m5.xlarge` (`4 vCPU`, `16 GiB RAM`) instance, **CPU is the primary bottleneck; memory and local disk are not bottlenecks**:

- **CPU saturates first**: Round 3 (`12,000 rows/s + 24 QPS`, `6.60M` rows) averages `76.8%` host CPU (`p95 = 93.5%`, `peak = 98.5%`). Across the `240 s` window (`960 CPU-s` total host capacity), engine `read` (`420.9 s`), `checkpoint` (`131.6 s`), `write` (`87.6 s`), `index` (`30.9 s`), `maintenance` (`4.3 s`), and the in-process benchmark driver (`54.6 s`) all share `4` cores. Scaling concurrent QPS or ingestion rate further hits CPU saturation before any memory or disk limit is approached.
- **Memory is not a bottleneck**: Peak RSS reaches `2.29 GiB` out of `16 GiB` host RAM (`12.45 GiB` minimum free RAM; `12 GiB` configured `memory_limit`) while serving `119.83 GiB` of Tier-0 cache hits with zero query spills.
- **Local disk is not a bottleneck**: Peak local disk usage across WAL segments, local PK directory shards, and cache/checkpoint files is `1.19 GiB` (`1,219.7 MiB`) out of `32 GiB` (`< 4%` of the disk limit).

### Recommended CPU sizing

The guidance below is derived from the measured per-group CPU shares in [Appendix C](#c-watermarks-cpu-cache-and-checkpoint-breakdown) (larger instance sizes were not separately benchmarked in this report):

| Target workload profile | Recommended CPU / RAM | Suggested `threads` config | Rationale |
| --- | --- | --- | --- |
| Moderate mixed load / staging (`<= 12k rows/s`, `<= 24 QPS`) | `4 vCPU`, `16 GiB RAM` (e.g. `m5.xlarge`, tested here) | `threads.total = 9`, `read_ratio = 0.67` (`read=4`, `write=2`, `index/ckpt/maint=1`) | Handles sustained 12k/s + 24 QPS on `6.6M` rows with `p99 <= 547 ms`, though checkpoint bursts reach `98.5%` host CPU. |
| **Production mixed read + write baseline (recommended)** | **`8 vCPU`, `16–32 GiB RAM`** (e.g. `m5.2xlarge` / `c6i.2xlarge`) | `threads.total = 9`, `read_ratio = 0.67` (`read=4`, `write=2`, `index/ckpt/maint=1`) | Eliminates 4-core contention between foreground `read` (`4` workers) and concurrent `write`, `index`, `checkpoint`, and `maintenance` bursts, keeping tail latency flat during checkpoint encoding and shard rewrites. |
| High-QPS analytical + continuous mutation workloads | `16 vCPU`, `32–64 GiB RAM` (e.g. `m5.4xlarge` / `c6i.4xlarge`) | `threads.total = 15`, `read_ratio = 0.70` (`read=8`, `write=4`, `index/ckpt/maint=1`) | Scales concurrent DataFusion/Vortex scans, wider aggregation windows, and higher ingestion throughput with read-core count while keeping headroom for host and application threads. |

In general, size KivoDB instances by **vCPU count first** (preferring compute-balanced `8 vCPU` or `16 vCPU` instances with `2–4 GiB RAM per vCPU` and `--features mimalloc`) rather than over-provisioning RAM or local SSD capacity. When embedding KivoDB inside an application process, leave `1–2` vCPUs of headroom outside `threads.total` for application and network I/O threads.

## Scope

These measurements reflect a single-node `m5.xlarge` deployment with a warm Tier-0 memory cache, the `device-rich` workload, and the `mimalloc` allocator (`system` vs `mimalloc` memory comparison noted separately above). Cold object-store scans, working sets that spill to local disk or S3, and other schemas or query mixes produce different latency profiles.

---

## Appendix: detailed breakdown

### A. Round 3 per-operation latency (`12,000 rows/s` write + `24 QPS` read, `4.20M → 6.60M` rows)

| Operation | Policy / kind | Completed | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| `fault-distribution` | `indexed` | 371 | 17.0 | 80.0 | 250.0 |
| `fault-distribution` | `real_time` | 397 | 15.5 | 69.0 | 303.6 |
| `fault-distribution` | `wait_indexed` | 432 | 14.9 | 82.9 | 233.7 |
| `pk-point-lookup` (16 keys) | `indexed` | 285 | 18.0 | 48.3 | 102.0 |
| `pk-point-lookup` (16 keys) | `real_time` | 272 | 16.9 | 60.6 | 167.7 |
| `pk-point-lookup` (16 keys) | `wait_indexed` | 289 | 16.6 | 71.9 | 197.4 |
| `error-prefix-scan` | `indexed` | 212 | 33.8 | 126.0 | 343.0 |
| `error-prefix-scan` | `real_time` | 211 | 30.7 | 117.6 | 188.8 |
| `error-prefix-scan` | `wait_indexed` | 174 | 32.3 | 128.1 | 279.3 |
| `experiment-version` | `indexed` | 290 | 31.8 | 92.5 | 269.1 |
| `experiment-version` | `real_time` | 275 | 35.0 | 157.2 | 315.9 |
| `experiment-version` | `wait_indexed` | 260 | 32.5 | 166.4 | 323.6 |
| `wide-site-summary` | `indexed` | 173 | 59.1 | 166.0 | 265.5 |
| `wide-site-summary` | `real_time` | 190 | 59.0 | 224.8 | 313.6 |
| `wide-site-summary` | `wait_indexed` | 221 | 57.3 | 208.8 | 443.1 |
| `device-timeline` | `indexed` | 296 | 71.4 | 261.9 | 463.4 |
| `device-timeline` | `real_time` | 292 | 72.1 | 241.4 | 343.8 |
| `device-timeline` | `wait_indexed` | 268 | 79.4 | 294.7 | 491.3 |
| `distinct-devices` | `indexed` | 293 | 94.3 | 258.9 | 470.8 |
| `distinct-devices` | `real_time` | 283 | 92.5 | 234.2 | 367.9 |
| `distinct-devices` | `wait_indexed` | 276 | 98.8 | 258.6 | 546.3 |
| `write/insert` (100 rows/batch) | write (85%) | 24,494 | 12.2 | 26.7 | 39.1 |
| `write/delete` (100 rows/batch) | write (2%) | 573 | 9.4 | 29.0 | 69.1 |
| `write/correct` (100 rows/batch) | write (3%) | 841 | 12.4 | 28.0 | 50.8 |
| `write/update` (100 rows/batch) | write (10%) | 2,892 | 33.6 | 78.9 | 125.2 |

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

| Metric (load-window deltas unless noted) | Round 1 | Round 2 | Round 3 |
| --- | ---: | ---: | ---: |
| Checkpoints (`load + drain`) / drain time | `0` / `5 ms` | `11 + 1` / `5,244 ms` | `20 + 1` / `8,602 ms` |
| `Q - C` avg / max (revisions) | `0 / 0` | `1,286 / 2,205` | `1,927 / 3,373` |
| `I - Q` p95 / max (revisions) | `0 / 0` | `1 / 6` | `2 / 23` |
| Max `index_backlog` / `retained_view` | `0 B` / `0 MiB` | `249.5 KiB` / `53.1 MiB` | `956.7 KiB` / `78.8 MiB` |
| Engine thread CPU (`read / checkpoint / write / index`) | `316.6 / 0.0 / 0.0 / 0.0 s` | `377.7 / 58.4 / 40.7 / 15.4 s` | `420.9 / 131.6 / 87.6 / 30.9 s` |
| Other thread CPU (`maintenance / driver / other`) | `0.9 / 1.2 / 1.9 s` | `3.0 / 25.7 / 3.3 s` | `4.3 / 54.6 / 4.6 s` |
| Base files scanned / segment reads | `53,784 / 2,748,866` | `43,320 / 2,437,088` | `39,622 / 2,487,445` |
| Memory cache hits / misses / boundary CRC32C verified | `92.76 GiB` / `0 B` / `175.9 MiB` | `108.63 GiB` / `0 B` / `570.6 MiB` | `119.83 GiB` / `0 B` / `681.7 MiB` |
| Hot-tail rows scanned / dynamic rows extracted / max poll (cum.) | `0 / 0 / 0.00 ms` | `207.1M / 17.4M / 14.63 ms` | `281.4M / 22.0M / 41.73 ms` |
| Read queue wait (`async / blocking`, total across round) | `277.2 / 19.1 ms` | `685.2 / 166.3 ms` | `1,650.1 / 677.9 ms` |
| Checkpoint stages (`sort / encode / upload / freeze`) | `0 / 0 / 0 / 0 ms` | `1.6 / 31.5 / 1.9 / 31.4 s` | `3.9 / 83.9 / 4.1 / 64.7 s` |
| PK directory shards uploaded (`count / total / slowest cum.`) | `0 / 0 ms / —` | `3 / 2,896.0 ms / 2,896.0 ms` | `4 / 4,136.4 ms / 4,136.4 ms` |

### D. Benchmark command line

Build the release benchmark binary with `mimalloc`:

```sh
BIN=$(cargo bench --locked --features mimalloc --no-run --bench kivodb-bench --message-format=json \
  | python3 -c 'import json,sys; print([m["executable"] for m in map(json.loads,sys.stdin) if m.get("reason")=="compiler-artifact" and m["target"]["name"]=="kivodb-bench" and m.get("executable")][-1])')
```

Run the 3-round workload from the repository root:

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
  --duration 12m \
  --drain-seconds 180 \
  --rss-limit-mib 14336 \
  --local-disk-limit-mib 32768
```
