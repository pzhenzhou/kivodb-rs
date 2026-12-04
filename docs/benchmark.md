# Benchmark

This page reports KivoDB's mixed analytical benchmark (`device-rich`) on a single AWS EC2 `m5.xlarge` instance backed by Amazon S3.

## Scenario and dataset

`kivodb-bench` (`device-rich`) models a device telemetry and event service running inside one application process (`4 vCPU`, `16 GiB RAM`, S3 `ap-southeast-2`). The service ingests continuous keyed mutations while running concurrent SQL aggregations, window scans, and batch primary-key lookups inside fixed memory and local disk limits.

- **Scale and steps**: Preload loads `3.00M` rows (`120.7 s`, `24,862 rows/s`, `65,000 rows/event-hour`, `~46.2` event-hours) across `200,000` devices (`20%` hot skew, `32` models, `256` sites, `16` event types), followed by a `30.0 s` checkpoint and `60 s` read-only cache warmup (`1,440` queries). Three `240 s` rounds then step write load from `0 rows/s` (Round 1, `3.00M` active rows) to `6,000 rows/s` (Round 2, `4.20M` active rows) and `12,000 rows/s` (Round 3, `6.60M` active rows, `136` Vortex files after drain) at a steady `24 QPS` read rate.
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
| **Query `indexed` / `real_time` p50** | **`8.7–38.4 ms`** | **`9.4–48.3 ms`** | **`12.4–67.0 ms`** |
| **Query `indexed` / `real_time` p99** | **`13.7–51.9 ms`** | **`21.5–88.2 ms`** | **`44.6–312.8 ms`** |
| **Query `wait_indexed` p50 / p99** | **`8.4–37.7` / `14.1–51.2 ms`** | **`9.7–47.4` / `20.2–100.2 ms`** | **`13.2–71.5` / `96.1–379.9 ms`** |
| **Write `insert` p50 / p99** (`85%`) | — | **`7.3` / `19.1 ms`** | **`10.2` / `33.4 ms`** |
| **Write `update` p50 / p99** (`10%`) | — | **`20.9` / `47.4 ms`** | **`27.7` / `97.7 ms`** |
| **Write `correct` / `delete` p99** (`5%`) | — | **`20.2` / `15.8 ms`** | **`42.9` / `51.5 ms`** |
| Host CPU (`avg / p95 / peak`) | `29.6% / 37.0% / 50.0%` | `45.7% / 66.3% / 86.4%` | `68.7% / 87.4% / 95.7%` |
| Peak RSS / min free RAM | `1.08 GiB` / `13.75 GiB` | `1.78 GiB` / `13.08 GiB` | `2.22 GiB` / `12.51 GiB` |
| Peak local disk | `589.8 MiB` | `805.0 MiB` | `1.18 GiB` |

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

With `mimalloc`, even the larger `6.60M`-row / `12,000 rows/s + 24 QPS` workload reported above uses only `2.22 GiB` peak RSS (`< 14%` of host RAM). We recommend enabling `--features mimalloc` for Linux production builds.

## Conclusions and CPU sizing

### Bottleneck analysis

On this `m5.xlarge` (`4 vCPU`, `16 GiB RAM`) instance, **CPU is the primary bottleneck; memory and local disk are not bottlenecks**:

- **CPU saturates first**: Round 3 (`12,000 rows/s + 24 QPS`, `6.60M` rows) averages `68.7%` host CPU (`p95 = 87.4%`, `peak = 95.7%`). Across the `240 s` window (`960 CPU-s` total host capacity), engine `read` (`366.6 s`), `checkpoint` (`122.5 s`), `write` (`80.1 s`), `index` (`28.9 s`), `maintenance` (`4.2 s`), and the in-process benchmark driver (`49.4 s`) all share `4` cores. Scaling concurrent QPS or ingestion rate further hits CPU saturation before any memory or disk limit is approached.
- **Memory is not a bottleneck**: Peak RSS reaches `2.22 GiB` out of `16 GiB` host RAM (`12.51 GiB` minimum free RAM; `12 GiB` configured `memory_limit`) while serving `119.91 GiB` of Tier-0 cache hits with zero query spills.
- **Local disk is not a bottleneck**: Peak local disk usage across WAL segments, local PK directory shards, and cache/checkpoint files is `1.18 GiB` (`1,204.9 MiB`) out of `32 GiB` (`< 4%` of the disk limit).

### Recommended CPU sizing

The guidance below is derived from the measured per-group CPU shares in [Appendix C](#c-watermarks-cpu-cache-and-checkpoint-breakdown) (larger instance sizes were not separately benchmarked in this report):

| Target workload profile | Recommended CPU / RAM | Suggested `threads` config | Rationale |
| --- | --- | --- | --- |
| Moderate mixed load / staging (`<= 12k rows/s`, `<= 24 QPS`) | `4 vCPU`, `16 GiB RAM` (e.g. `m5.xlarge`, tested here) | `threads.total = 9`, `read_ratio = 0.67` (`read=4`, `write=2`, `index/ckpt/maint=1`) | Handles sustained 12k/s + 24 QPS on `6.6M` rows with `p99 <= 380 ms`, though checkpoint bursts reach `95.7%` host CPU. |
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
| `fault-distribution` | `indexed` | 371 | 13.0 | 31.7 | 83.4 |
| `fault-distribution` | `real_time` | 397 | 12.4 | 36.7 | 107.5 |
| `fault-distribution` | `wait_indexed` | 432 | 13.2 | 39.8 | 130.4 |
| `pk-point-lookup` (16 keys) | `indexed` | 285 | 14.2 | 36.0 | 44.6 |
| `pk-point-lookup` (16 keys) | `real_time` | 272 | 14.5 | 37.9 | 76.5 |
| `pk-point-lookup` (16 keys) | `wait_indexed` | 289 | 15.2 | 43.5 | 116.4 |
| `error-prefix-scan` | `indexed` | 212 | 24.7 | 65.0 | 91.1 |
| `error-prefix-scan` | `real_time` | 211 | 23.8 | 58.7 | 154.6 |
| `error-prefix-scan` | `wait_indexed` | 174 | 25.7 | 57.4 | 96.1 |
| `experiment-version` | `indexed` | 290 | 26.6 | 63.0 | 122.6 |
| `experiment-version` | `real_time` | 275 | 27.4 | 81.2 | 129.5 |
| `experiment-version` | `wait_indexed` | 260 | 26.0 | 74.4 | 170.4 |
| `wide-site-summary` | `indexed` | 173 | 41.1 | 106.8 | 225.8 |
| `wide-site-summary` | `real_time` | 190 | 41.0 | 142.5 | 312.8 |
| `wide-site-summary` | `wait_indexed` | 221 | 41.4 | 170.4 | 258.4 |
| `device-timeline` | `indexed` | 296 | 50.4 | 157.8 | 298.0 |
| `device-timeline` | `real_time` | 292 | 54.7 | 141.7 | 222.7 |
| `device-timeline` | `wait_indexed` | 268 | 56.7 | 166.7 | 318.0 |
| `distinct-devices` | `indexed` | 293 | 67.0 | 170.2 | 260.9 |
| `distinct-devices` | `real_time` | 283 | 66.4 | 166.4 | 231.3 |
| `distinct-devices` | `wait_indexed` | 276 | 71.5 | 177.4 | 379.9 |
| `write/insert` (100 rows/batch) | write (85%) | 24,494 | 10.2 | 23.2 | 33.4 |
| `write/delete` (100 rows/batch) | write (2%) | 573 | 7.6 | 24.5 | 51.5 |
| `write/correct` (100 rows/batch) | write (3%) | 841 | 9.9 | 24.4 | 42.9 |
| `write/update` (100 rows/batch) | write (10%) | 2,892 | 27.7 | 65.9 | 97.7 |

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
| Checkpoints (`load + drain`) / drain time | `0` / `4 ms` | `11 + 1` / `4,223 ms` | `20 + 2` / `11,072 ms` |
| `Q - C` avg / max (revisions) | `0 / 0` | `1,246 / 2,154` | `1,797 / 3,019` |
| `I - Q` p95 / max (revisions) | `0 / 0` | `1 / 2` | `1 / 22` |
| Max `index_backlog` / `retained_view` | `0 B` / `0 MiB` | `83.2 KiB` / `53.2 MiB` | `848.4 KiB` / `67.7 MiB` |
| Engine thread CPU (`read / checkpoint / write / index`) | `274.9 / 0.0 / 0.0 / 0.0 s` | `311.6 / 51.2 / 34.7 / 13.5 s` | `366.6 / 122.5 / 80.1 / 28.9 s` |
| Other thread CPU (`maintenance / driver / other`) | `0.9 / 1.1 / 1.7 s` | `2.6 / 21.5 / 2.9 s` | `4.2 / 49.4 / 4.2 s` |
| Base files scanned / segment reads | `51,819 / 2,582,331` | `41,047 / 2,293,573` | `37,646 / 2,349,931` |
| Memory cache hits / misses / boundary CRC32C verified | `87.51 GiB` / `0 B` / `176.9 MiB` | `105.03 GiB` / `0 B` / `598.3 MiB` | `119.91 GiB` / `0 B` / `736.4 MiB` |
| Hot-tail rows scanned / dynamic rows extracted / max poll (cum.) | `0 / 0 / 0.00 ms` | `199.9M / 16.8M / 9.04 ms` | `265.8M / 21.3M / 36.55 ms` |
| Read queue wait (`async / blocking`, total across round) | `108.3 / 11.9 ms` | `324.8 / 77.7 ms` | `1,128.6 / 435.5 ms` |
| Checkpoint stages (`sort / encode / upload / freeze`) | `0 / 0 / 0 / 0 ms` | `1.4 / 27.8 / 1.7 / 29.4 s` | `3.6 / 71.5 / 3.9 / 64.5 s` |
| PK directory shards uploaded (`count / total / slowest cum.`) | `0 / 0 ms / —` | `3 / 2,330.0 ms / 2,330.0 ms` | `4 / 3,346.2 ms / 3,346.1 ms` |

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
  --rows-per-event-hour 65000 \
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
