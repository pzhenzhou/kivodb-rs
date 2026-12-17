# Benchmark

This page reports KivoDB's mixed analytical benchmark (`device-rich`) on a single AWS EC2 `m5.xlarge` instance backed by Amazon S3.

Run `9324c624-06b3-465d-b93a-65e864940c3a` passed all four correctness checks and all three load rounds. This report uses `report.json` and `intervals.jsonl` from that run.

## Scenario and dataset

`kivodb-bench` (`device-rich`) models a device telemetry and event service running inside one application process (`4 vCPU`, `16 GiB RAM`, S3 `ap-southeast-2`). The service ingests continuous keyed mutations while running concurrent SQL aggregations, window scans, and batch primary-key lookups inside fixed memory and local disk limits.

- **Preload.** The driver loaded 3.00M rows in 92.6 s (32,400 rows/s). The data spans about 42.9 event-hours at 70,000 rows/event-hour. The generator models 100,000 devices with 20% hot skew, 200,000 active mutable keys, 32 device models, 256 sites and 16 event types.
- **Checkpoint and warmup.** The initial checkpoint took 27.5 s. The driver then completed 1,440 read-only queries in 60 s.
- **Load.** Each of the three rounds ran for 240 s at 24 queries/s. Writes stepped from 0 to 6,000 to 12,000 rows/s. The rounds ended with 3.00M, 4.20M and 6.60M active rows, respectively. After the final drain, the table had 134 base Vortex files. The engine produced 514 data files over the run. Of these, 134 were shredded base files. The other 380 are consistent with the fixed-column overrides for this workload.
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
- **Online path evolution**: New sparse attributes (`attr_064..attr_127`) appear mid-run without schema changes. KivoDB shreds frequent paths (`>= 5%`, up to `16` fields/file) into typed Vortex columns (`134/134` base files shredded, `0` workspace skips) and keeps sparse paths in the Variant residual.
- **Mixed column and document queries**: Queries extract single typed paths (`try_variant_get`), group on multiple dynamic fields, and serialize full rows (`variant_to_json`) over the same column.

## Environment

| Item | Value |
| --- | --- |
| Instance / OS | AWS EC2 `m5.xlarge` (`4 vCPU`, `16 GiB RAM`), Linux `7.0.0-1018-aws` (`x86_64`), release build |
| Benchmark binary SHA-256 | `51198a6cb60e656b34c970dd34b44068058f03a30fa40cccfc9a3a5e2bc8ba01` |
| CPU and driver | The benchmark detected `4` logical CPUs and used `2` driver threads. |
| Object store / allocator | Amazon S3 (`ap-southeast-2`), `mimalloc` (`--features mimalloc`) |
| Engine limits | `memory_limit = 12 GiB`, `local_disk_space = 32 GiB`, `threads.total = 9` (`read=4`, `write=2`, `index/ckpt/maint=1`) |
| Checkpoint / shredding | `interval = 30s`, `rows_per_file = 65,536`, `upload_concurrency = 4`, `shred_max_fields = 16`, `shred_min_percent = 5` |
| Pass criteria | Completion `>= 99%`, `0` errors or timeouts, `p99 <= 1,000 ms`, bounded backlog |

## Results at a glance

All three rounds passed. The driver completed every planned operation with zero errors, timeouts or unsent operations. The tables use end-to-end `latency`. Query latency runs from planned arrival through cursor exhaustion. Write latency runs from planned arrival through write completion. Each range gives the lowest and highest per-operation percentile for the indicated read modes.

KivoDB shredded all base files. The first count shows the base files in the table after drain. The second counts all data files produced up to that point, including earlier versions of fixed-column overrides. One override file can contain several columns.

| Metric | Round 1 (read-only) | Round 2 (6k write rows/s) | Round 3 (12k write rows/s) |
| --- | ---: | ---: | ---: |
| Write rate / read rate | `0 rows/s` / `24.0 QPS` | `6,000 rows/s` / `24.0 QPS` | `12,000 rows/s` / `24.0 QPS` |
| Active rows (`start → end`) | `3.00M → 3.00M` | `3.00M → 4.20M` | `4.20M → 6.60M` |
| Files after drain (`base / total produced`) | `67 / 67` (`0` skips) | `89 / 207` (`0` skips) | `134 / 514` (`0` skips) |
| **Query `indexed` / `real_time` p50** | **`5.0–33.2 ms`** | **`6.2–42.7 ms`** | **`7.6–58.2 ms`** |
| **Query `indexed` / `real_time` p99** | **`7.4–46.9 ms`** | **`14.5–69.9 ms`** | **`20.8–125.8 ms`** |
| **Query `wait_indexed` p50 / p99** | **`5.6–33.8` / `8.1–53.0 ms`** | **`6.9–43.0` / `15.6–70.5 ms`** | **`8.5–57.0` / `28.1–101.0 ms`** |
| **Write `insert` p50 / p99** (`85%`) | — | **`6.0` / `15.2 ms`** | **`6.6` / `18.3 ms`** |
| **Write `update` p50 / p99** (`10%`) | — | **`4.7` / `17.5 ms`** | **`5.0` / `25.9 ms`** |
| **Write `correct` p50 / p99** (`3%`) | — | **`6.2` / `14.5 ms`** | **`6.6` / `18.2 ms`** |
| **Write `delete` p50 / p99** (`2%`) | — | **`4.5` / `22.1 ms`** | **`4.6` / `24.4 ms`** |
| Host CPU (`avg / p95 / peak`) | `18.8% / 38.4% / 48.6%` | `37.0% / 55.7% / 60.9%` | `56.0% / 70.9% / 82.6%` |
| Peak RSS / min available RAM | `2.20 GiB` / `12.46 GiB` | `3.75 GiB` / `10.72 GiB` | `6.54 GiB` / `7.43 GiB` |
| Peak local disk | `628.1 MiB` | `906.7 MiB` | `1.09 GiB` |

## Conclusions and CPU sizing

### Observed resource usage

- **CPU usage rose under mixed load.** At 12,000 write rows/s and 24 queries/s, Round 3 host CPU averaged 56.0%. The p95 was 70.9% and the peak was 82.6%. The four vCPUs supplied 960 CPU-s during the 240 s load. Including drain, read workers used 238.7 CPU-s, maintenance workers 90.2 and checkpoint workers 83.8. The driver used 49.8 CPU-s, write workers 37.0, index workers 27.6 and other threads 4.5.
- **Memory had headroom.** Peak process RSS was 6.54 GiB, about 41% of the host's nominal 16 GiB. Available host RAM stayed at or above 7.43 GiB. This Linux run used `--features mimalloc`. The memory tier of `ReadCache` served 5.24 GiB of hits during the Round 3 load. This total includes repeated reads. The report gives no separate hit or residency figure for decoded physical columns.
- **Local disk had headroom.** Peak local disk usage was 1.09 GiB (1,114.5 MiB), or 3.4% of the 32 GiB engine limit.

### CPU sizing scope

The tested configuration used `4 vCPU`, `16 GiB RAM` and `threads.total = 9` with `read_ratio = 0.67` (`read=4`, `write=2`, `index/ckpt/maint=1`). It sustained 12,000 write rows/s and 24 queries/s. The largest per-operation p99 was 125.8 ms. Peak host CPU usage was 82.6%.

Larger instances were not tested in this report. A follow-up test could measure how more CPU capacity affects throughput and tail latency. An embedded deployment must also account for its application's CPU and memory use. Runtime worker counts are not dedicated CPU cores.

## Scope

This report measures three load rounds on one `m5.xlarge` with a warm read cache and `mimalloc`. The highest tested load passed. The test did not determine the maximum sustainable capacity. Cold object-store reads, larger working sets, other query mixes, and different host contention can produce different latencies.

---

## Appendix: detailed breakdown

### A. Round 3 per-operation latency (`12,000 rows/s` write + `24 QPS` read, `4.20M → 6.60M` rows)

| Operation | Policy / kind | Completed | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| `fault-distribution` | `indexed` | 371 | 10.6 | 21.8 | 31.9 |
| `fault-distribution` | `real_time` | 397 | 11.2 | 19.2 | 25.9 |
| `fault-distribution` | `wait_indexed` | 432 | 10.8 | 21.5 | 29.3 |
| `pk-point-lookup` (16 keys) | `indexed` | 285 | 7.6 | 15.3 | 20.8 |
| `pk-point-lookup` (16 keys) | `real_time` | 272 | 8.6 | 18.4 | 22.9 |
| `pk-point-lookup` (16 keys) | `wait_indexed` | 289 | 8.5 | 17.3 | 28.1 |
| `error-prefix-scan` | `indexed` | 212 | 20.7 | 38.6 | 53.6 |
| `error-prefix-scan` | `real_time` | 211 | 21.3 | 33.7 | 38.3 |
| `error-prefix-scan` | `wait_indexed` | 174 | 21.2 | 33.1 | 39.2 |
| `experiment-version` | `indexed` | 290 | 19.3 | 30.2 | 36.5 |
| `experiment-version` | `real_time` | 275 | 20.8 | 38.9 | 60.3 |
| `experiment-version` | `wait_indexed` | 260 | 20.1 | 35.0 | 44.7 |
| `wide-site-summary` | `indexed` | 173 | 29.9 | 44.9 | 68.6 |
| `wide-site-summary` | `real_time` | 190 | 30.5 | 47.3 | 81.5 |
| `wide-site-summary` | `wait_indexed` | 221 | 30.7 | 44.2 | 71.8 |
| `device-timeline` | `indexed` | 296 | 14.6 | 26.6 | 35.6 |
| `device-timeline` | `real_time` | 292 | 15.1 | 30.4 | 42.7 |
| `device-timeline` | `wait_indexed` | 268 | 15.4 | 30.7 | 56.1 |
| `distinct-devices` | `indexed` | 293 | 56.6 | 84.7 | 125.8 |
| `distinct-devices` | `real_time` | 283 | 58.2 | 82.0 | 95.2 |
| `distinct-devices` | `wait_indexed` | 276 | 57.0 | 82.9 | 101.0 |
| `write/insert` (100 rows/batch) | write (85%) | 24,494 | 6.6 | 14.3 | 18.3 |
| `write/delete` (100 rows/batch) | write (2%) | 573 | 4.6 | 15.9 | 24.4 |
| `write/correct` (100 rows/batch) | write (3%) | 841 | 6.6 | 14.4 | 18.2 |
| `write/update` (100 rows/batch) | write (10%) | 2,892 | 5.0 | 17.4 | 25.9 |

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

`I`, `Q` and `C` are the ingested, queryable and checkpointed revisions. Host CPU and watermark statistics use 240 load intervals per round. Averages use the arithmetic mean. Percentiles use nearest rank. Thread CPU totals and resource peaks for memory and disk include drain. Checkpoint counts use changes in `checkpoint_builds` during load and drain. Cumulative maxima include preload and cover the run through the end of the load window. File scans count base and override files. Repeated scans can count the same file more than once.

| Metric (load-window deltas unless noted) | Round 1 | Round 2 | Round 3 |
| --- | ---: | ---: | ---: |
| Checkpoints (`load + drain`) / drain time | `0 + 0` / `8 ms` | `11 + 1` / `4,452 ms` | `21 + 1` / `5,966 ms` |
| `Q - C` avg / max (revisions) | `0 / 0` | `911 / 1,743` | `1,727 / 2,868` |
| `I - Q` p95 / max (revisions) | `0 / 0` | `1 / 1` | `1 / 2` |
| Max `index_backlog` / `retained_view` | `0.0 KiB` / `0.0 MiB` | `32.3 KiB` / `37.2 MiB` | `63.7 KiB` / `37.3 MiB` |
| Engine thread CPU (`read / checkpoint / write / index`) | `158.9 / 0.0 / 0.0 / 0.0 s` | `202.8 / 32.9 / 17.7 / 12.5 s` | `238.7 / 83.8 / 37.0 / 27.6 s` |
| Other thread CPU (`maintenance / driver / other`) | `16.7 / 1.2 / 2.2 s` | `62.3 / 22.7 / 3.5 s` | `90.2 / 49.8 / 4.5 s` |
| Data files scanned / segment requests | `827 / 30,468` | `1,214 / 32,725` | `3,090 / 98,734` |
| Memory cache hits / misses / boundary CRC32C verified | `2.87 GiB` / `0 B` / `40.0 MiB` | `2.96 GiB` / `0 B` / `206.8 MiB` | `5.24 GiB` / `0 B` / `332.3 MiB` |
| Tail rows after first filter / dynamic rows extracted / max poll (only max is cumulative) | `0.0M / 0.0M / 0.00 ms` | `138.8M / 13.2M / 10.48 ms` | `244.1M / 20.0M / 18.81 ms` |
| Read queue wait (`async / blocking`, total) | `150.9 / 12.1 ms` | `418.2 / 45.3 ms` | `1,518.3 / 157.2 ms` |
| Checkpoint stages (`sort / encode / upload / freeze`) | `0.0 / 0.0 / 0.0 / 0.0 s` | `4.3 / 14.7 / 2.9 / 27.7 s` | `12.8 / 35.2 / 6.5 / 64.1 s` |
| PK directory shards uploaded (`count / total / slowest cumulative`) | `0 / 0.0 ms / 1,825.0 ms` | `2 / 2,275.6 ms / 2,275.6 ms` | `6 / 6,034.9 ms / 4,046.7 ms` |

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
