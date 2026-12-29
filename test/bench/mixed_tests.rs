#![allow(dead_code)]

#[path = "mixed/dynamic_tests.rs"]
mod dynamic_tests;
#[path = "mixed/engine.rs"]
mod engine;
#[path = "mixed/metrics.rs"]
mod metrics;
#[path = "mixed/operation.rs"]
mod operation;
#[path = "mixed/profile.rs"]
mod profile;
#[path = "mixed/resources.rs"]
mod resources;
#[path = "mixed/round.rs"]
mod round;
#[path = "mixed/schedule.rs"]
mod schedule;
#[path = "mixed/settings.rs"]
mod settings;
#[path = "mixed/workload.rs"]
mod workload;

use std::collections::HashSet;
use std::path::Path;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, BooleanArray, Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use kivodb::ddl::parse_create_table;
use serde_json::json;

use crate::operation::{Job, Mutation};
use crate::round::{Lane, Peaks, QueuedJob};
use crate::schedule::{Clock, Keys};
use crate::settings::{Arrival, Policy, Settings};
use crate::workload::{Generator, SchemaPhase};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[test]
fn fault_workload_has_independent_dimensions_and_consistent_corrections() {
    let generator = Generator::load(
        Path::new("test/bench/workloads/device.sql"),
        Path::new("test/bench/workloads/fault.toml"),
        47,
        100_000,
        16,
        &[],
    )
    .unwrap();
    let ids: Vec<i64> = (0..20_000).collect();
    let inserted = generator
        .batch(&ids, Mutation::Insert, SchemaPhase::Initial)
        .unwrap();
    let corrected = generator
        .batch(&ids, Mutation::Correct, SchemaPhase::Initial)
        .unwrap();

    let ins_models = inserted
        .column_by_name("device_model")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let ins_sites = inserted
        .column_by_name("site_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let ins_faults = inserted
        .column_by_name("is_fault")
        .unwrap()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    let ins_codes = inserted
        .column_by_name("fault_code")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();

    let mut fault_models = HashSet::new();
    let mut fault_sites = HashSet::new();
    let mut fault_pairs = HashSet::new();
    let mut fault_codes = HashSet::new();
    for row in 0..ids.len() {
        let is_fault = ins_faults.value(row);
        assert_eq!(
            is_fault,
            ins_codes.is_valid(row),
            "inserted row {row} must keep is_fault and fault_code consistent"
        );
        if is_fault {
            let model = ins_models.value(row);
            let site = ins_sites.value(row);
            fault_models.insert(model.to_owned());
            fault_sites.insert(site);
            fault_pairs.insert((model.to_owned(), site));
            fault_codes.insert(ins_codes.value(row).to_owned());
        }
    }
    assert_eq!(
        fault_models.len(),
        32,
        "all 32 models should observe faults"
    );
    assert!(
        fault_sites.len() > 180,
        "faults should span sites independently, got {}",
        fault_sites.len()
    );
    assert!(
        fault_pairs.len() > 300,
        "fault (model, site) groups must not collapse to <=128, got {}",
        fault_pairs.len()
    );
    assert!(
        fault_codes.len() >= 8,
        "fault_code should have multiple codes, got {:?}",
        fault_codes
    );

    let cor_sites = corrected
        .column_by_name("site_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let cor_faults = corrected
        .column_by_name("is_fault")
        .unwrap()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    let cor_codes = corrected
        .column_by_name("fault_code")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();

    let mut moved_faults = 0usize;
    let mut cleared_faults = 0usize;
    let mut promoted_faults = 0usize;
    for row in 0..ids.len() {
        let before_fault = ins_faults.value(row);
        let after_fault = cor_faults.value(row);
        assert_eq!(
            after_fault,
            cor_codes.is_valid(row),
            "corrected row {row} must keep is_fault and fault_code consistent"
        );
        if before_fault && after_fault && cor_sites.value(row) != ins_sites.value(row) {
            moved_faults += 1;
        }
        if before_fault && !after_fault {
            cleared_faults += 1;
        }
        if !before_fault && after_fault {
            promoted_faults += 1;
        }
    }
    assert!(moved_faults > 50, "corrections must move active faults");
    assert!(
        cleared_faults > 50,
        "corrections must clear false-positive faults"
    );
    assert!(
        promoted_faults > 50,
        "corrections must promote missed faults"
    );
}

#[test]
fn behavior_workload_has_independent_groups_multi_attributes_and_non_constant_values() {
    let dynamic_gen = Generator::load(
        Path::new("test/bench/workloads/behavior.sql"),
        Path::new("test/bench/workloads/behavior.toml"),
        47,
        100_000,
        16,
        &[],
    )
    .unwrap();
    let wide_gen = Generator::load(
        Path::new("test/bench/workloads/behavior-wide.sql"),
        Path::new("test/bench/workloads/behavior.toml"),
        47,
        100_000,
        16,
        &[],
    )
    .unwrap();
    assert_eq!(dynamic_gen.physical_columns, 10);
    assert_eq!(wide_gen.physical_columns, 650);
    assert_eq!(dynamic_gen.workload.users, 100_000);

    let ids: Vec<i64> = (0..8_192).collect();
    let _dynamic_batch = dynamic_gen
        .batch(&ids, Mutation::Insert, SchemaPhase::Initial)
        .unwrap();
    let wide_batch = wide_gen
        .batch(&ids, Mutation::Insert, SchemaPhase::Initial)
        .unwrap();
    assert_eq!(
        dynamic_gen.path_sample(),
        wide_gen.path_sample(),
        "DYNAMIC and wide arms must produce identical attribute distributions"
    );

    let models = wide_batch
        .column_by_name("device_model")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let sites = wide_batch
        .column_by_name("site_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let event_types = wide_batch
        .column_by_name("event_type")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let durations = wide_batch
        .column_by_name("duration_ms")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let experiments = wide_batch
        .column_by_name("experiment_id")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();

    let mut playback_models = HashSet::new();
    let mut duration_values = HashSet::new();
    let mut experiment_sites = HashSet::new();
    let mut experiment_values = HashSet::new();
    for row in 0..ids.len() {
        if event_types.value(row) == "playback" {
            playback_models.insert(models.value(row).to_owned());
            if durations.is_valid(row) {
                duration_values.insert(durations.value(row));
            }
        }
        if event_types.value(row) == "impression" && experiments.is_valid(row) {
            experiment_sites.insert(sites.value(row));
            experiment_values.insert(experiments.value(row).to_owned());
        }
    }
    assert_eq!(
        playback_models.len(),
        32,
        "playback must span all 32 device models"
    );
    assert!(
        duration_values.len() > 200,
        "duration_ms must not be constant, got {} distinct values",
        duration_values.len()
    );
    assert!(
        experiment_sites.len() > 50,
        "experiment impressions must not collapse to 4 sites, got {}",
        experiment_sites.len()
    );
    assert_eq!(
        experiment_values.len(),
        8,
        "experiment_id should span all 8 configured experiments"
    );

    let sample = wide_gen.path_sample();
    let hist = sample["generated_rows_by_field_count"].as_array().unwrap();
    let total_fields: u64 = hist
        .iter()
        .enumerate()
        .map(|(fields, count)| fields as u64 * count.as_u64().unwrap())
        .sum();
    let avg_fields = total_fields as f64 / ids.len() as f64;
    assert!(
        avg_fields >= 6.0,
        "behavior rows should average >= 6 attributes, got {avg_fields:.2}"
    );
    let named = sample["named_attributes"].as_object().unwrap();
    let shred_eligible = named
        .values()
        .filter(|entry| entry["fraction"].as_f64().unwrap() >= 0.05)
        .count();
    assert!(
        shred_eligible >= 16,
        "at least 16 paths must compete for shred_max_fields=16, got {shred_eligible}"
    );

    // Verify base extra path stays stable on correction after SchemaPhase::Evolved.
    // Row 600 wraps modulo 557 (base vocabulary) to attr_043 instead of shifting to attr_600.
    let initial_single = wide_gen
        .batch(&[600], Mutation::Insert, SchemaPhase::Initial)
        .unwrap();
    let evolved_corrected = wide_gen
        .batch(&[600], Mutation::Correct, SchemaPhase::Evolved)
        .unwrap();
    let base_col = format!("attr_{:03}", 600usize % (621 - 64));
    assert!(
        initial_single
            .column_by_name(&base_col)
            .unwrap()
            .is_valid(0),
        "initial row must set its base extra path"
    );
    assert!(
        evolved_corrected
            .column_by_name(&base_col)
            .unwrap()
            .is_valid(0),
        "evolved correction must preserve the row's base extra path"
    );
}

#[test]
fn burst_clock_never_skips_burst_windows_at_low_rate() {
    let start = Instant::now();
    let end = start + Duration::from_secs(20);
    let mut clock = Clock::new(start, 1.0, Arrival::Burst, 47, end);
    let mut burst_hits = [0usize; 5];
    let mut total = 0usize;
    while clock.next < end {
        let elapsed_secs = clock.next.duration_since(start).as_secs() as usize;
        if elapsed_secs.is_multiple_of(4) {
            burst_hits[elapsed_secs / 4] += 1;
        }
        total += 1;
        clock.advance(end);
    }
    assert_eq!(total, 20, "mean rate over 20s at 1.0/s must be 20 arrivals");
    assert_eq!(
        burst_hits,
        [3, 3, 3, 3, 3],
        "every 4-second cycle must hit the 1-second burst window"
    );
}

#[test]
fn lane_dispatch_skips_conflicting_head_while_preserving_per_key_order() {
    let now = Instant::now();
    let mut lane = Lane::new(Clock::new(now, 0.0, Arrival::Steady, 1, now), 4);
    lane.active_keys.insert(1);
    lane.queue.push_back(QueuedJob {
        due: now,
        job: Job::Write {
            op: Mutation::Correct,
            ids: vec![1, 2],
            phase: SchemaPhase::Initial,
        },
        bytes: 128,
    });
    lane.queue.push_back(QueuedJob {
        due: now,
        job: Job::Write {
            op: Mutation::Correct,
            ids: vec![2, 3],
            phase: SchemaPhase::Initial,
        },
        bytes: 128,
    });
    lane.queue.push_back(QueuedJob {
        due: now,
        job: Job::Write {
            op: Mutation::Insert,
            ids: vec![4, 5],
            phase: SchemaPhase::Initial,
        },
        bytes: 128,
    });
    // Index 0 conflicts with active key 1; index 1 conflicts with skipped key 2; index 2 is free.
    assert_eq!(lane.next_dispatch_index(), Some(2));
    assert!(lane.can_enqueue(100, 4, 200));
    assert!(!lane.can_enqueue(201, 4, 200));
}

#[test]
fn peaks_tracks_latest_lifetime_high_water_mark() {
    let mut peaks = Peaks::default();
    peaks.observe(
        &json!({
            "rss_bytes": 100,
            "process_lifetime_peak_rss_bytes": 120,
            "mem_available_bytes": 1000,
            "host_cpu_percent": 10.0,
            "process_user_cpu_s": 1.0,
            "process_system_cpu_s": 0.5,
        }),
        50,
    );
    peaks.observe(
        &json!({
            "rss_bytes": 110,
            "process_lifetime_peak_rss_bytes": 500,
            "mem_available_bytes": 800,
            "host_cpu_percent": 30.0,
            "process_user_cpu_s": 2.0,
            "process_system_cpu_s": 1.0,
        }),
        70,
    );
    assert_eq!(peaks.rss, Some(110));
    assert_eq!(peaks.lifetime_peak_rss, Some(500));
    assert_eq!(peaks.available, Some(800));
    assert_eq!(peaks.disk, 70);
}

#[test]
fn write_only_run_skips_idle_read_baseline_round() {
    let mut settings = Settings {
        read_qps: 0.0,
        write_batches_per_sec: 50.0,
        steps: vec![1.0, 2.0],
        ..Settings::default()
    };
    let write_only = schedule::round_plans(&settings);
    assert_eq!(write_only.len(), 2);
    assert_eq!(write_only[0].round_id, 1);
    assert!(write_only[0].is_mixed);
    assert_eq!(write_only[0].write_rate, 50.0);

    settings.read_qps = 10.0;
    let mixed = schedule::round_plans(&settings);
    assert_eq!(mixed.len(), 3);
    assert!(!mixed[0].is_mixed);
    assert_eq!(mixed[0].write_rate, 0.0);
    assert_eq!(mixed[1].round_id, 2);
    assert!(mixed[1].is_mixed);
}

#[test]
fn schemas_and_ec2_config_match_expectations() {
    let device_sql = std::fs::read_to_string("test/bench/workloads/device.sql").unwrap();
    let device_plan = parse_create_table(&device_sql).unwrap();
    let device_blooms = device_plan
        .spec
        .analytics
        .as_ref()
        .map(|spec| spec.layout.bloom_keys.len())
        .unwrap_or(0);
    assert_eq!(
        device_blooms, 0,
        "device.sql must not declare unused Bloom keys"
    );

    let behavior_sql = std::fs::read_to_string("test/bench/workloads/behavior.sql").unwrap();
    let behavior_plan = parse_create_table(&behavior_sql).unwrap();
    let behavior_blooms = behavior_plan
        .spec
        .analytics
        .as_ref()
        .map(|spec| spec.layout.bloom_keys.len())
        .unwrap_or(0);
    assert_eq!(
        behavior_blooms, 1,
        "behavior.sql should retain by_user Bloom"
    );

    let ec2: Settings = config::Config::builder()
        .add_source(config::Config::try_from(&Settings::default()).unwrap())
        .add_source(config::File::from(Path::new(
            "test/bench/workloads/ec2.toml",
        )))
        .build()
        .unwrap()
        .try_deserialize()
        .unwrap();
    assert_eq!(ec2.preload_rows, 2_400_000);
    assert_eq!(ec2.effective_rows_per_event_hour(), 100_000);
    assert_eq!(ec2.effective_preload_batch_rows(), 1000);
    assert_eq!(ec2.batch_rows, 100);
    assert_eq!(ec2.active_rows, 200_000);
}

#[test]
fn duration_flag_splits_total_measurement_time_and_enforces_mutual_exclusion() {
    // 20m across 5 rounds (1 read baseline + 4 mixed steps) => 240s each.
    let parsed = Settings::load_from(lexopt::Parser::from_args([
        "--duration",
        "20m",
        "--steps",
        "0.5,1,2,4",
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(parsed.duration, Some(Duration::from_secs(1200)));
    let plans = schedule::round_plans(&parsed);
    let durations: Vec<u64> = plans.iter().map(|plan| plan.duration.as_secs()).collect();
    assert_eq!(durations, vec![240, 240, 240, 240, 240]);

    // 1h write-only single step => 1 round of 3600s.
    let write_only = Settings::load_from(lexopt::Parser::from_args([
        "--duration",
        "1h",
        "--read-qps",
        "0",
        "--steps",
        "1",
    ]))
    .unwrap()
    .unwrap();
    let write_plans = schedule::round_plans(&write_only);
    assert_eq!(write_plans.len(), 1);
    assert_eq!(write_plans[0].duration, Duration::from_secs(3600));

    // Uneven split: 10s across 3 rounds => 4s, 3s, 3s (exact total 10s).
    let uneven = Settings::load_from(lexopt::Parser::from_args([
        "--duration",
        "10s",
        "--steps",
        "1,2",
    ]))
    .unwrap()
    .unwrap();
    let uneven_durations: Vec<u64> = schedule::round_plans(&uneven)
        .iter()
        .map(|plan| plan.duration.as_secs())
        .collect();
    assert_eq!(uneven_durations, vec![4, 3, 3]);

    // CLI --duration overrides round_seconds from --config file.
    let overridden = Settings::load_from(lexopt::Parser::from_args([
        "--config",
        "test/bench/workloads/ec2.toml",
        "--run-kind",
        "smoke",
        "--duration",
        "20m",
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(overridden.duration, Some(Duration::from_secs(1200)));

    // Mutually exclusive on CLI.
    assert!(
        Settings::load_from(lexopt::Parser::from_args([
            "--duration",
            "20m",
            "--round-seconds",
            "60",
        ]))
        .is_err()
    );

    // Invalid durations: zero, sub-second, shorter than round count, > 7d.
    for bad in ["0s", "500ms", "1s", "200h"] {
        assert!(
            Settings::load_from(lexopt::Parser::from_args(["--duration", bad])).is_err(),
            "duration {bad} should be rejected"
        );
    }

    // Config file specifying both duration and round_seconds is rejected unless CLI resolves it.
    let temp = tempfile::tempdir().unwrap();
    let both_path = temp.path().join("both.toml");
    std::fs::write(&both_path, "duration = \"20m\"\nround_seconds = 60\n").unwrap();
    assert!(
        Settings::load_from(lexopt::Parser::from_args([
            "--config",
            both_path.to_str().unwrap(),
        ]))
        .is_err()
    );

    // CLI --round-seconds overrides duration from config file.
    let dur_only_path = temp.path().join("dur.toml");
    std::fs::write(&dur_only_path, "duration = \"20m\"\n").unwrap();
    let cli_round = Settings::load_from(lexopt::Parser::from_args([
        "--config",
        dur_only_path.to_str().unwrap(),
        "--round-seconds",
        "5",
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(cli_round.duration, None);
    assert_eq!(cli_round.round_seconds, 5);
}

#[test]
fn device_rich_workload_generates_uid_event_names_and_tiered_dynamic_payloads() {
    let generator = Generator::load(
        Path::new("test/bench/workloads/device-rich.sql"),
        Path::new("test/bench/workloads/device-rich.toml"),
        47,
        50_000,
        16,
        &[],
    )
    .unwrap();
    assert_eq!(generator.workload.queries.len(), 7);
    let weight_sum: u32 = generator.workload.queries.iter().map(|q| q.weight).sum();
    assert_eq!(weight_sum, 100, "device-rich query weights must sum to 100");
    assert_eq!(generator.workload.checks.len(), 4);
    assert_eq!(
        generator.workload.update_columns,
        vec!["site_id", "is_fault", "fault_code"]
    );

    let ids: Vec<i64> = (0..1_000).collect();
    let batch = generator
        .batch(&ids, Mutation::Insert, SchemaPhase::Evolved)
        .unwrap();

    let device_ids = batch
        .column_by_name("device_id")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let event_names = batch
        .column_by_name("event_name")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let value_col = batch.column_by_name("value").unwrap();
    assert_eq!(
        value_col.null_count(),
        0,
        "device-rich dynamic value column must be populated on every row"
    );

    let mut distinct_devices = HashSet::new();
    let mut distinct_events = HashSet::new();
    for row in 0..ids.len() {
        let uid = device_ids.value(row);
        assert_eq!(uid.len(), 32, "device_id must be a 32-char hex UID: {uid}");
        assert!(
            uid.bytes().all(|b| b.is_ascii_hexdigit()),
            "device_id must be hex: {uid}"
        );
        distinct_devices.insert(uid.to_owned());

        let event = event_names.value(row);
        assert!(
            (6..=8).contains(&event.len()),
            "event_name must be 6..=8 chars: {event}"
        );
        distinct_events.insert(event.to_owned());
    }
    assert!(
        distinct_devices.len() > 800,
        "expected high device_id cardinality, got {}",
        distinct_devices.len()
    );
    assert_eq!(
        distinct_events.len(),
        16,
        "expected all 16 configured 6-8 char event names, got {:?}",
        distinct_events
    );

    let sample = generator.path_sample();
    let hist = sample["generated_rows_by_field_count"].as_array().unwrap();
    let total_fields: u64 = hist
        .iter()
        .enumerate()
        .map(|(fields, count)| fields as u64 * count.as_u64().unwrap())
        .sum();
    let avg_fields = total_fields as f64 / ids.len() as f64;
    assert!(
        avg_fields >= 7.0,
        "device-rich rows should average >= 7 dynamic keys, got {avg_fields:.2}"
    );
    assert!(
        sample["distinct_generated_paths"].as_u64().unwrap() >= 80,
        "expected >= 80 distinct dynamic paths, got {}",
        sample["distinct_generated_paths"]
    );

    // Partial update batch must carry only primary key + update_columns.
    let partial = generator
        .batch(&[0, 1, 2, 3], Mutation::Update, SchemaPhase::Evolved)
        .unwrap();
    let partial_schema = partial.schema();
    let partial_cols: HashSet<&str> = partial_schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(
        partial_cols,
        HashSet::from(["event_id", "site_id", "is_fault", "fault_code"]),
        "partial Mutation::Update must project only PK + update_columns"
    );

    // Verify Param::Device produces a 32-char uppercase hex UID for device-timeline queries.
    let timeline = generator
        .workload
        .queries
        .iter()
        .find(|q| q.id == "device-timeline")
        .unwrap();
    let (req, _) = generator.request(
        timeline,
        1,
        workload::EPOCH_US + workload::HOUR_US,
        50_000,
        70,
        20_000,
    );
    assert_eq!(req.params.len(), 3);
    let param_uid = req.params[0]
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(0);
    assert_eq!(param_uid.len(), 32);
    assert!(param_uid.bytes().all(|b| b.is_ascii_hexdigit()));

    // Verify pk-point-lookup expands {{pk_list}} to $1..$16 and binds 16 valid keys in [0, row_clock).
    let pk_query = generator
        .workload
        .queries
        .iter()
        .find(|q| q.id == "pk-point-lookup")
        .unwrap();
    assert!(
        pk_query.sql.contains("$1,$2") && pk_query.sql.contains("$16"),
        "pk-point-lookup must expand {{pk_list}} to 16 placeholders: {}",
        pk_query.sql
    );
    let (pk_req, _) = generator.request(
        pk_query,
        7,
        workload::EPOCH_US + workload::HOUR_US,
        50_000,
        70,
        10_000,
    );
    assert_eq!(pk_req.params.len(), 16);
    for param in &pk_req.params {
        let key = param
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert!(
            (0..50_000).contains(&key),
            "pk-point-lookup key {key} out of live range [0, 50_000)"
        );
    }
}

#[test]
fn queries_filter_lookback_windows_and_independent_policy_ordinals_work() {
    let filter = vec!["distinct-devices".to_owned(), "pk-point-lookup".to_owned()];
    let filtered = Generator::load(
        Path::new("test/bench/workloads/device-rich.sql"),
        Path::new("test/bench/workloads/device-rich.toml"),
        47,
        50_000,
        8,
        &filter,
    )
    .unwrap();
    let ids: Vec<&str> = filtered
        .workload
        .queries
        .iter()
        .map(|q| q.id.as_str())
        .collect();
    assert_eq!(ids, vec!["distinct-devices", "pk-point-lookup"]);

    assert!(
        Generator::load(
            Path::new("test/bench/workloads/device-rich.sql"),
            Path::new("test/bench/workloads/device-rich.toml"),
            47,
            50_000,
            8,
            &["does-not-exist".to_owned()],
        )
        .is_err(),
        "unknown query id in --queries must fail load"
    );

    // Hot vs cold lookback windows on distinct-devices (window=4h, lookback=24h).
    let query = &filtered.workload.queries[0];
    let end = workload::EPOCH_US + 30 * workload::HOUR_US;
    for ordinal in 0..32u64 {
        let (hot, window_hot) = filtered.request(query, ordinal, end, 1_500_000, 100, 100_000);
        assert!(window_hot);
        let hot_end = hot.params[1]
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0);
        assert_eq!(
            hot_end, end,
            "hot_window_percent=100 must pin window to end"
        );
    }
    let mut shifted = 0usize;
    for ordinal in 0..32u64 {
        let (cold, window_hot) = filtered.request(query, ordinal, end, 1_500_000, 0, 100_000);
        let cold_start = cold.params[0]
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0);
        let cold_end = cold.params[1]
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0);
        assert_eq!(window_hot, cold_end == end);
        assert_eq!(cold_end - cold_start, 4 * workload::HOUR_US);
        assert!(cold_end <= end && cold_end >= end - 24 * workload::HOUR_US);
        if cold_end < end {
            shifted += 1;
        }
    }
    assert!(
        shifted >= 28,
        "hot_window_percent=0 should shift lookback windows earlier, got {shifted}/32"
    );

    // Consecutive reads across different policies must carry distinct independent ordinals.
    let settings = Settings {
        policies: vec![Policy::RealTime, Policy::WaitIndexed, Policy::Indexed],
        ..Settings::default()
    };
    let mut ordinals = HashSet::new();
    for step in 0..9u64 {
        let Job::Read { ordinal, .. } = schedule::read(&settings, &filtered, 1, step, 50_000)
        else {
            panic!("expected read job");
        };
        ordinals.insert(ordinal);
    }
    assert_eq!(
        ordinals.len(),
        9,
        "every scheduled read across policies must get an independent ordinal"
    );
}

#[test]
fn row_steps_flag_generates_scale_plans_and_validates_strictly() {
    let defaults = Settings::default();
    assert_eq!(
        defaults.schema,
        Path::new("test/bench/workloads/device-rich.sql")
    );
    assert_eq!(
        defaults.workload,
        Path::new("test/bench/workloads/device-rich.toml")
    );
    assert_eq!(
        (
            defaults.insert_weight,
            defaults.update_weight,
            defaults.correct_weight,
            defaults.delete_weight,
        ),
        (85, 10, 3, 2)
    );

    let stepped = Settings::load_from(lexopt::Parser::from_args([
        "--row-steps",
        "1000000,2000000,3000000",
        "--steps",
        "1",
        "--round-seconds",
        "60",
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(stepped.effective_initial_rows(), 1_000_000);
    let plans = schedule::round_plans(&stepped);
    assert_eq!(plans.len(), 3);
    let targets: Vec<Option<usize>> = plans.iter().map(|p| p.target_rows).collect();
    assert_eq!(
        targets,
        vec![Some(1_000_000), Some(2_000_000), Some(3_000_000)]
    );

    // Multiple write steps per row-step scale: target_rows triggers topup on step 0 of each scale.
    let multi = Settings::load_from(lexopt::Parser::from_args([
        "--row-steps",
        "500,1000",
        "--steps",
        "0.5,1",
        "--batch-rows",
        "10",
        "--active-rows",
        "100",
    ]))
    .unwrap()
    .unwrap();
    let multi_plans = schedule::round_plans(&multi);
    assert_eq!(multi_plans.len(), 4);
    assert_eq!(
        multi_plans
            .iter()
            .map(|p| p.target_rows)
            .collect::<Vec<_>>(),
        vec![Some(500), None, Some(1000), None]
    );

    // Invalid row_steps combinations are rejected.
    for bad in [
        vec!["--row-steps", "2000,1000"],
        vec!["--row-steps", "1000,1000"],
        vec!["--row-steps", "0,1000"],
        vec!["--row-steps", "1000,2000", "--preload-rows", "500"],
    ] {
        assert!(
            Settings::load_from(lexopt::Parser::from_args(bad.clone())).is_err(),
            "expected invalid CLI args {bad:?} to fail"
        );
    }

    // Default 4-write weights exercise all four Mutation variants in Keys::job.
    let mut keys = Keys::new(&defaults);
    let mut seen = HashSet::new();
    for step in 0..500u64 {
        let Job::Write { op, .. } = keys
            .job(&defaults, workload::mix(step ^ 47), SchemaPhase::Initial)
            .unwrap()
        else {
            panic!("expected write job");
        };
        seen.insert(op.name());
    }
    assert_eq!(
        seen,
        HashSet::from(["insert", "update", "correct", "delete"]),
        "default weights must generate all four write mutation types"
    );
}

#[test]
fn warmup_seconds_flag_parses_defaults_and_validates() {
    let defaults = Settings::default();
    assert_eq!(defaults.warmup_seconds, 0);

    let parsed = Settings::load_from(lexopt::Parser::from_args([
        "--warmup-seconds",
        "30",
        "--duration",
        "20s",
        "--steps",
        "1",
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(parsed.warmup_seconds, 30);
    let plans = schedule::round_plans(&parsed);
    assert_eq!(plans.len(), 2);
    assert_eq!(plans[0].duration.as_secs(), 10);
    assert_eq!(plans[1].duration.as_secs(), 10);

    let disabled = Settings::load_from(lexopt::Parser::from_args(["--warmup-seconds", "0"]))
        .unwrap()
        .unwrap();
    assert_eq!(disabled.warmup_seconds, 0);

    assert!(
        Settings::load_from(lexopt::Parser::from_args(["--warmup-seconds", "86401"])).is_err(),
        "warmup exceeding 24h must fail validation"
    );
}

#[test]
fn proc_task_stat_parser_and_thread_group_deltas_handle_linux_comm_truncation() {
    // Linux truncates /proc/<pid>/task/<tid>/stat comm to 15 bytes and may include spaces/parens.
    assert_eq!(resources::thread_group("kivodb-read"), "read");
    assert_eq!(resources::thread_group("kivodb-write"), "write");
    assert_eq!(resources::thread_group("kivodb-index"), "index");
    assert_eq!(resources::thread_group("kivodb-checkpoi"), "checkpoint");
    assert_eq!(resources::thread_group("kivodb-maintena"), "maintenance");
    assert_eq!(resources::thread_group("bench-driver"), "driver");
    assert_eq!(resources::thread_group("kivodb-shutdown"), "other");

    let stat_line =
        "12345 (kivodb-checkpoi) R 1 123 123 0 -1 4194304 100 0 0 0 420 35 0 0 20 0 12 0 999";
    assert_eq!(
        resources::parse_task_stat(stat_line),
        Some(("kivodb-checkpoi".to_owned(), 455))
    );
    let weird_comm = "77 (worker (io) 1) S 1 1 1 0 -1 0 0 0 0 0 10 5 0 0";
    assert_eq!(
        resources::parse_task_stat(weird_comm),
        Some(("worker (io) 1".to_owned(), 15))
    );
    assert_eq!(resources::parse_task_stat("malformed line"), None);

    let mut peaks = Peaks::default();
    peaks.observe(
        &json!({
            "thread_cpu_s": {"read": 10.0, "write": 2.5, "checkpoint": 1.0, "driver": 0.5}
        }),
        0,
    );
    peaks.observe(
        &json!({
            "thread_cpu_s": {"read": 14.5, "write": 5.0, "checkpoint": 3.25, "driver": 1.5}
        }),
        0,
    );
    let delta = peaks.thread_cpu_seconds().expect("thread cpu delta");
    assert!((delta["read"] - 4.5).abs() < 1e-9);
    assert!((delta["write"] - 2.5).abs() < 1e-9);
    assert!((delta["checkpoint"] - 2.25).abs() < 1e-9);
    assert!((delta["driver"] - 1.0).abs() < 1e-9);
}

#[test]
fn growing_index_backlog_ignores_normal_pipeline_jitter_and_catches_real_growth() {
    assert_eq!(round::growing_index_backlog(&[0, 42_590, 127_799]), None);
    assert_eq!(
        round::growing_index_backlog(&[0, 500_000, round::GROWING_INDEX_BACKLOG_MIN_BYTES]),
        None
    );
    assert_eq!(
        round::growing_index_backlog(&[
            200_000,
            700_000,
            round::GROWING_INDEX_BACKLOG_MIN_BYTES + 1
        ]),
        Some([200_000, 700_000, round::GROWING_INDEX_BACKLOG_MIN_BYTES + 1])
    );
    assert_eq!(
        round::growing_index_backlog(&[2_000_000, 3_000_000, 2_500_000]),
        None
    );
}

#[test]
fn analytical_query_threads_only_overrides_the_six_scan_templates() {
    for args in [vec![], vec!["--analytical-query-threads", "2"]] {
        let explicit = !args.is_empty();
        let settings = Settings::load_from(lexopt::Parser::from_args(args))
            .unwrap()
            .unwrap();
        for name in [
            "distinct-devices",
            "device-timeline",
            "wide-site-summary",
            "error-prefix-scan",
            "experiment-version",
            "fault-distribution",
            "pk-point-lookup",
        ] {
            let mut request = kivodb::api::QueryRequest::new("SELECT 1");
            operation::apply_analytical_threads(
                &mut request,
                name,
                settings.analytical_query_threads,
            );
            assert_eq!(
                request.threads.map(|n| n.get()),
                (explicit && name != "pk-point-lookup").then_some(2)
            );
        }
        assert_eq!(
            serde_json::to_value(settings)
                .unwrap()
                .get("analytical_query_threads")
                .is_some(),
            explicit
        );
    }
}

#[test]
fn slow_queries_retains_the_threshold_and_bounded_ordinary_sample() {
    use std::fs;

    use operation::{Completion, Output, RequestTrace};
    use serde_json::Value;

    let dir = tempfile::tempdir().unwrap();
    let origin = Instant::now();
    let planned = origin + Duration::from_micros(42);
    let mut samples = metrics::SlowQueries::new(dir.path(), origin).unwrap();
    let mut completed = Completion {
        name: "query/distinct-devices/wait_indexed".into(),
        planned,
        submitted_at: Some(planned + Duration::from_micros(1)),
        finished: planned + Duration::from_micros(249_999),
        keys: Vec::new(),
        output: Output {
            query: Some(RequestTrace {
                id: "q2".into(),
                window_hot: false,
                progress_us: 3,
                query_open_us: 100,
                first_batch_exec_us: Some(249_881),
                stream_drain_us: Some(10),
                cursor_to_eof_us: 249_891,
            }),
            rows: 16,
            bytes: 700,
            index_wait: Some(Duration::from_micros(4)),
            lag: Some(1),
            ..Output::default()
        },
        error: None,
    };
    // Exhaust ordinary capacity before the first slow completion.
    for ordinal in 1..=20 * 1025 {
        samples.record(1, "run", &completed, ordinal).unwrap();
    }
    completed.finished = planned + Duration::from_millis(250);
    for ordinal in 1..=4097 {
        samples.record(2, "run", &completed, ordinal).unwrap();
    }
    samples.flush().unwrap();
    assert_eq!(samples.dropped_slow, 1);
    assert_eq!(samples.dropped_ordinary, 1);
    let file = fs::read_to_string(dir.path().join("slow_queries.jsonl")).unwrap();
    let mut lines = file.lines();
    let sample: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    for (field, expected) in [
        ("progress_us", 3),
        ("scheduling_us", 1),
        ("index_wait_us", 4),
        ("query_open_us", 100),
        ("first_batch_exec_us", 249_881),
        ("stream_drain_us", 10),
        ("planned_offset_us", 42),
        ("finished_offset_us", 250_041),
        ("returned_bytes", 700),
        ("rows", 16),
        ("lag", 1),
    ] {
        assert_eq!(sample[field], expected, "{field}");
    }
    assert_eq!(sample["name"], completed.name);
    assert_eq!(sample["query_id"], "q2");
    assert_eq!(sample["window_hot"], false);
    assert_eq!(sample["slow"], false);
    assert_eq!(sample["round_id"], 1);
    assert_eq!(lines.by_ref().take(1023).count(), 1023);
    let first_slow: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(first_slow["slow"], true);
    assert_eq!(first_slow["latency_us"], 250_000);
    assert_eq!(first_slow["round_id"], 2);
    assert_eq!(lines.count(), 4095);
}

#[test]
fn default_job_plans_match_all_three_locked_round_traces() {
    use sha2::{Digest, Sha256};

    // Contract and planned digests from performance run 6155f920. Replay
    // arrivals without creating a database or dispatching requests.
    let settings = Settings {
        run_kind: settings::RunKind::Performance,
        preload_rows: 3_000_000,
        active_rows: 200_000,
        batch_rows: 100,
        rows_per_event_hour: Some(70_000),
        read_qps: 24.0,
        write_batches_per_sec: 120.0,
        steps: vec![0.5, 1.0],
        round_seconds: 240,
        ..Settings::default()
    };
    let generator = Generator::load(
        &settings.schema,
        &settings.workload,
        settings.seed,
        settings.effective_rows_per_event_hour(),
        settings.pk_lookup_batch,
        &[],
    )
    .unwrap();
    let mut keys = Keys::new(&settings);
    let mut digests = Vec::new();
    for plan in schedule::round_plans(&settings) {
        let start = Instant::now();
        let end = start + plan.duration;
        let mut reads = Clock::new(
            start,
            plan.read_rate,
            settings.read_arrival,
            settings.seed ^ 1,
            end,
        );
        let mut writes = Clock::new(
            start,
            plan.write_rate,
            settings.write_arrival,
            settings.seed ^ 2,
            end,
        );
        let mut digest = Sha256::new();
        while reads.next.min(writes.next) < end {
            let (job, clock) = if reads.next <= writes.next {
                (
                    schedule::read(
                        &settings,
                        &generator,
                        plan.round_id,
                        reads.ordinal,
                        keys.next,
                    ),
                    &mut reads,
                )
            } else {
                let phase =
                    if plan.mixed_index == Some(0) && writes.next - start < plan.duration / 2 {
                        SchemaPhase::Initial
                    } else {
                        SchemaPhase::Evolved
                    };
                let random =
                    workload::mix(settings.seed ^ ((plan.round_id as u64) << 48) ^ writes.ordinal);
                (keys.job(&settings, random, phase).unwrap(), &mut writes)
            };
            schedule::digest(&mut digest, &job, clock.next - start);
            clock.advance(end);
        }
        digests.push(format!("{:x}", digest.finalize()));
    }
    assert_eq!(
        digests,
        [
            "da0c44b3de807cb3a64bae6096f6c0b5538f8b200916f51a88a8486a2a373cc5",
            "b8320b019a52680200c4040d7ca71ef8487cdd2cae9ada36d6eb32754e85de03",
            "6ccd1426ba74cb08da898fc57f450b9e1c4b1ac0081f91e0aeb98263f1b57e67",
        ]
    );
}

#[test]
fn runnable_delay_round_uses_load_boundaries_and_preserves_missing_data() {
    let start = json!({"thread_run_delay_s": {"read": 0.5}});
    let end = json!({"thread_run_delay_s": {"read": 1.75, "index": 0.25}});
    let delta = resources::run_delay_since(&start, &end).unwrap();
    assert_eq!(delta["read"], 1.25);
    assert_eq!(delta["index"], 0.25);
    assert!(resources::run_delay_since(&start, &json!({"thread_run_delay_s":null})).is_none());
    #[cfg(not(target_os = "linux"))]
    {
        let sample = resources::Sampler::default().sample();
        assert!(sample["thread_run_delay_s"].is_null());
        assert!(sample["thread_run_delay_delta_s"].is_null());
    }
}

#[test]
fn optional_perf_settings_validate_and_preserve_default_json() {
    let parse = |args: Vec<&str>| Settings::load_from(lexopt::Parser::from_args(args));
    let defaults = serde_json::to_value(parse(vec![]).unwrap().unwrap()).unwrap();
    assert!(defaults.get("perf_round").is_none());
    assert!(defaults.get("perf_seconds").is_none());
    let settings = parse(vec!["--perf-round", "3"]).unwrap().unwrap();
    assert_eq!(
        (settings.perf_round, settings.perf_seconds),
        (Some(3), None)
    );
    let settings = parse(vec!["--perf-seconds", "9", "--perf-round", "3"])
        .unwrap()
        .unwrap();
    assert_eq!(
        (settings.perf_round, settings.perf_seconds),
        (Some(3), Some(9))
    );
    assert!(parse(vec!["--perf-round", "0"]).is_err());
    assert!(parse(vec!["--perf-seconds", "0"]).is_err());
}

#[cfg(not(target_os = "linux"))]
#[test]
fn selected_profile_is_skipped_without_artifacts_off_linux() {
    let dir = tempfile::tempdir().unwrap();
    let mut profile = profile::Profile::new(dir.path());
    assert!(
        profile
            .start(3, Instant::now(), Duration::from_secs(240), None)
            .is_none()
    );
    profile.finish();
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[test]
fn query_quantiles_merge_samples_across_policies_only() {
    let mut buckets = metrics::Metrics::new();
    let mut expected = metrics::Distribution::default();
    for (policy, n, us) in [("real_time", 95, 10), ("indexed", 5, 500)] {
        let stats = buckets
            .entry(format!("query/path/one/{policy}"))
            .or_default();
        stats.finished = n;
        stats.completed_in_load = n - 1;
        for _ in 0..n {
            stats.latency.record(Duration::from_micros(us));
            expected.record(Duration::from_micros(us));
        }
        stats.latency.record(Duration::MAX);
        expected.record(Duration::MAX);
    }
    buckets.entry("write/insert".into()).or_default().finished = 7;
    let merged = metrics::query_aggregates(&buckets).unwrap();
    assert_eq!(merged.as_object().unwrap().len(), 1);
    let query = &merged["path/one"];
    assert_eq!(query["completed"], 100);
    assert_eq!(query["completed_in_load"], 98);
    assert_eq!(query["latency"], expected.json());
    assert_eq!(query["latency"]["p90_us"], 10);
    assert_eq!(query["latency"]["overflow"], 2);
    assert_eq!(query["index_wait"]["samples"], 0);
    assert!(query["index_wait"]["p95_us"].is_null());
}

#[test]
fn checkpoint_other_excludes_two_children_and_rejects_split_samples() {
    let mut end = json!({"checkpoint_sort_winners_us": 140, "checkpoint_cut_endpoint_us": 30,
        "checkpoint_prepare_columns_us": 50, "checkpoint_overlay_rebase_us": 20});
    let start = json!({"checkpoint_sort_winners_us": 50, "checkpoint_cut_endpoint_us": 10,
        "checkpoint_prepare_columns_us": 10});
    assert_eq!(metrics::checkpoint_sort_other_us(&start, &end), Some(30));
    end["checkpoint_sort_winners_us"] = json!(90);
    assert_eq!(metrics::checkpoint_sort_other_us(&start, &end), None);
}

#[test]
fn engine_hash_keeps_configured_namespace_and_non_path_options() {
    let mut config = json!({
        "wal":{"dir": "tmp/a/wal"}, "s3":{"prefix":"bench/a/"},
        "query":{"spill":{"dir":"spill"}, "cache":{"disk_io_threads":2,"disk_dir":"cache"}},
        "checkpoint":{"directory":"tmp/a/checkpoints"}
    });
    let expected = "9903e22c53bb89c22e8cc5ddaa1c13733ad394c0455d4fd97cb3ef4420053569";
    assert_eq!(
        metrics::engine_config_sha256(&config, "a").unwrap(),
        expected
    );
    config["s3"]["prefix"] = json!("bench/b/");
    config["wal"]["dir"] = json!("tmp/b/wal");
    assert_eq!(
        metrics::engine_config_sha256(&config, "b").unwrap(),
        expected
    );
    assert_ne!(
        metrics::engine_config_sha256(&config, "a").unwrap(),
        expected
    );
    config["query"]["cache"]["disk_io_threads"] = json!(null);
    assert_ne!(
        metrics::engine_config_sha256(&config, "b").unwrap(),
        expected
    );
}

#[test]
fn summary_separates_lifetime_highs_from_stage_deltas() {
    let dir = tempfile::tempdir().unwrap();
    let report = json!({"rounds":[{
        "round_id":1,
        "start":{"tail_poll_max_us":100},
        "end_of_load":{"tail_poll_max_us":100},
        "after_drain":{"tail_poll_max_us":120}
    }]});
    metrics::persist(dir.path(), &report).unwrap();
    let summary = std::fs::read_to_string(dir.path().join("summary.md")).unwrap();
    assert!(summary.contains("| 1 | tail_poll_max_us | 100 | 100 | 120 | false | true |"));
    assert!(!summary.contains("maxPoll"));
    assert!(summary.contains("Samples | p50 µs | p90 µs | p95 µs | p99 µs"));
}

#[test]
fn isolated_modes_plan_only_the_requested_lane() {
    let parse = |args: Vec<&str>| Settings::load_from(lexopt::Parser::from_args(args));
    assert!(json!(Settings::default()).get("mode").is_none());
    for args in [
        vec!["--mode", "cold-read"],
        vec!["--mode", "cold-read", "--queries", "dense,whole"],
        vec![
            "--mode",
            "cold-read",
            "--queries",
            "dense",
            "--policies",
            "real_time,indexed,wait_indexed",
        ],
        vec![
            "--mode",
            "cold-read",
            "--queries",
            "dense",
            "--warmup-seconds",
            "1",
        ],
        vec!["--mode", "warm-read"],
        vec!["--mode", "write", "--warmup-seconds", "1"],
        vec!["--mode", "write", "--write-batches-per-sec", "0"],
    ] {
        assert!(parse(args.clone()).is_err(), "{args:?}");
    }
    for (args, expected) in [
        (
            vec!["--mode", "cold-read", "--queries", "dense"],
            vec![(1.0, 0.0)],
        ),
        (
            vec!["--mode", "warm-read", "--warmup-seconds", "1"],
            vec![(12.0, 0.0)],
        ),
        (
            vec!["--mode", "write", "--steps", "1,2"],
            vec![(0.0, 12.0), (0.0, 24.0)],
        ),
    ] {
        let settings = parse(args).unwrap().unwrap();
        let plans = schedule::round_plans(&settings);
        assert_eq!(plans.len(), settings.planned_round_count());
        assert_eq!(
            plans
                .iter()
                .map(|p| (p.read_rate, p.write_rate))
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn implicit_and_explicit_mixed_settings_are_equivalent() -> Result<()> {
    let parse =
        |args: Vec<&str>| Settings::load_from(lexopt::Parser::from_args(args)).map(Option::unwrap);
    let defaults = parse(vec![])?;
    assert_eq!(defaults.mode, settings::Mode::Mixed);
    assert_eq!(json!(defaults), json!(Settings::default()));
    assert_eq!(json!(defaults), json!(parse(vec!["--mode", "mixed"])?));
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("settings.toml");
    let path = file.to_str().unwrap();
    let config = "policies = ['indexed', 'real_time']\nduration = '12m'\nsteps = [0.5, 1.0]";
    let cli = parse(vec![
        "--policies",
        "indexed,real_time",
        "--duration",
        "12m",
        "--steps",
        "0.5,1.0",
    ])?;
    for mode in ["", "mode = 'mixed'\n"] {
        std::fs::write(&file, format!("{mode}{config}"))?;
        let from_file = parse(vec!["--config", path])?;
        assert_eq!(from_file.mode, settings::Mode::Mixed);
        assert_eq!(json!(from_file), json!(cli));
    }
    let generator = Generator::load(&defaults.schema, &defaults.workload, 47, 70000, 16, &[])?;
    assert!(!generator.workload.report_base_vortex_bytes);
    assert!(
        json!(generator.workload)
            .get("report_base_vortex_bytes")
            .is_none()
    );
    Ok(())
}

#[test]
fn dynamic_focus_query_contract() -> Result<()> {
    let generator = Generator::load(
        Path::new("test/bench/workloads/dynamic-focus.sql"),
        Path::new("test/bench/workloads/dynamic-focus.toml"),
        47,
        70000,
        16,
        &[],
    )?;
    let workload = &generator.workload;
    assert!(workload.report_base_vortex_bytes);
    assert_eq!(workload.checks.len(), 9);
    assert_eq!(workload.queries.len(), 7);
    assert_eq!(workload.queries.iter().map(|q| q.weight).sum::<u32>(), 100);
    for (query, (id, weight)) in workload.queries.iter().zip([
        ("dense", 20),
        ("sparse", 15),
        ("missing", 10),
        ("mixed", 15),
        ("multi", 20),
        ("dynamic-in", 15),
        ("whole", 5),
    ]) {
        assert_eq!((query.id.as_str(), query.weight), (id, weight));
        assert_eq!((query.window_hours, query.lookback_hours), (1, 24));
        assert_eq!(json!(query.params), json!(["start", "end"]));
        let sql = query.sql.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            sql.contains(
                r#"WHERE "timestamp" >= $1 AND "timestamp" < $2 AND event_name <> 'probe'"#
            )
        );
        assert!(sql.ends_with("GROUP BY event_name ORDER BY event_name LIMIT 4"));
        assert!(!sql.contains("{{"));
        if id == "dynamic-in" {
            assert!(sql.contains("try_variant_get(value, '$.category', 'VARCHAR') IN ( 'checkout', 'transfer', 'purchase', 'register' )"));
        } else if id == "whole" {
            assert!(sql.contains("sum(octet_length(variant_to_json(value)))"));
        }
    }
    Ok(())
}

#[test]
fn dynamic_focus_payload_is_mixed_deterministic_and_bounded() {
    use arrow_array::{BinaryArray, StructArray};
    let load = |schema: &str| {
        Generator::load(
            Path::new(schema),
            Path::new("test/bench/workloads/dynamic-focus.toml"),
            47,
            1024,
            16,
            &[],
        )
    };
    assert!(
        load("test/bench/workloads/behavior-wide.sql")
            .err()
            .unwrap()
            .to_string()
            .contains("MIXED")
    );
    let generator = load("test/bench/workloads/dynamic-focus.sql").unwrap();
    assert_eq!(generator.physical_columns, 6);
    assert_eq!(generator.workload.queries.len(), 7);
    assert_eq!(generator.workload.update_columns, ["value"]);
    let mut bytes = 0;
    let mut text = 0;
    for start in (0..65536).step_by(4096) {
        let ids: Vec<i64> = (start..start + 4096).collect();
        let batch = generator
            .batch(&ids, Mutation::Insert, SchemaPhase::Initial)
            .unwrap();
        let value = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let [meta, data] = [0, 1].map(|i| {
            value
                .column(i)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
        });
        if start == 0 {
            assert_eq!(
                batch,
                generator
                    .batch(&ids, Mutation::Insert, SchemaPhase::Initial)
                    .unwrap()
            );
            let update = generator
                .batch(&ids, Mutation::Update, SchemaPhase::Evolved)
                .unwrap();
            assert_eq!(update.num_columns(), 2);
            assert_eq!(
                batch.column_by_name("event_id"),
                update.column_by_name("event_id")
            );
            assert_ne!(
                batch.column_by_name("value"),
                update.column_by_name("value")
            );
            let correct = generator
                .batch(&ids, Mutation::Correct, SchemaPhase::Evolved)
                .unwrap();
            assert_eq!(generator.path_sample()["distinct_generated_paths"], 136);
            for (op, records) in [
                (Mutation::Insert, &batch),
                (Mutation::Correct, &correct),
                (Mutation::Update, &update),
            ] {
                let actual = records.get_array_memory_size();
                let budget = generator.estimated_write_bytes(ids.len(), op);
                println!(
                    "{op:?} rows={} arrow_bytes={actual} budget={budget}",
                    ids.len()
                );
                assert!(budget >= actual);
            }
        }
        for (row, &id) in ids.iter().enumerate() {
            bytes += meta.value_length(row) as usize + data.value_length(row) as usize;
            let doc = parquet_variant::Variant::new(meta.value(row), data.value(row));
            let obj = doc.as_object().unwrap();
            assert_eq!(obj.get("dense").unwrap().as_string().unwrap().len(), 16);
            for name in ["p0", "p1", "p2", "p3", "p4"] {
                let field = obj.get(name).unwrap();
                let sibling = field.as_string().unwrap();
                assert_eq!(sibling.len(), 64);
                assert_ne!(&sibling[..32], &sibling[32..]);
            }
            assert_eq!(obj.get("category").unwrap().as_string().unwrap().len(), 8);
            let mixed = obj.get("mixed_val").unwrap();
            if id % 5 == 0 {
                assert!(mixed.as_string().unwrap().parse::<i64>().is_err());
                text += 1;
            } else {
                assert_eq!(mixed.as_int64(), Some(10_000_000_000 + id));
            }
            assert_eq!(obj.get("attr_000").is_some(), id % 64 == 0);
        }
        let rows = start + 4096;
        if matches!(rows, 16384 | 65536) {
            assert_eq!(bytes, if rows == 16384 { 7_750_333 } else { 31_001_527 });
            let ratio = bytes as f64 / (rows * 16) as f64;
            println!(
                "rows={rows} variant_bytes={bytes} target_bytes={} ratio={ratio:.4}",
                rows * 16
            );
            assert!((10.0..=30.0).contains(&ratio));
        }
    }
    assert_eq!(text, 13108);
}

#[test]
fn m9_bench_path_contract() -> Result<()> {
    use kivodb::api::PathEdit;
    use sha2::{Digest, Sha256};
    use workload::WriteBatch;

    let base = Path::new("test/bench/workloads");
    let control = base.join("dynamic-focus.toml");
    let candidate = base.join("dynamic-focus-path.toml");
    let load =
        |path: &Path| Generator::load(&base.join("dynamic-focus.sql"), path, 47, 70000, 16, &[]);
    let hash = |path: &Path| -> Result<String> {
        Ok(format!("{:x}", Sha256::digest(std::fs::read(path)?)))
    };
    assert_eq!(
        hash(&control)?,
        "38a586ef5d155c9696f3af24ad7c3c9969f246b2ecfbe4c17631b199dbf17b13"
    );
    assert_eq!(
        hash(&candidate)?,
        "6043d541052e34d5d7ba3a70e23ba5aff6ef4f15f8c2ea2752b5e2fe1822ed0f"
    );
    let root = load(&control)?;
    let path = load(&candidate)?;
    assert_eq!(root.ddl, path.ddl);
    assert_eq!(root.workload.update_columns, ["value"]);
    assert!(root.workload.update_path.is_none());
    assert!(path.workload.update_columns.is_empty());
    assert_eq!(
        json!(path.workload.update_path),
        json!({"column":"value","segments":["dense"],"attribute":"dense"})
    );
    assert_eq!(
        json!(&root.workload.queries[..6]),
        json!(&path.workload.queries[..6])
    );
    let whole = &path.workload.queries[6];
    assert_eq!((whole.id.as_str(), whole.weight), ("whole", 5));
    let sql = whole.sql.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(sql.contains("variant_to_json(value)") && sql.contains("event_name = 'error'"));
    assert!(sql.ends_with(r#"ORDER BY "timestamp" DESC LIMIT 100"#));

    let settings = Settings {
        batch_rows: 100,
        ..Default::default()
    };
    let phase = SchemaPhase::Evolved;
    let Job::Write {
        op: Mutation::Update,
        ids,
        ..
    } = Keys::new(&settings).job(&settings, u64::from(settings.insert_weight), phase)?
    else {
        panic!("expected update")
    };
    let WriteBatch::Update(control) = root.prepare(&ids, Mutation::Update, phase)? else {
        panic!("expected root update")
    };
    let WriteBatch::Paths(edit) = path.prepare(&ids, Mutation::Update, phase)? else {
        panic!("expected member update")
    };
    assert_eq!(edit.field, "value");
    assert_eq!(edit.keys.num_columns(), 1);
    assert_eq!(edit.keys, control.project(&[0])?);
    let [
        PathEdit::SetPath {
            path: segments,
            values,
        },
    ] = edit.edits.as_slice()
    else {
        panic!("expected one Set")
    };
    assert_eq!(segments.as_slice(), ["dense"]);
    let dense = values.as_any().downcast_ref::<StringArray>().unwrap();
    let docs = parquet_variant_compute::variant_to_json(control.column_by_name("value").unwrap())?;
    for i in 0..ids.len() {
        let doc: serde_json::Value = serde_json::from_str(docs.value(i))?;
        assert_eq!(doc["dense"], dense.value(i));
        assert_eq!(dense.value(i).len(), 16);
    }
    let stats = path.path_sample();
    assert_eq!(stats["distinct_generated_paths"], 1);
    assert_eq!(stats["generated_rows_by_field_count"][1], 100);
    assert_eq!(stats["path_update_rows"], 100);
    assert_eq!(stats["path_value_bytes"], 1600);
    for attr in &path.workload.attributes {
        let expected = if attr.name == "dense" { 100 } else { 0 };
        assert_eq!(stats["named_attributes"][&attr.name]["rows"], expected);
    }
    let WriteBatch::Delete(keys) = path.prepare(&ids, Mutation::Delete, phase)? else {
        panic!("expected delete")
    };
    assert_eq!(keys, edit.keys);
    let WriteBatch::Put(correct) = path.prepare(&ids, Mutation::Correct, phase)? else {
        panic!("expected put")
    };
    assert_eq!(correct, root.batch(&ids, Mutation::Correct, phase)?);
    assert_eq!(correct.num_columns(), 6);
    let WriteBatch::Paths(probe) = path.prepare(&[-1, -2, -3], Mutation::Update, phase)? else {
        panic!("expected probe edit")
    };
    let [PathEdit::SetPath { values, .. }] = probe.edits.as_slice() else {
        panic!("expected probe Set")
    };
    assert_eq!(
        values.as_any().downcast_ref::<StringArray>().unwrap(),
        &StringArray::from(vec!["updated-00000000"; 3])
    );
    let expected = path.probe_documents()?;
    let initial = path.batch(&[-1, -2], Mutation::Insert, phase)?;
    let before =
        parquet_variant_compute::variant_to_json(initial.column_by_name("value").unwrap())?;
    for (i, doc) in expected.iter().enumerate() {
        let mut wanted: serde_json::Value = serde_json::from_str(before.value(i))?;
        assert_eq!(wanted["category"], "settings");
        assert_eq!(wanted["mixed_val"], -(i as i64) - 1);
        for j in 0..5 {
            assert_eq!(wanted[format!("p{j}")].as_str().unwrap().len(), 64);
        }
        wanted["dense"] = json!("updated-00000000");
        assert_eq!(&wanted, doc);
    }
    assert_eq!(path.path_sample()["path_update_rows"], 100);

    let probes = workload::path::probe_edits()?;
    assert_eq!(probes.len(), 7);
    let mut state = None;
    for (edit, after) in probes {
        let (path, leaf) = match edit {
            PathEdit::SetPath { path, values } => {
                assert_eq!(values.null_count(), 0);
                let doc = parquet_variant_compute::variant_to_json(&values)?;
                (
                    path,
                    Some(serde_json::from_str::<serde_json::Value>(doc.value(0))?),
                )
            }
            PathEdit::UnsetPath { path } => (path, None),
        };
        assert_eq!(path[0], "__kivo_path_probe");
        state = if path.len() == 1 {
            leaf
        } else {
            assert_eq!(path[1], "child");
            if let Some(v) = leaf {
                Some(json!({"child":v}))
            } else {
                assert_eq!(state, Some(json!({"child":7})));
                Some(json!({}))
            }
        };
        assert_eq!(state, after);
    }
    assert!(state.is_none());

    let source = std::fs::read_to_string(candidate)?;
    let dir = tempfile::tempdir()?;
    let invalid = dir.path().join("invalid.toml");
    for (from, to) in [
        (
            "update_path =",
            "update_columns = [\"value\"]\nupdate_path =",
        ),
        ("column = \"value\"", "column = \"site_id\""),
        ("segments = [\"dense\"]", "segments = []"),
        ("attribute = \"dense\"", "attribute = \"unknown\""),
        ("attribute = \"dense\"", "attribute = \"mixed_val\""),
        ("name = \"p4\"", "name = \"dense\""),
    ] {
        std::fs::write(&invalid, source.replacen(from, to, 1))?;
        assert!(load(&invalid).is_err(), "{to}");
    }
    Ok(())
}
