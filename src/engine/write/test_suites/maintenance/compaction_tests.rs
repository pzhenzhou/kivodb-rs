use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::{DEAD_WAIT_ROUNDS, PauseReason, Queue, Queued, State};
use crate::api::ServiceLifecycle;
use crate::checkpoint;
use crate::checkpoint::compaction::catalog::{Catalog, Generation};
use crate::checkpoint::compaction::plan::{Candidate, Reason};
use crate::checkpoint::compaction::select;
use crate::checkpoint::compaction::tests::entry;
use crate::common::config::CompactionConfig;
use crate::domain::error::EngineError;

fn candidate(config: &CompactionConfig) -> Candidate {
    let files = vec![
        entry("a", 1, 2, 2, 0, 200),
        entry("b", 5, 6, 2, 0, 200),
        entry("c", 9, 10, 2, 0, 200),
        entry("d", 13, 14, 2, 0, 200),
    ];
    select::evaluate(files.clone(), &files, config, config.fan_in, false)
        .unwrap()
        .candidate()
        .unwrap()
}
fn catalog(candidate: &Candidate, generation: u64) -> Catalog {
    let mut catalog = crate::checkpoint::compaction::tests::catalog(&candidate.inputs);
    catalog.generation = Generation(generation);
    catalog.layout = catalog.generation;
    catalog
}
#[tokio::test(start_paused = true)]
async fn no_benefit_capacity_pauses_and_layout_changes_release_records() {
    let config = CompactionConfig {
        no_benefit_entries: 1,
        ..Default::default()
    };
    let first = candidate(&config);
    let mut state = State {
        budget: config.input_bytes,
        ..Default::default()
    };
    state.admit(&first, &config, None).unwrap();
    state
        .finish(&first, Some(&EngineError::CompactionNoBenefit), &config)
        .unwrap();
    assert!(state.records[0].no_benefit);
    let mut second = first.clone();
    Arc::make_mut(&mut second.identity).cuts.push(vec![3]);
    assert!(state.admit(&second, &config, None).is_err());
    assert_eq!(state.pause, Some(PauseReason::NoBenefitCapacity));
    let at = state.paused_at.unwrap();
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(state.paused_at, Some(at));
    assert!(!state.space(1, &config));
    let unchanged = catalog(&first, 2);
    assert!(state.invalidate(&unchanged, &config).is_empty());
    assert_eq!(state.pause, Some(PauseReason::NoBenefitCapacity));
    let mut changed = unchanged;
    changed
        .insert(entry("new", 3, 4, 2, 0, 200).state.clone(), u64::MAX)
        .unwrap();
    let retired = state.invalidate(&changed, &config);
    assert_eq!(retired.len(), 1);
    assert_eq!(state.bytes, 0);
    assert!(state.pause.is_none());
}
#[tokio::test(start_paused = true)]
async fn bounded_attempts_backoff_and_aimd_reach_a_stopped_history() {
    let config = CompactionConfig {
        input_bytes: 4096,
        min_budget_bytes: 1024,
        max_attempts: 3,
        ..Default::default()
    };
    let first = candidate(&config);
    let mut state = State {
        budget: 4096,
        ..Default::default()
    };
    state.admit(&first, &config, None).unwrap();
    let failure = EngineError::MaintenanceDeadline { phase: "fixture" };
    for expected in [2048, 1024, 1024] {
        state.finish(&first, Some(&failure), &config).unwrap();
        assert_eq!(state.budget, expected);
    }
    assert_eq!(state.pause, Some(PauseReason::AttemptsExhausted));
    assert_eq!(state.records[0].attempts, 3);
    assert!(state.records[0].retry_at > Instant::now());
    state.finish(&first, None, &config).unwrap();
    assert_eq!(state.budget, 2048);
}
#[tokio::test(start_paused = true)]
async fn rolling_io_budget_waits_for_the_window_and_has_bounded_state() {
    let config = CompactionConfig {
        io_budget_bytes_per_window: 100,
        min_budget_bytes: 1,
        io_budget_window: Duration::from_secs(10),
        ..Default::default()
    };
    let mut state = State::default();
    state.charge_io(60, &config, Instant::now()).unwrap();
    assert!(state.charge_io(41, &config, Instant::now()).is_err());
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(state.charge_io(41, &config, Instant::now()).is_err());
    tokio::time::advance(Duration::from_secs(1)).await;
    state.charge_io(100, &config, Instant::now()).unwrap();
    assert_eq!(state.io_bytes, 100);
    let config = CompactionConfig {
        io_budget_bytes_per_window: 10000,
        ..config
    };
    for _ in 0..2000 {
        state.charge_io(1, &config, Instant::now()).unwrap();
    }
    assert_eq!(state.io.len(), 1024);
}
#[test]
fn dead_rows_are_selected_after_bounded_open_file_rounds() {
    let config = CompactionConfig::default();
    let mut files = vec![
        entry("a", 1, 2, 2, 0, 200),
        entry("b", 5, 6, 2, 0, 200),
        entry("c", 9, 10, 2, 0, 200),
        entry("d", 13, 14, 2, 0, 200),
    ];
    files.push(entry("dead", 20, 22, 3, 1, 3000));
    let catalog = crate::checkpoint::compaction::tests::catalog(&files);
    for round in 0..=DEAD_WAIT_ROUNDS {
        let selection = select::choose(
            &catalog,
            &config,
            4,
            round >= DEAD_WAIT_ROUNDS,
            u64::MAX,
            Instant::now() + Duration::from_secs(10),
            |_| false,
        )
        .unwrap();
        assert!(selection.dead_waiting);
        if round < DEAD_WAIT_ROUNDS {
            assert_eq!(selection.candidate.unwrap().reason, Reason::SmallFiles);
        } else {
            assert_eq!(selection.candidate.unwrap().reason, Reason::DeadRows);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn resume_and_reset_preserve_history_boundaries_and_valid_records() {
    let config = CompactionConfig {
        no_benefit_entries: 1,
        ..Default::default()
    };
    let plan = candidate(&config);
    let mut first = State::default();
    let mut other = State::default();
    for state in [&mut first, &mut other] {
        state.admit(&plan, &config, None).unwrap();
        state
            .finish(&plan, Some(&EngineError::CompactionNoBenefit), &config)
            .unwrap();
        assert_eq!(state.pause, Some(PauseReason::NoBenefitCapacity));
    }
    assert!(first.resume(&config).is_err());
    first.enabled = Some(false);
    first.enabled = Some(true);
    assert_eq!(first.records.len(), 1);
    assert!(first.records[0].no_benefit);
    first.reset_no_benefit();
    assert_eq!(first.resets, 1);
    assert_eq!(first.records.len(), 0);
    assert!(first.pause.is_none());
    assert_eq!(other.records.len(), 1);
    assert_eq!(other.pause, Some(PauseReason::NoBenefitCapacity));
    first.admit(&plan, &config, None).unwrap();
    first
        .finish(
            &plan,
            Some(&EngineError::MaintenanceDeadline { phase: "fixture" }),
            &config,
        )
        .unwrap();
    first.pause(PauseReason::AttemptsExhausted);
    first.resume(&config).unwrap();
    assert_eq!(first.records[0].attempts, 0);
    assert!(first.pause.is_none());
    let selected = select::choose(
        &catalog(&plan, 1),
        &config,
        4,
        false,
        u64::MAX,
        Instant::now() + Duration::from_secs(10),
        |candidate| {
            let identity = candidate.identity.as_ref();
            other
                .records
                .iter()
                .any(|r| r.no_benefit && r.identity.as_ref() == identity)
        },
    )
    .unwrap();
    assert!(selected.candidate.is_none());
}

#[tokio::test(start_paused = true)]
async fn quiet_threshold_and_flush_activity_do_not_bypass_other_gates() {
    let config = CompactionConfig {
        target_rows: 200,
        quiet_after: Duration::from_secs(10),
        ..Default::default()
    };
    let directory = tempfile::tempdir().unwrap();
    let mut settings = super::super::tests::config(&directory);
    settings.compaction = config.clone();
    let (_wal, _service, tables) = super::super::tests::fixture(&settings, &["quiet"]).await;
    let table = &tables[0];
    assert_eq!(
        super::super::compaction::lock(&table.inner)
            .unwrap()
            .threshold(&config, Instant::now()),
        4
    );
    let files = vec![
        entry("a", 1, 100, 100, 0, 1000),
        entry("b", 201, 300, 100, 0, 1000),
    ];
    assert!(
        select::evaluate(files.clone(), &files, &config, 4, false)
            .unwrap()
            .candidate()
            .is_none()
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(
        super::super::compaction::lock(&table.inner)
            .unwrap()
            .threshold(&config, Instant::now()),
        2
    );
    assert!(
        select::evaluate(files.clone(), &files, &config, 2, false)
            .unwrap()
            .candidate()
            .is_some()
    );
    let unbalanced = vec![
        entry("large", 1, 1000, 1000, 0, 10000),
        entry("small", 2, 3, 2, 0, 20),
    ];
    assert!(
        select::evaluate(unbalanced.clone(), &unbalanced, &config, 2, false)
            .unwrap()
            .candidate()
            .is_none()
    );
    let changed = Arc::new(catalog(&candidate(&config), 2));
    super::super::compaction::installed(&table.inner, Some(Ok(changed)), true, None).unwrap();
    assert_eq!(
        super::super::compaction::lock(&table.inner)
            .unwrap()
            .threshold(&config, Instant::now()),
        4
    );
    assert!(super::super::compaction::needs_check(&table.inner));
    table.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn competing_histories_use_the_highest_score_after_slot_release() {
    let directory = tempfile::tempdir().unwrap();
    let settings = super::super::tests::config(&directory);
    let (_wal, service, tables) = super::super::tests::fixture(&settings, &["low", "high"]).await;
    let held = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    let eligible_since = Instant::now().into_std();
    let job = |index: usize, score| Queued {
        table: tables[index].inner.clone(),
        score,
        eligible_since,
        automatic: false,
    };
    let config = CompactionConfig::default();
    let score = |files: Vec<Arc<checkpoint::compaction::catalog::Entry>>| {
        select::evaluate(files.clone(), &files, &config, config.fan_in, false)
            .unwrap()
            .candidate()
            .unwrap()
            .score
    };
    let rewrite = score(vec![checkpoint::compaction::tests::with_patch(
        &entry("a", 1, 10, 10, 3, 131072),
        64,
    )]);
    let open = score(
        (0..config.fan_in)
            .map(|i| entry(&format!("f{i}"), 1, 10, 10, 0, 8192))
            .collect(),
    );
    let mut older = job(0, rewrite);
    older.eligible_since -= Duration::from_secs(1);
    let mut aged = Queue {
        ready: vec![job(1, open), older],
        running: true,
    };
    assert_eq!(
        aged.take_highest().unwrap().table.definition.identity(),
        tables[0].identity()
    );
    let mut queue = Queue {
        ready: vec![job(0, rewrite), job(1, open)],
        running: true,
    };
    assert_eq!(service.compaction_space.available_permits(), 0);
    drop(held);
    let slot = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    // This is the same selection operation used by dispatch after acquiring a slot.
    let first = queue.take_highest().unwrap();
    assert_eq!(first.table.definition.identity(), tables[1].identity());
    assert_eq!(queue.ready.len(), 1);
    drop(first);
    drop(slot);
    let slot = service
        .compaction_space
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    assert_eq!(
        queue.take_highest().unwrap().table.definition.identity(),
        tables[0].identity()
    );
    drop(slot);
    for table in &tables {
        table.close().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn in_flight_io_keeps_its_charge_until_the_owner_finishes() {
    let config = CompactionConfig {
        io_budget_bytes_per_window: 100,
        io_budget_window: Duration::from_secs(10),
        ..Default::default()
    };
    let mut state = State {
        in_flight_io: 100,
        ..Default::default()
    };
    tokio::time::advance(Duration::from_secs(20)).await;
    assert!(state.charge_io(1, &config, Instant::now()).is_err());
    state.settle_io(&config, None).unwrap();
    assert_eq!(state.in_flight_io, 0);
    assert_eq!(state.io_bytes, 100);
    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(state.charge_io(1, &config, Instant::now()).is_err());
    tokio::time::advance(Duration::from_secs(1)).await;
    state.charge_io(100, &config, Instant::now()).unwrap();
    // Normal settlement releases unused bytes. A violated reservation must
    // remain visible even if the actual transfer exceeds the entire window.
    tokio::time::advance(Duration::from_secs(10)).await;
    for consumed in [30, 50, 500] {
        state.expire_io(&config, Instant::now());
        state.in_flight_io = 40;
        assert_eq!(
            state.settle_io(&config, Some(consumed)).is_err(),
            consumed > 40
        );
        assert_eq!(state.io_bytes, consumed);
        tokio::time::advance(Duration::from_secs(10)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn commit_feedback_excludes_unknown_resolution_wait() {
    let config = CompactionConfig::default();
    let mut state = State {
        budget: config.input_bytes,
        ..Default::default()
    };
    state.commit_start(Instant::now());
    tokio::time::advance(Duration::from_millis(10)).await;
    state.commit_observe(Instant::now(), true, &config);
    tokio::time::advance(Duration::from_secs(10)).await;
    state.commit_observe(Instant::now(), false, &config);
    assert_eq!(state.commit_window, Duration::from_millis(10));
    assert_eq!(state.unknown_wait, Duration::from_secs(10));
    assert_eq!(state.budget, config.input_bytes);
    state.commit_start(Instant::now());
    tokio::time::advance(config.commit_window_target + Duration::from_millis(1)).await;
    state.commit_observe(Instant::now(), false, &config);
    assert_eq!(state.budget, config.input_bytes / 2);
}

#[tokio::test(start_paused = true)]
async fn blocked_catalog_is_not_exhausted() {
    let cfg = CompactionConfig {
        quiet_after: Duration::from_secs(10),
        ..Default::default()
    };
    let plan = candidate(&cfg);
    let mut state = State::default();
    let account = crate::checkpoint::compaction::catalog::Accounting {
        ledger: Default::default(),
        limit: u64::MAX,
    };
    let files = Arc::new(crate::checkpoint::compaction::tests::catalog(&[
        entry("x", 1, 4, 2, 0, 200),
        entry("y", 2, 5, 2, 0, 200),
        entry("z", 3, 6, 2, 0, 200),
        entry("w", 4, 7, 2, 0, 200),
    ]));
    state.install_catalog(files.clone()).unwrap();
    for threshold in [cfg.fan_in, cfg.quiet_fan_in] {
        assert!(state.periodic_due(&cfg));
        let selected = select::choose_for_rewrite(
            &files,
            select::test_limits(&cfg, threshold == cfg.quiet_fan_in),
            threshold,
            false,
            u64::MAX,
            Instant::now() + Duration::from_secs(1),
            |_| true,
        )
        .unwrap();
        state
            .commit_selection(&selected, threshold, files.generation, &cfg, 1, &account)
            .unwrap();
        assert!(state.periodic_due(&cfg));
        assert!(state.exhausted.is_none() && state.unserviceable);
        tokio::time::advance(Duration::from_secs(60)).await;
    }
    assert!(state.periodic_due(&cfg));
    assert!(state.exhausted.is_none() && state.unserviceable);
    state.install_catalog(Arc::new(catalog(&plan, 2))).unwrap();
    assert!(state.periodic_due(&cfg));
}

#[test]
fn compaction_warning_requires_a_local_contribution() {
    let cfg = CompactionConfig::default();
    let files: Vec<_> = (0..cfg.warn_fanout)
        .map(|i| entry(&format!("f{i}"), 1, 100, 100, 0, 100))
        .collect();
    let unrelated = vec![
        entry("x", 200, 300, 100, 0, 100),
        entry("y", 300, 400, 100, 0, 100),
    ];
    let all = [files, unrelated.clone()].concat();
    let cfg = CompactionConfig {
        target_rows: 100,
        ..cfg
    };
    assert!(
        select::evaluate(unrelated, &all, &cfg, cfg.fan_in, false)
            .unwrap()
            .candidate()
            .is_none()
    );
}

#[tokio::test(start_paused = true)]
async fn m9_structural_trigger_and_idle_exhaustion() {
    let cfg = CompactionConfig::default();
    let mut state = State::default();
    let account = crate::checkpoint::compaction::catalog::Accounting {
        ledger: Default::default(),
        limit: u64::MAX,
    };
    let mut files =
        crate::checkpoint::compaction::tests::catalog(&[entry("solo", 1, 10, 10, 0, 100)]);
    state.install_catalog(Arc::new(files.clone())).unwrap();
    let selected = select::choose(
        &files,
        &cfg,
        cfg.fan_in,
        false,
        u64::MAX,
        Instant::now() + Duration::from_secs(1),
        |_| false,
    )
    .unwrap();
    state
        .commit_selection(&selected, cfg.fan_in, files.generation, &cfg, 1, &account)
        .unwrap();
    files.generation = Generation(2);
    state
        .record_installed(&Some(Ok(Arc::new(files))), true, None, &cfg)
        .unwrap();
    assert!(!state.is_dirty());
    tokio::time::advance(cfg.quiet_after).await;
    assert!(!state.periodic_due(&cfg));
}

#[tokio::test(start_paused = true)]
async fn m9_quiet_reopens_disjoint_and_equal_threshold() {
    for equal in [false, true] {
        let cfg = CompactionConfig {
            enabled: true,
            target_rows: 100,
            quiet_fan_in: if equal { 4 } else { 2 },
            ..Default::default()
        };
        let files = if equal {
            [40, 80, 40, 80]
                .into_iter()
                .enumerate()
                .map(|(i, n)| entry(&format!("f{i}"), 1, 100, n, 0, n * 10))
                .collect::<Vec<_>>()
        } else {
            vec![
                entry("a", 1, 50, 50, 0, 500),
                entry("b", 51, 100, 50, 0, 500),
            ]
        };
        let catalog = Arc::new(crate::checkpoint::compaction::tests::catalog(&files));
        let mut state = State::default();
        state.install_catalog(catalog.clone()).unwrap();
        let account = crate::checkpoint::compaction::catalog::Accounting {
            ledger: Default::default(),
            limit: u64::MAX,
        };
        let pick = |state: &mut State| {
            let pass = state.begin_selection(&cfg, Instant::now()).unwrap();
            select::choose_for_rewrite(
                &catalog,
                select::test_limits(&cfg, pass.quiet),
                pass.threshold,
                false,
                u64::MAX,
                Instant::now() + Duration::from_secs(1),
                |_| false,
            )
            .unwrap()
        };
        let active = pick(&mut state);
        assert!(active.candidate.is_none());
        state
            .commit_selection(&active, cfg.fan_in, catalog.generation, &cfg, 1, &account)
            .unwrap();
        assert!(!state.periodic_due(&cfg));
        tokio::time::advance(cfg.quiet_after).await;
        assert!(state.periodic_due(&cfg));
        let quiet = pick(&mut state).candidate.unwrap();
        assert_eq!(
            quiet.reason,
            if equal {
                Reason::Overlap
            } else {
                Reason::SmallFiles
            }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn m9_s1a_deferred_capacity_does_not_exhaust_layout() {
    let cfg = CompactionConfig::default();
    let files = Arc::new(catalog(&candidate(&cfg), 1));
    let account = crate::checkpoint::compaction::catalog::Accounting {
        ledger: Default::default(),
        limit: u64::MAX,
    };
    let mut state = State::default();
    state.install_catalog(files.clone()).unwrap();
    let mut pass = select::choose_for_rewrite(
        &files,
        select::test_limits(&cfg, false),
        cfg.fan_in,
        false,
        u64::MAX,
        Instant::now() + Duration::from_secs(1),
        |_| false,
    )
    .unwrap();
    pass.candidate = None;
    pass.capacity_conflict = true;
    state
        .commit_selection(&pass, cfg.fan_in, files.generation, &cfg, 1, &account)
        .unwrap();
    assert!(state.exhausted.is_none());
}

#[tokio::test(start_paused = true)]
async fn m9_s1a_input_shrinks_with_remaining_window() {
    let cfg = CompactionConfig {
        enabled: true,
        ..Default::default()
    };
    let mut state = State::default();
    state
        .charge_io(cfg.io_budget_bytes_per_window - 4096, &cfg, Instant::now())
        .unwrap();
    let pass = state.begin_selection(&cfg, Instant::now()).unwrap();
    assert!(pass.settings.input_bytes <= 4096);
    state.empty_search(&cfg);
    assert!(!state.search_ready(&cfg));
    tokio::time::advance(cfg.io_budget_window).await;
    assert!(state.search_ready(&cfg));
    let pass = state.begin_selection(&cfg, Instant::now()).unwrap();
    assert_eq!(pass.settings.input_bytes, cfg.input_bytes);
}

#[tokio::test(start_paused = true)]
async fn m9_s1a_empty_search_floor_cap_and_early_wakes() {
    let cfg = CompactionConfig {
        enabled: true,
        interval: Duration::from_secs(1),
        quiet_after: Duration::from_secs(1000),
        ..Default::default()
    };
    let mut state = State::default();
    for seconds in [1, 2, 4, 8, 16, 32, 64, 64] {
        state.empty_search(&cfg);
        state.dirty = true;
        tokio::time::advance(Duration::from_secs(seconds) - Duration::from_millis(1)).await;
        assert!(!state.search_ready(&cfg));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(state.search_ready(&cfg));
    }
    let mut pass = state.begin_selection(&cfg, Instant::now()).unwrap();
    state.limit_workspace(&mut pass, cfg.memory_bytes / 2, &cfg);
    assert!(pass.settings.input_bytes <= cfg.input_bytes / 2);
    assert!(state.capacity_released(cfg.memory_bytes));
    state.last_flush = Instant::now() - cfg.quiet_after + Duration::from_secs(1);
    state.empty_search(&cfg);
    assert!(!state.search_ready(&cfg));
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(state.search_ready(&cfg));
    state.empty_search(&cfg);
    state.wake_search();
    assert!(state.search_ready(&cfg));
}
#[tokio::test(start_paused = true)]
async fn m9_stage2_resume_cooldown_and_budget_identity() {
    use crate::checkpoint::compaction::catalog::{Accounting, FileChange};
    let cfg = CompactionConfig {
        enabled: true,
        fan_in: 2,
        target_rows: 100,
        ..Default::default()
    };
    let account = Accounting {
        ledger: Default::default(),
        limit: u64::MAX,
    };
    let initial = crate::checkpoint::compaction::tests::catalog(&[
        entry("a", 1, 10, 100, 0, 100),
        entry("b", 20, 30, 100, 0, 100),
        entry("c", 40, 50, 100, 0, 100),
    ]);
    let new = entry("d", 50, 60, 100, 0, 100);
    let changed = initial
        .apply(
            Generation(2),
            &[FileChange {
                key: new.key.clone(),
                value: Some(new.state.clone()),
                closing: None,
                floor: None,
            }],
            u64::MAX,
        )
        .unwrap();
    let mut state = State::default();
    state.install_catalog(Arc::new(initial.clone())).unwrap();
    let scan = |state: &mut State, cat: &Catalog, automatic, quiet, cap| {
        let mut limits = select::test_limits(&cfg, quiet);
        limits.resume = state.resume;
        limits.automatic = automatic;
        limits.windows = cap;
        select::choose_for_rewrite(
            cat,
            limits,
            2,
            false,
            u64::MAX,
            Instant::now() + Duration::from_secs(1),
            |_| false,
        )
        .unwrap()
    };
    for _ in 0..3 {
        let next = scan(&mut state, &initial, true, false, 1);
        assert_eq!(next.examined, 1);
        assert!(next.resume.is_some());
        state
            .commit_selection(&next, 2, initial.generation, &cfg, 1, &account)
            .unwrap();
        assert!(matches!(
            state.finish_search(&cfg),
            super::Outcome::Incomplete
        ));
        assert!(state.exhausted.is_none() && state.search_ready(&cfg));
    }
    state
        .record_installed(&Some(Ok(Arc::new(changed.clone()))), true, None, &cfg)
        .unwrap();
    assert!(state.resume.is_none());
    let cooldown = scan(&mut state, &changed, true, false, 100);
    assert!(cooldown.deferred && cooldown.candidate.is_none());
    state
        .commit_selection(&cooldown, 2, changed.generation, &cfg, 1, &account)
        .unwrap();
    assert!(matches!(
        state.finish_search(&cfg),
        super::Outcome::Deferred
    ));
    assert!(
        scan(&mut state, &changed, false, false, 100)
            .candidate
            .is_some()
    );
    assert!(
        scan(&mut state, &changed, true, true, 100)
            .candidate
            .is_some()
    );
    tokio::time::advance(cfg.interval).await;
    for step in 1..=16 {
        let result = scan(&mut state, &changed, true, false, 1);
        state
            .commit_selection(&result, 2, changed.generation, &cfg, 1, &account)
            .unwrap();
        assert!(state.exhausted.is_none());
        if let Some(plan) = result.candidate {
            assert!(step > 1);
            assert_eq!(plan.inputs[1].key, new.key);
            let bytes = cfg.target_bytes * 3;
            assert_eq!(
                state.in_flight_io,
                plan.input_bytes
                    + bytes
                    + 2 * (bytes + plan.metadata_bytes + plan.relocation_bytes)
            );
            return;
        }
        assert!(state.resume.is_some() && state.search_ready(&cfg));
    }
    panic!("cursor did not reach the final pair");
}

#[tokio::test(start_paused = true)]
async fn m9_stage2_window_allows_smaller_overlap_and_complete_empty_scan() {
    let cfg = CompactionConfig {
        enabled: true,
        fan_in: 2,
        target_rows: 100,
        target_bytes: 10000,
        io_budget_bytes_per_window: 70000,
        ..Default::default()
    };
    let files = crate::checkpoint::compaction::tests::catalog(&[
        entry("a", 1, 10, 10, 0, 100),
        entry("b", 1, 10, 10, 0, 100),
        entry("c", 1, 10, 10, 0, 100),
    ]);
    let choose = |remaining| {
        let mut limits = select::test_limits(&cfg, false);
        limits.io = Some((remaining, 0));
        select::choose_for_rewrite(
            &files,
            limits,
            2,
            false,
            u64::MAX,
            Instant::now() + Duration::from_secs(1),
            |_| false,
        )
        .unwrap()
    };
    let pair = choose(cfg.io_budget_bytes_per_window).candidate.unwrap();
    assert_eq!(pair.inputs.len(), 2);
    let short = choose(50000);
    assert!(short.candidate.is_none() && short.deferred);
    let empty = crate::checkpoint::compaction::tests::catalog(&[
        entry("x", 1, 2, 100, 0, 100),
        entry("y", 3, 4, 100, 0, 100),
    ]);
    let mut state = State::default();
    state.install_catalog(Arc::new(empty.clone())).unwrap();
    let account = crate::checkpoint::compaction::catalog::Accounting {
        ledger: Default::default(),
        limit: u64::MAX,
    };
    for step in 0..20 {
        let mut limits = select::test_limits(&cfg, false);
        limits.windows = 1;
        limits.resume = state.resume;
        let pass = select::choose_for_rewrite(
            &empty,
            limits,
            2,
            false,
            u64::MAX,
            Instant::now() + Duration::from_secs(u64::from(step != 0)),
            |_| false,
        )
        .unwrap();
        assert_eq!(pass.examined, usize::from(step != 0));
        state
            .commit_selection(&pass, 2, empty.generation, &cfg, 0, &account)
            .unwrap();
        if pass.resume.is_none() {
            assert!(step > 3 && state.exhausted.is_some());
            assert!(matches!(state.finish_search(&cfg), super::Outcome::Empty));
            assert!(!state.search_ready(&cfg));
            return;
        }
        assert!(matches!(
            state.finish_search(&cfg),
            super::Outcome::Incomplete
        ));
        assert!(state.search_ready(&cfg) && state.exhausted.is_none());
    }
    panic!("empty scan did not complete");
}

#[tokio::test(start_paused = true)]
async fn ordinal_retries_belong_to_the_installed_generation() {
    let config = CompactionConfig {
        max_attempts: 2,
        ..Default::default()
    };
    let first = candidate(&config);
    let install = |s: &mut State, g| s.install_catalog(Arc::new(catalog(&first, g))).unwrap();
    let finish = |s: &mut State| {
        s.finish_ordinal(
            Err(&EngineError::MaintenanceDeadline { phase: "ordinal" }),
            &config,
        )
        .unwrap()
    };
    let mut state = State::default();
    install(&mut state, 1);
    state.reserve_ordinal_fixture(&config, 1);
    finish(&mut state);
    assert_eq!(state.ordinal_retry, Some((Generation(1), 1)));
    install(&mut state, 2);
    let reset = state.ordinal_retry;
    state.reserve_ordinal_fixture(&config, 2);
    finish(&mut state);
    assert_eq!(state.ordinal_retry, Some((Generation(2), 1)));
    assert_eq!(reset, None);
    install(&mut state, 2);
    assert_eq!(state.ordinal_retry, Some((Generation(2), 1)));
    assert!(state.periodic_due(&config));
    state.reserve_ordinal_fixture(&config, 1);
    finish(&mut state);
    assert_eq!(state.ordinal_retry, Some((Generation(2), 1)));
    assert_eq!(state.in_flight_io, 0);
    state.reserve_ordinal_fixture(&config, 2);
    finish(&mut state);
    assert_eq!(
        state.ordinal_retry,
        Some((Generation(2), config.max_attempts))
    );
}

fn ordinal_catalog(deleted: u64) -> Arc<Catalog> {
    use crate::format::{FilePatches, PatchPack};
    let mut file = entry("base", 1, 10, 10, deleted, 200);
    let object = entry("patch", 1, 10, 10, 0, 50).state.data().data().clone();
    let pack = |field, n| {
        PatchPack::new(
            object.clone(),
            field,
            field == 2,
            n,
            1,
            (10, 2),
            vec![(0, 0, n as u16)],
        )
    };
    let patches = FilePatches::default()
        .bind(vec![pack(1, 9), pack(2, 10)], 10)
        .unwrap();
    Arc::get_mut(&mut file).unwrap().state = file.state.clone().with_patches(patches);
    let mut catalog = crate::checkpoint::compaction::tests::catalog(&[file]);
    catalog.recover_ordinals(&crate::write::tests::definition("events"));
    assert!(catalog.ordinal_due);
    Arc::new(catalog)
}

#[tokio::test(start_paused = true)]
async fn ordinal_window_does_not_reset_attempts() {
    let cfg = CompactionConfig {
        enabled: true,
        max_attempts: 2,
        target_bytes: 1000,
        io_budget_bytes_per_window: 1250,
        ..Default::default()
    };
    let catalog = ordinal_catalog(0);
    let mut state = State::default();
    state.install_catalog(catalog.clone()).unwrap();
    let admit = |state: &mut State| {
        state.admit_ordinal(
            super::Batch::select(&catalog, &cfg),
            catalog.generation,
            &cfg,
            0,
        )
    };
    for attempt in 1..=2 {
        assert!(admit(&mut state).unwrap().is_some());
        assert_eq!(state.in_flight_io, 1250);
        state
            .finish_ordinal(
                Err(&EngineError::MaintenanceDeadline { phase: "ordinal" }),
                &cfg,
            )
            .unwrap();
        if attempt == 1 {
            assert!(matches!(
                admit(&mut state),
                Err(EngineError::ResourceExhausted {
                    resource: "compaction rolling IO budget"
                })
            ));
        }
        assert_eq!(state.in_flight_io, 0);
        assert_eq!(state.ordinal_retry, Some((catalog.generation, attempt)));
        tokio::time::advance(cfg.io_budget_window).await;
    }
    assert!(admit(&mut state).unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn ordinal_input_charges_flat_selection() {
    let catalog = ordinal_catalog(1);
    // 200 Base + 50 shared patch + 200 flat selection.
    let mut cfg = CompactionConfig {
        enabled: true,
        input_bytes: 449,
        target_bytes: 1000,
        io_budget_bytes_per_window: 1449,
        ..Default::default()
    };
    let mut state = State::default();
    state.install_catalog(catalog.clone()).unwrap();
    let select = |cfg: &CompactionConfig| super::Batch::select(&catalog, cfg);
    assert_eq!(select(&cfg).map(|b| b.input_bytes), None);
    cfg.input_bytes += 1;
    assert_eq!(select(&cfg).unwrap().input_bytes, 450);
    assert!(matches!(
        state.admit_ordinal(select(&cfg), catalog.generation, &cfg, 0),
        Err(EngineError::ResourceExhausted {
            resource: "compaction rolling IO budget"
        })
    ));
    assert_eq!(state.ordinal_retry, Some((catalog.generation, 0)));
    assert_eq!(state.in_flight_io, 0);
    cfg.io_budget_bytes_per_window += 1;
    assert!(
        state
            .admit_ordinal(select(&cfg), catalog.generation, &cfg, 0)
            .unwrap()
            .is_some()
    );
    assert_eq!(state.in_flight_io, 1450);
    state.installed_ordinal(&cfg, Some(50)).unwrap();
    assert_eq!((state.io_bytes, state.in_flight_io), (500, 0));
}
