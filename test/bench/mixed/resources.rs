use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Instant;
use std::{fs, io};

use serde_json::{Value, json};

struct PreviousSample {
    at: Instant,
    cpu_ticks: [u64; 8],
    process_user_s: f64,
    process_system_s: f64,
}

#[derive(Default)]
pub struct Sampler {
    previous: Option<PreviousSample>,
    last_tasks: HashMap<u64, TaskCounters>,
    thread_run_delay_s: BTreeMap<&'static str, f64>,
    thread_group_cpu_s: BTreeMap<&'static str, f64>,
}

const THREAD_GROUPS: [&str; 7] = [
    "read",
    "write",
    "index",
    "checkpoint",
    "maintenance",
    "driver",
    "other",
];

/// Map a Linux `/proc/self/task/<tid>/stat` `comm` name (truncated to 15 bytes
/// by the kernel) onto a stable engine or benchmark runtime group.
pub(crate) fn thread_group(comm: &str) -> &'static str {
    if comm.starts_with("kivodb-read") {
        "read"
    } else if comm.starts_with("kivodb-write") {
        "write"
    } else if comm.starts_with("kivodb-index") {
        "index"
    } else if comm.starts_with("kivodb-check") {
        "checkpoint"
    } else if comm.starts_with("kivodb-maint") {
        "maintenance"
    } else if comm.starts_with("bench-driver") {
        "driver"
    } else {
        "other"
    }
}

/// Parse `(comm, utime + stime)` from a Linux `/proc/<pid>/task/<tid>/stat` line.
pub(crate) fn parse_task_stat(text: &str) -> Option<(String, u64)> {
    let open = text.find('(')?;
    let close = text.rfind(')')?;
    if close <= open {
        return None;
    }
    let comm = text[open + 1..close].to_owned();
    let rest = text.get(close + 1..)?.trim_start();
    let mut fields = rest.split_whitespace();
    // Fields after ") " start at stat field 3 (state); utime is field 14 (index 11)
    // and stime is field 15 (index 12).
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    Some((comm, utime.saturating_add(stime)))
}

fn clock_ticks_per_second() -> Option<f64> {
    // SAFETY: sysconf(_SC_CLK_TCK) is thread-safe and takes no pointer arguments.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    (hz > 0).then_some(hz as f64)
}

/// The second field is cumulative nanoseconds waiting on the kernel run queue.
pub(crate) fn parse_task_schedstat(text: &str) -> Option<u64> {
    let mut fields = text.split_whitespace();
    fields.next()?.parse::<u64>().ok()?;
    let delay = fields.next()?.parse().ok()?;
    fields.next()?.parse::<u64>().ok()?;
    Some(delay)
}

#[derive(Default)]
struct TaskCounters {
    ticks: u64,
    delay_ns: Option<u64>,
}

fn read_proc_task_ticks() -> Option<Vec<(u64, &'static str, TaskCounters)>> {
    let entries = fs::read_dir("/proc/self/task").ok()?;
    let mut tasks = Vec::new();
    for entry in entries.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let Ok(tid) = name.parse::<u64>() else {
            continue;
        };
        let Ok(stat) = fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        if let Some((comm, ticks)) = parse_task_stat(&stat) {
            let delay_ns = fs::read_to_string(entry.path().join("schedstat"))
                .ok()
                .and_then(|text| parse_task_schedstat(&text));
            tasks.push((tid, thread_group(&comm), TaskCounters { ticks, delay_ns }));
        }
    }
    (!tasks.is_empty()).then_some(tasks)
}

fn parse_proc_kib(text: &str, key: &str) -> Option<u64> {
    text.lines()
        .find_map(|line| line.strip_prefix(key))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn process_cpu_seconds() -> Option<(f64, f64)> {
    let mut value = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage initializes this writable structure when it returns 0.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, value.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: the preceding getrusage call succeeded and initialized `value`.
    let usage = unsafe { value.assume_init() };
    let seconds = |tv: libc::timeval| tv.tv_sec as f64 + tv.tv_usec as f64 / 1e6;
    Some((seconds(usage.ru_utime), seconds(usage.ru_stime)))
}

impl Sampler {
    pub fn sample(&mut self) -> Value {
        let now = Instant::now();
        let process_status = fs::read_to_string("/proc/self/status").unwrap_or_default();
        let meminfo = fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let cpu_ticks: Option<[u64; 8]> = fs::read_to_string("/proc/stat").ok().and_then(|text| {
            text.lines()
                .next()?
                .strip_prefix("cpu ")?
                .split_whitespace()
                .take(8)
                .map(str::parse::<u64>)
                .collect::<std::result::Result<Vec<_>, _>>()
                .ok()?
                .try_into()
                .ok()
        });
        let proc_cpu = process_cpu_seconds();
        let prior = self.previous.replace(PreviousSample {
            at: now,
            cpu_ticks: cpu_ticks.unwrap_or([0; 8]),
            process_user_s: proc_cpu.unwrap_or_default().0,
            process_system_s: proc_cpu.unwrap_or_default().1,
        });
        let elapsed_s = prior
            .as_ref()
            .map(|prev| now.duration_since(prev.at).as_secs_f64())
            .filter(|elapsed| *elapsed > 0.0);
        let process_cores =
            prior
                .as_ref()
                .zip(proc_cpu)
                .zip(elapsed_s)
                .map(|((prev, (user, sys)), elapsed)| {
                    (user + sys - prev.process_user_s - prev.process_system_s) / elapsed
                });
        let mut delay_delta = BTreeMap::new();
        let (thread_cpu_s, thread_cpu_cores) =
            match (read_proc_task_ticks(), clock_ticks_per_second()) {
                (Some(tasks), Some(hz)) => {
                    let mut current_tids = HashMap::with_capacity(tasks.len());
                    let mut delta_s: BTreeMap<&'static str, f64> = THREAD_GROUPS
                        .into_iter()
                        .map(|group| (group, 0.0))
                        .collect();
                    for (tid, group, mut counters) in tasks {
                        let prev = self.last_tasks.get(&tid);
                        let prev_ticks = prev.map_or(0, |task| task.ticks);
                        if let Some(delay) = counters.delay_ns {
                            let previous_delay = prev.and_then(|task| task.delay_ns).unwrap_or(0);
                            let seconds = delay.saturating_sub(previous_delay) as f64 / 1e9;
                            *delay_delta.entry(group).or_insert(0.0) += seconds;
                            *self.thread_run_delay_s.entry(group).or_default() += seconds;
                        } else {
                            counters.delay_ns = prev.and_then(|task| task.delay_ns);
                        }
                        let delta = counters.ticks.saturating_sub(prev_ticks) as f64 / hz;
                        *delta_s.entry(group).or_insert(0.0) += delta;
                        *self.thread_group_cpu_s.entry(group).or_insert(0.0) += delta;
                        current_tids.insert(tid, counters);
                    }
                    self.last_tasks = current_tids;
                    for group in THREAD_GROUPS {
                        self.thread_group_cpu_s.entry(group).or_insert(0.0);
                        if !delay_delta.is_empty() {
                            self.thread_run_delay_s.entry(group).or_default();
                            delay_delta.entry(group).or_default();
                        }
                    }
                    let cores = elapsed_s.map(|elapsed| {
                        delta_s
                            .iter()
                            .map(|(&group, &seconds)| (group, seconds / elapsed))
                            .collect::<BTreeMap<_, _>>()
                    });
                    (Some(self.thread_group_cpu_s.clone()), cores)
                }
                _ => (None, None),
            };
        let host_cpu_fractions = prior.as_ref().zip(cpu_ticks).and_then(|(prev, current)| {
            let mut delta = [0u64; 8];
            for index in 0..8 {
                delta[index] = current[index].checked_sub(prev.cpu_ticks[index])?;
            }
            let total = delta.iter().sum::<u64>() as f64;
            (total > 0.0).then(|| {
                [
                    (delta[0] + delta[1] + delta[2] + delta[5] + delta[6]) as f64,
                    delta[4] as f64,
                    delta[7] as f64,
                ]
                .map(|ticks| 100.0 * ticks / total)
            })
        });
        let bytes_from_kib = |text, key| parse_proc_kib(text, key).map(|kib| kib * 1024);
        json!({
            "rss_bytes": bytes_from_kib(&process_status, "VmRSS:"),
            "process_lifetime_peak_rss_bytes": bytes_from_kib(&process_status, "VmHWM:"),
            "mem_available_bytes": bytes_from_kib(&meminfo, "MemAvailable:"),
            "mem_total_bytes": bytes_from_kib(&meminfo, "MemTotal:"),
            "host_cpu_percent": host_cpu_fractions.map(|fractions| fractions[0]),
            "iowait_percent": host_cpu_fractions.map(|fractions| fractions[1]),
            "steal_percent": host_cpu_fractions.map(|fractions| fractions[2]),
            "process_cpu_cores": process_cores,
            "process_user_cpu_s": proc_cpu.map(|cpu| cpu.0),
            "process_system_cpu_s": proc_cpu.map(|cpu| cpu.1),
            "thread_run_delay_s": (!delay_delta.is_empty()).then_some(&self.thread_run_delay_s),
            "thread_run_delay_delta_s": (!delay_delta.is_empty() && prior.is_some()).then_some(delay_delta),
            "thread_cpu_cores": thread_cpu_cores,
            "thread_cpu_s": thread_cpu_s,
        })
    }
}

/// Cumulative sampler counters retain the contribution from workers that exit.
pub(crate) fn run_delay_since(start: &Value, end: &Value) -> Option<BTreeMap<String, f64>> {
    let baseline = start["thread_run_delay_s"].as_object()?;
    let observed = end["thread_run_delay_s"].as_object()?;
    Some(
        observed
            .iter()
            .filter_map(|(group, value)| {
                let before = baseline
                    .get(group)
                    .and_then(Value::as_f64)
                    .unwrap_or_default();
                Some((group.clone(), (value.as_f64()? - before).max(0.0)))
            })
            .collect(),
    )
}

pub fn disk_usage(root: &Path) -> io::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    let mut size = 0;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let metadata = match entry.path().symlink_metadata() {
            Ok(meta) => meta,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if metadata.is_dir() {
            match disk_usage(&entry.path()) {
                Ok(child_bytes) => size += child_bytes,
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error),
            }
        } else {
            size += metadata.blocks() * 512;
        }
    }
    Ok(size)
}

#[test]
fn parse_task_schedstat_reads_run_delay_in_nanoseconds() {
    assert_eq!(parse_task_schedstat(" 111  222 333\n"), Some(222));
    assert_eq!(parse_task_schedstat("0 0 0"), Some(0));
    for bad in ["", "1 2", "3 x 4"] {
        assert_eq!(parse_task_schedstat(bad), None);
    }
}
