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
        let process_cores = prior
            .as_ref()
            .zip(proc_cpu)
            .and_then(|(prev, (user, sys))| {
                let elapsed = now.duration_since(prev.at).as_secs_f64();
                (elapsed > 0.0)
                    .then_some((user + sys - prev.process_user_s - prev.process_system_s) / elapsed)
            });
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
        })
    }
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
