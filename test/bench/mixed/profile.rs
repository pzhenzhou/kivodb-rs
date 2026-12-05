//! Optional process-wide sampling. Only the recorder runs during load.
//! The round owns the stop sender. Ending the round also cancels a pending start.
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub struct Profile {
    directory: PathBuf,
    worker: Option<JoinHandle<Option<Capture>>>,
}

impl Profile {
    pub fn new(directory: &Path) -> Self {
        Self {
            directory: directory.to_owned(),
            worker: None,
        }
    }

    pub fn start(
        &mut self,
        round: usize,
        start: Instant,
        load: Duration,
        seconds: Option<u64>,
    ) -> Option<Sender<()>> {
        if !cfg!(target_os = "linux") {
            eprintln!("Skipping perf for round {round}: CPU capture requires Linux.");
            return None;
        }
        let data = self.directory.join(format!("perf-round-{round}.data"));
        let log = data.with_extension("log");
        let (stop, stopped) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("bench-profiler".into())
            .spawn(move || {
                let paranoid = fs::read_to_string("/proc/sys/kernel/perf_event_paranoid")
                    .ok()
                    .and_then(|v| v.trim().parse().ok());
                // SAFETY: geteuid has no arguments or memory preconditions.
                let use_sudo = needs_sudo(unsafe { libc::geteuid() }, paranoid);
                let capture = Capture { data, use_sudo };
                let perf = capture.perf_command("record");
                match capture.record(perf, start, load, seconds, stopped) {
                    Ok(true) => Some(capture),
                    Ok(false) => None,
                    Err(error) => {
                        warn(&capture.data.with_extension("log"), "perf record", &error);
                        None
                    }
                }
            });
        match worker {
            Ok(worker) => {
                self.worker = Some(worker);
                Some(stop)
            }
            Err(error) => {
                warn(&log, "start recorder thread", &error);
                None
            }
        }
    }

    /// Called after all rounds, maintenance drains, correctness checks and close.
    pub fn finish(self) {
        let Some(worker) = self.worker else { return };
        match worker.join() {
            Ok(Some(capture)) => capture.reports(),
            Ok(None) => (),
            Err(_) => eprintln!("Warning: perf recorder thread did not finish normally."),
        }
        // The smoke runner expects this path at the end of stdout.
        println!("Report directory: {}", self.directory.display());
    }
}

fn needs_sudo(euid: u32, paranoid: Option<i32>) -> bool {
    euid != 0 && paranoid.is_none_or(|level| level > 1)
}

fn capture_window(load: Duration, seconds: Option<u64>) -> (Duration, Duration) {
    let settle = (load / 4).min(Duration::from_secs(30));
    (
        settle,
        Duration::from_secs(seconds.unwrap_or(60)).min(load - settle),
    )
}

struct Capture {
    data: PathBuf,
    use_sudo: bool,
}

impl Capture {
    fn perf_command(&self, operation: &str) -> Command {
        let mut cmd = if self.use_sudo {
            let mut sudo = Command::new("sudo");
            sudo.args(["-n", "perf"]);
            sudo
        } else {
            Command::new("perf")
        };
        cmd.arg(operation);
        cmd
    }

    fn record(
        &self,
        mut command: Command,
        start: Instant,
        load: Duration,
        seconds: Option<u64>,
        stopped: Receiver<()>,
    ) -> io::Result<bool> {
        let (settle, length) = capture_window(load, seconds);
        let due = start + settle;
        if stopped.recv_timeout(due.saturating_duration_since(Instant::now()))
            != Err(RecvTimeoutError::Timeout)
        {
            return Ok(false);
        }
        let log = self.log()?;
        let launch = Instant::now();
        let remaining = length.min((start + load).saturating_duration_since(launch));
        let deadline = launch + remaining;
        if remaining.is_zero() {
            return Err(io::Error::other("capture window already elapsed"));
        }
        let mut child = command
            .args([
                "-F",
                "99",
                "-g",
                "--call-graph",
                "dwarf,8192",
                "--control=fd:0",
                "-p",
            ])
            .arg(std::process::id().to_string())
            .arg("-o")
            .arg(&self.data)
            .args(["--", "sleep"])
            .arg(remaining.as_secs_f64().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()?;
        // Perf startup and sudo consume part of the load window. Disable sampling
        // at the absolute deadline even if the child sleep started late.
        loop {
            if let Some(status) = child.try_wait()? {
                success(status)?;
                break;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if !left.is_zero()
                && stopped.recv_timeout(left.min(Duration::from_secs(1)))
                    == Err(RecvTimeoutError::Timeout)
            {
                continue;
            }
            let control: &[u8] = if Instant::now() >= deadline {
                b"disable\n"
            } else {
                b"stop\n"
            };
            if let Some(input) = child.stdin.as_mut() {
                // A natural exit can close the pipe before the deadline.
                let _ = input.write_all(control);
            }
            success(child.wait()?)?;
            break;
        }
        Ok(true)
    }

    fn log(&self) -> io::Result<File> {
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.data.with_extension("log"))
    }

    fn reports(&self) {
        println!("Perf data: {}", self.data.display());
        let log = self.data.with_extension("log");
        println!("Perf log: {}", log.display());
        for (suffix, comms, children, limit) in REPORTS {
            let result = self.report(self.perf_command("report"), suffix, comms, children, limit);
            match result {
                Ok(path) => println!("Perf report: {}", path.display()),
                Err(error) => warn(&log, suffix, &error),
            }
        }
    }

    fn report(
        &self,
        mut command: Command,
        suffix: &str,
        comms: &str,
        children: &str,
        limit: &str,
    ) -> io::Result<PathBuf> {
        let path = self.data.with_file_name(format!(
            "{}-{suffix}.txt",
            self.data.file_stem().unwrap_or_default().to_string_lossy()
        ));
        // Publish a text profile only after perf has produced the full output.
        let output = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
        let status = command
            .args([
                "--stdio",
                "--call-graph=none",
                children,
                "--percent-limit",
                limit,
                comms,
                "--sort=dso,symbol",
                "-i",
            ])
            .arg(&self.data)
            .stdin(Stdio::null())
            .stdout(output.as_file().try_clone()?)
            .stderr(self.log()?)
            .status()?;
        success(status)?;
        output.persist(&path)?;
        Ok(path)
    }
}

// Linux comm can truncate the checkpoint thread name to 15 bytes.
const REPORTS: [(&str, &str, &str, &str); 4] = [
    ("read-self", "--comms=kivodb-read", "--no-children", "0.5"),
    ("read-cum", "--comms=kivodb-read", "--children", "1.0"),
    (
        "ckpt-self",
        "--comms=kivodb-checkpoint,kivodb-checkpoi",
        "--no-children",
        "0.5",
    ),
    ("write-self", "--comms=kivodb-write", "--no-children", "0.5"),
];

fn success(status: ExitStatus) -> io::Result<()> {
    if status.success() {
        Ok(())
    } else {
        Err(io::Error::other(status.to_string()))
    }
}

fn warn(log: &Path, operation: &str, error: &io::Error) {
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(log) {
        let _ = writeln!(file, "{operation}: {error}");
    }
    eprintln!("Warning: {operation}: {error} (log: {})", log.display());
}

#[test]
fn capture_clamps_settle_and_sample_to_the_load_window() {
    let s = Duration::from_secs;
    assert_eq!(capture_window(s(240), None), (s(30), s(60)));
    assert_eq!(capture_window(s(80), Some(5)), (s(20), s(5)));
    assert_eq!(capture_window(s(8), Some(u64::MAX)), (s(2), s(6)));
    assert_eq!(
        capture_window(s(1), None),
        (Duration::from_millis(250), Duration::from_millis(750))
    );
}

#[test]
fn recording_and_reporting_share_the_capture_privilege() {
    for (uid, level, direct) in [
        (0, None, true),
        (0, Some(4), true),
        (1000, Some(-1), true),
        (1000, Some(1), true),
        (1000, Some(2), false),
        (1000, None, false),
    ] {
        let use_sudo = needs_sudo(uid, level);
        assert_eq!(use_sudo, !direct);
        let capture = Capture {
            data: PathBuf::from("perf-round-3.data"),
            use_sudo,
        };
        for operation in ["record", "report"] {
            let cmd = capture.perf_command(operation);
            if direct {
                assert_eq!(cmd.get_program(), "perf");
                assert_eq!(cmd.get_args().collect::<Vec<_>>(), [operation]);
            } else {
                assert_eq!(cmd.get_program(), "sudo");
                assert_eq!(
                    cmd.get_args().collect::<Vec<_>>(),
                    ["-n", "perf", operation]
                );
            }
        }
    }
}

#[test]
fn ending_a_round_cancels_a_pending_capture_without_starting_perf() {
    let dir = tempfile::tempdir().unwrap();
    let capture = Capture {
        use_sudo: false,
        data: dir.path().join("perf-round-3.data"),
    };
    let (stop, stopped) = mpsc::channel();
    drop(stop);
    assert!(
        !capture
            .record(
                Command::new("unused-recorder"),
                Instant::now(),
                Duration::from_secs(240),
                None,
                stopped
            )
            .unwrap()
    );
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[test]
fn capture_deadline_disables_events_even_if_the_workload_has_not_exited() {
    let dir = tempfile::tempdir().unwrap();
    let capture = Capture {
        use_sudo: false,
        data: dir.path().join("perf-round-1.data"),
    };
    let (_stop, stopped) = mpsc::channel();
    let mut consumer = Command::new("sh");
    consumer.args(["-c", r#"read -r control && echo "$control" >&2"#]);
    assert!(
        capture
            .record(
                consumer,
                Instant::now(),
                Duration::from_secs(1),
                Some(60),
                stopped
            )
            .unwrap()
    );
    assert_eq!(
        fs::read_to_string(capture.data.with_extension("log")).unwrap(),
        "disable\n"
    );
}

#[test]
fn recording_and_deferred_reports_use_distinct_commands_and_artifacts() {
    fn script(operation: &str, body: &str) -> Command {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", body, "perf", operation]);
        cmd
    }

    let dir = tempfile::Builder::new()
        .prefix("perf fixture ")
        .tempdir()
        .unwrap();
    let capture = Capture {
        use_sudo: false,
        data: dir.path().join("perf-round-3.data"),
    };
    let (_stop, stopped) = mpsc::channel();
    let command = script(
        "record",
        r#"printf '%s\n' "$@" >&2
        while [ "$1" != "-o" ]; do shift; done
        test ! -e "$2" || exit 2
        printf fixture > "$2""#,
    );
    let start = Instant::now() - Duration::from_secs(30);
    assert!(
        capture
            .record(command, start, Duration::from_secs(240), Some(10), stopped)
            .unwrap()
    );
    assert_eq!(fs::read(&capture.data).unwrap(), b"fixture");
    let args = fs::read_to_string(capture.data.with_extension("log")).unwrap();
    let args: Vec<_> = args.lines().collect();
    assert_eq!(
        &args[..8],
        [
            "record",
            "-F",
            "99",
            "-g",
            "--call-graph",
            "dwarf,8192",
            "--control=fd:0",
            "-p"
        ]
    );
    assert_eq!(args[8], std::process::id().to_string());
    assert_eq!(args[9], "-o");
    assert_eq!(Path::new(args[10]), capture.data);
    assert_eq!(&args[11..13], ["--", "sleep"]);
    assert!((0.0..=10.0).contains(&args[13].parse().unwrap()));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    for (suffix, comms, children, limit) in REPORTS {
        let output = capture
            .report(
                script("report", r#"printf '%s\n' "$@""#),
                suffix,
                comms,
                children,
                limit,
            )
            .unwrap();
        assert_eq!(
            output,
            dir.path().join(format!("perf-round-3-{suffix}.txt"))
        );
        let args = fs::read_to_string(output).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            [
                "report",
                "--stdio",
                "--call-graph=none",
                children,
                "--percent-limit",
                limit,
                comms,
                "--sort=dso,symbol",
                "-i",
                capture.data.to_str().unwrap()
            ]
        );
    }
    let failed = capture.report(
        script("report", "echo failed >&2; exit 7"),
        "failed",
        "--comms=x",
        "--no-children",
        "1.0",
    );
    assert!(failed.is_err());
    assert!(!dir.path().join("perf-round-3-failed.txt").exists());
    assert!(
        fs::read_to_string(capture.data.with_extension("log"))
            .unwrap()
            .ends_with("failed\n")
    );
}
