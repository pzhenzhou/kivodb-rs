//! Durable evidence for each operation, including setup and maintenance failures.
use std::collections::BTreeMap;
use std::env;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Instant, SystemTime};

use super::Result;

pub(super) struct Report {
    file: BufWriter<File>,
    path: PathBuf,
    counts: BTreeMap<&'static str, (usize, usize)>,
    start: Instant,
    gap_failures: [usize; 4],
    blocked: usize,
}
impl Report {
    pub fn new(test: &str, profile: &str, seed: u64) -> Self {
        let dir = env::var_os("KIVODB_GOLDEN_RESULT_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tmp/golden-results")
            });
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(format!("{test}-{profile}-{seed}.result"));
        let mut file = BufWriter::new(File::create(&path).unwrap());
        let head = Command::new("git")
            .args(["rev-parse", "--short", "HEAD"])
            .output()
            .ok()
            .filter(|x| x.status.success())
            .map(|x| String::from_utf8_lossy(&x.stdout).trim().to_owned())
            .unwrap_or_else(|| "unknown".into());
        writeln!(file,"# kivodb golden result v1\nrun test={test} profile={profile} seed={seed} head={head} started={:?}", SystemTime::now()).unwrap();
        Self {
            file,
            path,
            counts: BTreeMap::new(),
            start: Instant::now(),
            gap_failures: [0; 4],
            blocked: 0,
        }
    }

    pub fn line(&mut self, s: &str) {
        writeln!(self.file, "{s}").unwrap();
    }

    pub fn checkpoint(&mut self, label: &str) {
        self.line(label);
        self.file.flush().unwrap();
    }

    pub fn item(
        &mut self,
        kind: &'static str,
        label: &str,
        input: &str,
        output: &str,
        expected: &str,
        pass: bool,
    ) {
        let count = self.counts.entry(kind).or_default();
        count.0 += 1;
        count.1 += usize::from(pass);
        let write_id = if matches!(kind, "write" | "invalid") {
            format!(" id={}", count.0)
        } else {
            String::new()
        };
        let verdict = if pass {
            "PASS"
        } else if kind == "coverage" {
            "COVERAGE-MISSED"
        } else {
            "FAIL"
        };
        let known = if matches!(kind, "query" | "interval") && input.contains("'DECIMAL(") {
            " known-gap=K1"
        } else {
            ""
        };
        if !pass {
            for (index, tag) in [
                "known-gap=K1",
                "known-gap=K2",
                "known-gap=K3",
                "known-gap=K5",
            ]
            .iter()
            .enumerate()
            {
                if label.contains(tag) || known.contains(tag) {
                    self.gap_failures[index] += 1;
                }
            }
        }
        writeln!(self.file,"[{kind}]{write_id} {label}{known}\n  input    {input}\n  output   {output}\n  expected {expected}\n  verdict  {verdict}").unwrap();
    }

    pub fn blocked(&mut self, stage: &str, check: &str) {
        self.blocked += 1;
        self.line(&format!("[blocked] stage={stage} table=static_cols\n  input    {check}\n  output   table creation rejected\n  expected run check on static_cols\n  verdict  BLOCKED by K5"));
    }

    pub fn coverage(&mut self, stage: &str, check: &str, observed: impl std::fmt::Debug, ok: bool) {
        self.item(
            "coverage",
            stage,
            check,
            &format!("{observed:?}"),
            check,
            ok,
        );
    }

    pub fn finish(mut self, result: Result<()>) -> bool {
        if let Err(e) = result {
            self.item(
                "operation",
                "run",
                "run workload",
                &format!("{e:?}"),
                "success",
                false,
            );
        }
        let pass = self.counts.values().all(|(all, ok)| all == ok);
        let summary = [
            ("write", "writes"),
            ("invalid", "invalid"),
            ("query", "queries"),
            ("error-query", "error-queries"),
            ("interval", "intervals"),
            ("resolve", "resolves"),
            ("coverage", "coverage"),
            ("operation", "operations"),
        ]
        .map(|(kind, label)| {
            let (all, ok) = self.counts.get(kind).copied().unwrap_or_default();
            format!("{label}={all}/{ok}")
        })
        .join(" ");
        writeln!(
            self.file,
            "elapsed={:?}\nsummary {summary} function-skips={} known-gaps=K1:{},K2:{},K3:{},K5:{} blocked={}\nverdict {}",
            self.start.elapsed(),
            self.counts.get("function-skip").map_or(0, |v| v.0),
            self.gap_failures[0],self.gap_failures[1],self.gap_failures[2],self.gap_failures[3],self.blocked,
            if pass { "PASS" } else { "FAIL" }
        )
        .unwrap();
        self.file.flush().unwrap();
        if !pass {
            eprintln!("golden workload failed: {}", self.path.display());
        }
        pass
    }
}
