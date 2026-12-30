use std::path::Path;
use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output.status.success().then_some(())?;
    Some(String::from_utf8(output.stdout).ok()?.trim().to_owned())
}

fn watch_git_path(name: &str) -> bool {
    let Some(path) = git(&["rev-parse", "--git-path", name]) else {
        return false;
    };
    if !Path::new(&path).is_file() {
        return false;
    }
    println!("cargo:rerun-if-changed={path}");
    true
}

// Cargo runs the build script at the package root. Let Git resolve linked
// worktrees and common refs. Never pick up an archive's enclosing checkout.
fn revision() -> Option<String> {
    println!("cargo:rerun-if-env-changed=KIVODB_GIT_REV");
    if let Ok(value) = std::env::var("KIVODB_GIT_REV") {
        return Some(value);
    }
    if !Path::new(".git").exists() || !watch_git_path("HEAD") {
        return None;
    }
    if let Some(reference) = git(&["symbolic-ref", "-q", "HEAD"])
        && !watch_git_path(&reference)
    {
        watch_git_path("packed-refs");
        // A commit on a packed branch creates a loose ref and updates its log.
        watch_git_path("logs/HEAD");
    }
    git(&["rev-parse", "--verify", "HEAD"])
}

fn main() {
    if let Some(rev) = revision()
        && matches!(rev.len(), 40 | 64)
        && rev.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        // Cargo also exports rustc-env to test and run processes. Keep the
        // build stamp out of the engine's strict KIVODB_ configuration space.
        println!("cargo:rustc-env=BENCH_KIVODB_GIT_REV={rev}");
    }
    println!("cargo:rerun-if-changed=src/engine/wal/entry.proto");
    protobuf_codegen_pure::Codegen::new()
        .out_dir(std::env::var("OUT_DIR").expect("Cargo sets OUT_DIR"))
        .inputs(["src/engine/wal/entry.proto"])
        .include("src/engine/wal")
        .customize(protobuf_codegen_pure::Customize {
            gen_mod_rs: Some(true),
            ..Default::default()
        })
        .run()
        .expect("compile WAL protobuf schema");
}
