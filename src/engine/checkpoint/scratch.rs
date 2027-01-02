//! Reclaim only local checkpoint builds owned by this database.
use std::fs;
use std::io::{self, Read, Write};
use std::path::Path;

const MARKER: &str = ".kivodb-checkpoint-build-v1";

fn marker(database: &str, name: &str) -> String {
    format!("{database}\n{name}")
}

fn canonical(name: &str) -> bool {
    uuid::Uuid::try_parse(name).is_ok_and(|id| {
        id.get_version() == Some(uuid::Version::Random)
            && id.get_variant() == uuid::Variant::RFC4122
            && id.simple().to_string() == name
    })
}

fn artifact(name: &str) -> bool {
    if name == "compaction-evidence.bin" {
        return true;
    }
    let Some((stem, extension)) = name.rsplit_once('.') else {
        return false;
    };
    let numbered = |prefix| {
        stem.strip_prefix(prefix)
            .is_some_and(|n| n.parse::<usize>().is_ok_and(|value| value.to_string() == n))
    };
    match extension {
        "arrow" => {
            numbered("assign-")
                || stem
                    .strip_prefix("sort-")
                    .or_else(|| stem.strip_prefix("pk-change-"))
                    .is_some_and(canonical)
        }
        "bin" => numbered("mapping-"),
        _ => false,
    }
}

impl super::build::Directory {
    pub(crate) fn create(&mut self, database: &str) -> io::Result<()> {
        let path = &self.path;
        fs::create_dir_all(path.parent().expect("checkpoint root"))?;
        fs::create_dir(path)?;
        self.owned = true;
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .expect("checkpoint UUID");
        let mut file = fs::File::create_new(path.join(MARKER))?;
        file.write_all(marker(database, name).as_bytes())
    }
}

pub(crate) fn sweep(root: &Path, database: &str) -> io::Result<()> {
    match root.symlink_metadata() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
        Ok(m) if m.is_symlink() => return Ok(()),
        Ok(_) => {}
    }
    'build: for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str().filter(|name| canonical(name)) else {
            continue;
        };
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let path = entry.path();
        let proof = path.join(MARKER);
        match proof.symlink_metadata() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
            Ok(m) if !m.is_file() => continue,
            Ok(_) => {}
        }
        let expected = marker(database, name);
        let mut bytes = Vec::new();
        fs::File::open(&proof)?
            .take(expected.len() as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes != expected.as_bytes() {
            continue;
        }
        for item in fs::read_dir(&path)? {
            let item = item?;
            let name = item.file_name();
            if !item.file_type()?.is_file()
                || (name != MARKER && !name.to_str().is_some_and(artifact))
            {
                continue 'build;
            }
        }
        // Keep the proof for retry if a file cannot be removed.
        for item in fs::read_dir(&path)? {
            let item = item?;
            if item.file_name() != MARKER
                && item.file_type()?.is_file()
                && item.file_name().to_str().is_some_and(artifact)
            {
                fs::remove_file(item.path())?;
            }
        }
        fs::remove_file(proof)?;
        fs::remove_dir(path)?;
    }
    Ok(())
}
