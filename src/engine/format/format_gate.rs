//! Small format markers are checked before any data or index decoder runs.
use serde::{Deserialize, Serialize};

use super::FormatError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreRole {
    Local,
    Catalog,
    Table,
}
impl StoreRole {
    fn format(self) -> &'static str {
        match self {
            Self::Local => "kivodb.analytics-local",
            Self::Catalog => "kivodb.analytics-catalog",
            Self::Table => "kivodb.analytics-table",
        }
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    format: String,
    version: String,
    database: String,
}

/// Immutable evidence for a checked format binding. It grants no write lease.
#[derive(Clone, Debug)]
pub struct CheckedFormat {
    database: String,
}
impl CheckedFormat {
    pub fn database(&self) -> &str {
        &self.database
    }
}

pub fn encode_marker(role: StoreRole, database: &str) -> Result<Vec<u8>, FormatError> {
    if database.is_empty() || database.len() > 256 {
        return Err(FormatError::Corruption("database identity"));
    }
    serde_json::to_vec(&Marker {
        format: role.format().into(),
        version: "1".into(),
        database: database.into(),
    })
    .map_err(|_| FormatError::Corruption("format marker encoding"))
}

/// Marker size and nesting are bounded before Serde materializes strings.
/// Numeric or absent old format tags are Unsupported, never a new empty store.
pub fn check_marker(
    bytes: &[u8],
    role: StoreRole,
    database: &str,
) -> Result<CheckedFormat, FormatError> {
    if bytes.len() > 4096 {
        return Err(FormatError::ResourceExhausted("format marker bytes"));
    }
    let (mut depth, mut quoted, mut escaped) = (0usize, false, false);
    for b in bytes {
        if quoted {
            if escaped {
                escaped = false;
            } else if *b == b'\\' {
                escaped = true;
            } else if *b == b'"' {
                quoted = false;
            }
        } else {
            match b {
                b'"' => quoted = true,
                b'{' | b'[' => {
                    depth += 1;
                    if depth > 2 {
                        return Err(FormatError::Corruption("format marker depth"));
                    }
                }
                b'}' | b']' => depth = depth.saturating_sub(1),
                _ => {}
            }
        }
    }
    // This only inspects a small control marker, never a data/index payload.
    #[derive(Deserialize)]
    struct Probe {
        #[serde(default)]
        format: Option<serde_json::Value>,
        #[serde(default)]
        version: Option<serde_json::Value>,
    }
    let probe = serde_json::from_slice::<Probe>(bytes)
        .map_err(|_| FormatError::Corruption("store discriminator"))?;
    if probe.format.as_ref().and_then(serde_json::Value::as_str) != Some(role.format())
        || probe.version.as_ref().and_then(serde_json::Value::as_str) != Some("1")
    {
        return Err(FormatError::Unsupported("store format or version"));
    }
    let marker: Marker = serde_json::from_slice(bytes)
        .map_err(|_| FormatError::Corruption("format marker fields"))?;
    if marker.database.is_empty() || marker.database.len() > 256 || marker.database != database {
        return Err(FormatError::Corruption("format database binding"));
    }
    Ok(CheckedFormat {
        database: marker.database,
    })
}

/// Initialization may only construct bytes after absence is established for
/// every authority. The caller must still use create-only local/remote writes.
/// This pure check cannot replace conditional I/O or resolve an unknown write.
pub fn initialization_marker(
    role: StoreRole,
    database: &str,
    local_exists: bool,
    catalog_exists: bool,
    table_exists: bool,
) -> Result<Vec<u8>, FormatError> {
    if local_exists || catalog_exists || table_exists {
        return Err(FormatError::Conflict(
            "initialization would replace authority",
        ));
    }
    encode_marker(role, database)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_old_or_unknown_format_before_decoder_and_never_reinitialize() {
        for role in [StoreRole::Local, StoreRole::Catalog, StoreRole::Table] {
            let marker = encode_marker(role, "db").unwrap();
            assert_eq!(check_marker(&marker, role, "db").unwrap().database(), "db");
            for old in [
                br#"{"format":1}"#.as_slice(),
                br#"{"format_version":2,"database_id":"db"}"#,
                br#"{"format":"kivodb.analytics-local","version":"2","database":"db"}"#,
            ] {
                let mut decoder_called = false;
                let checked = check_marker(old, role, "db").map(|_| {
                    decoder_called = true;
                });
                assert!(matches!(checked, Err(FormatError::Unsupported(_))));
                assert!(!decoder_called);
            }
            for occupied in [
                (true, false, false),
                (false, true, false),
                (false, false, true),
            ] {
                assert!(
                    initialization_marker(role, "db", occupied.0, occupied.1, occupied.2).is_err()
                );
            }
            assert_eq!(
                initialization_marker(role, "db", false, false, false).unwrap(),
                marker
            );
            assert!(check_marker(&marker, role, "other").is_err());
        }
        assert!(
            check_marker(
                br#"{"format":"kivodb.analytics-local","version":"1","database":"db","extra":0}"#,
                StoreRole::Local,
                "db"
            )
            .is_err()
        );
        assert!(check_marker(br#"{"format":"kivodb.analytics-local","version":"1","database":"db","database":"other"}"#,StoreRole::Local,"db").is_err());
    }
}
