use std::collections::{HashMap, HashSet};

use engine::Snapshot;
use serde::Serialize;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize)]
pub struct InvariantIssue {
    pub name: &'static str,
    pub detail: String,
}

#[derive(Debug, Clone, Default)]
pub struct InvariantReport {
    pub issues: Vec<InvariantIssue>,
}

impl InvariantReport {
    pub fn is_ok(&self) -> bool {
        self.issues.is_empty()
    }
}

pub fn check(snapshot: &Snapshot) -> InvariantReport {
    let mut report = InvariantReport::default();
    let mut live_keys = HashSet::new();
    let mut latest_seq: HashMap<_, u64> = HashMap::new();

    for entry in &snapshot.entries {
        if !live_keys.insert(entry.key.clone()) {
            report.issues.push(InvariantIssue {
                name: "duplicate_live_key",
                detail: format!("duplicate entry for {:?}", entry.key),
            });
        }
        latest_seq
            .entry(entry.key.clone())
            .and_modify(|seq| *seq = (*seq).max(entry.version_seq))
            .or_insert(entry.version_seq);
    }

    for version in &snapshot.versions {
        latest_seq
            .entry(version.key.clone())
            .and_modify(|seq| *seq = (*seq).max(version.version_seq))
            .or_insert(version.version_seq);
    }

    for entry in &snapshot.entries {
        if latest_seq.get(&entry.key).copied() != Some(entry.version_seq) {
            report.issues.push(InvariantIssue {
                name: "entry_matches_latest_version",
                detail: format!("entry {:?} is not backed by latest version", entry.key),
            });
        }
    }

    report
}

pub fn state_hash(snapshot: &Snapshot) -> String {
    let mut entries = snapshot.entries.clone();
    entries.sort_by(|a, b| a.key.cmp(&b.key));

    let mut versions = snapshot.versions.clone();
    versions.sort_by(|a, b| a.key.cmp(&b.key).then(a.version_seq.cmp(&b.version_seq)));

    let mut hasher = Sha256::new();
    hasher.update(snapshot.seq.to_le_bytes());
    for entry in entries {
        hasher.update(entry.key.namespace.as_bytes());
        hasher.update([0]);
        hasher.update(entry.key.key.as_bytes());
        hasher.update([0]);
        hasher.update(entry.version_seq.to_le_bytes());
        hasher.update(entry.committed_at_ms.to_le_bytes());
        hasher.update([entry.tombstone as u8]);
        hasher.update(entry.flags.to_le_bytes());
        hasher.update(entry.user_data);
        hasher.update(&entry.value);
    }
    for version in versions {
        hasher.update(version.key.namespace.as_bytes());
        hasher.update([0]);
        hasher.update(version.key.key.as_bytes());
        hasher.update([0]);
        hasher.update(version.version_seq.to_le_bytes());
        hasher.update(version.committed_at_ms.to_le_bytes());
        hasher.update([version.tombstone as u8]);
        hasher.update(version.flags.to_le_bytes());
        hasher.update(version.user_data);
        hasher.update(&version.value);
    }
    format!("{:x}", hasher.finalize())
}
