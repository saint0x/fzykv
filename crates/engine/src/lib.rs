pub mod consensus;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, TrySendError};
use std::sync::{Arc, Mutex, RwLock, RwLockWriteGuard};
use std::thread;
use std::time::{Duration, Instant};

use ahash::AHashMap as HashMap;
use bytes::Bytes;
use crossbeam_channel::{bounded, Receiver, Sender, TryRecvError};
use model::{
    validate_delete, validate_put, DeleteValue, KeyRef, NamespaceStats, PutValue, ValidationError,
    ValueEntry, ValueVersion, FLAG_TOMBSTONE,
};
use rayon::prelude::*;
use crc32fast::Hasher;
use serde::{Deserialize, Serialize};
use storage::{
    read_catalog, read_checkpoint, read_checkpoint_encrypted, write_catalog, write_checkpoint,
    write_checkpoint_encrypted, AtRestEncryption, CatalogError, Checkpoint, CheckpointError,
    MetadataCatalog, SyncPolicy, Wal, WalError, WalOptions, WalRecord, STORAGE_FORMAT_V2,
    STORAGE_VERSION,
};
use thiserror::Error;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum FsyncMode {
    Always,
    Never,
    IntervalMs(u64),
}

impl From<FsyncMode> for SyncPolicy {
    fn from(value: FsyncMode) -> Self {
        match value {
            FsyncMode::Always => SyncPolicy::Always,
            FsyncMode::Never => SyncPolicy::Never,
            FsyncMode::IntervalMs(ms) => SyncPolicy::Interval(Duration::from_millis(ms)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineConfig {
    pub dir: PathBuf,
    pub queue_capacity: usize,
    pub replication_subscriber_capacity: usize,
    pub wal_segment_max_bytes: u64,
    pub wal_retain_segments: usize,
    pub wal_page_cache_segments: usize,
    pub wal_read_buffer_bytes: usize,
    pub wal_scrub_on_startup: bool,
    pub wal_quarantine_corrupt: bool,
    pub replication_max_lag: u64,
    pub replication_max_backpressure_events: u64,
    pub fsync_mode: FsyncMode,
    pub checkpoint_every: u64,
    pub truncate_wal_on_checkpoint: bool,
    pub metadata_catalog_enabled: bool,
    pub at_rest_key_env: Option<String>,
    pub at_rest_key_id: Option<String>,
    pub busy_retry_ms: u64,
}

impl EngineConfig {
    pub fn new(dir: impl AsRef<Path>) -> Self {
        Self {
            dir: dir.as_ref().to_path_buf(),
            queue_capacity: 16_384,
            replication_subscriber_capacity: 1024,
            wal_segment_max_bytes: 0,
            wal_retain_segments: usize::MAX,
            wal_page_cache_segments: 32,
            wal_read_buffer_bytes: 64 * 1024,
            wal_scrub_on_startup: true,
            wal_quarantine_corrupt: true,
            replication_max_lag: 1024,
            replication_max_backpressure_events: 0,
            fsync_mode: FsyncMode::Always,
            checkpoint_every: 256,
            truncate_wal_on_checkpoint: true,
            metadata_catalog_enabled: true,
            at_rest_key_env: None,
            at_rest_key_id: None,
            busy_retry_ms: 5,
        }
    }
}

#[derive(Debug, Error)]
pub enum ApplyError {
    #[error("compare-and-set sequence mismatch for key {key:?}: expected={expected} actual={actual:?}")]
    CasMismatch {
        key: KeyRef,
        expected: u64,
        actual: Option<u64>,
    },
    #[error("delete target missing: {0:?}")]
    KeyMissing(KeyRef),
    #[error("validation failed: {0}")]
    Validation(#[from] ValidationError),
}

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Apply(#[from] ApplyError),
    #[error(transparent)]
    Wal(#[from] WalError),
    #[error(transparent)]
    Checkpoint(#[from] CheckpointError),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("binary serialization error: {0}")]
    Binary(#[from] Box<bincode::ErrorKind>),
    #[error("writer queue is full; retry_after_ms={retry_after_ms}")]
    Busy { retry_after_ms: u64 },
    #[error("writer thread closed")]
    Closed,
    #[error("replication sequence mismatch: expected={expected} got={got}")]
    ReplicationSeqMismatch { expected: u64, got: u64 },
    #[error(
        "read mode not ready: mode={mode:?} required_seq={required_seq} current_seq={current_seq}"
    )]
    ReadModeNotReady {
        mode: ReplicaReadMode,
        required_seq: u64,
        current_seq: u64,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ReplicaReadMode {
    Stale,
    ReadAfterApply,
    QuorumRead,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default)]
pub struct Metrics {
    pub writes: u64,
    pub deletes: u64,
    pub commit_failures: u64,
    pub queue_full: u64,
    pub last_commit_us: u64,
    pub total_commit_us: u128,
    pub last_seq: u64,
    pub checkpoints: u64,
    pub p50_commit_us: u64,
    pub p95_commit_us: u64,
    pub p99_commit_us: u64,
    pub p999_commit_us: u64,
    pub live_keys: u64,
    pub expired_keys: u64,
    pub tombstones: u64,
    pub total_versions: u64,
    pub total_value_bytes: u64,
    pub replicated_commits: u64,
    pub replica_commit_index: u64,
    pub replica_applied_seq: u64,
    pub replication_backpressure_events: u64,
    pub replication_dropped_subscribers: u64,
    pub wal_scrub_scanned_files: u64,
    pub wal_quarantined_files: u64,
    pub wal_scrub_issues: u64,
    pub recovery_records_applied: u64,
    pub recovery_elapsed_ms: u64,
    pub metadata_catalog_updates: u64,
    pub metadata_catalog_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationRecord {
    pub seq: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationSnapshot {
    pub seq: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub seq: u64,
    pub entries: Vec<ValueEntry>,
    pub versions: Vec<ValueVersion>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotInfo {
    pub seq: u64,
    pub live_keys: usize,
    pub expired_keys: usize,
    pub total_versions: usize,
    pub tombstones: usize,
    pub total_value_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotBackupInfo {
    pub seq: u64,
    pub checkpoint_path: PathBuf,
    pub wal_archive_dir: Option<PathBuf>,
    pub archived_wal_files: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NamespaceQueryFilter {
    pub prefix: Option<String>,
    pub include_tombstones: bool,
    pub include_expired: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryPage<T> {
    pub items: Vec<T>,
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct State {
    seq: u64,
    entries: HashMap<KeyRef, ValueEntry>,
    history_by_key: HashMap<KeyRef, Vec<ValueVersion>>,
}

#[derive(Debug, Clone, Default)]
struct ShardState {
    entries: HashMap<KeyRef, ValueEntry>,
    history_by_key: HashMap<KeyRef, Vec<ValueVersion>>,
}

#[derive(Debug, Clone, Copy, Default)]
struct MetricsDelta {
    writes: u64,
    deletes: u64,
    total_versions: u64,
    live_key_delta: i64,
    tombstone_delta: i64,
    total_value_bytes_delta: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PersistedState {
    seq: u64,
    entries: Vec<ValueEntry>,
    versions: Vec<ValueVersion>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PersistedCheckpointState {
    seq: u64,
    shards: Vec<PersistedCheckpointShard>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PersistedCheckpointShard {
    entries: Vec<ValueEntry>,
    history_by_key: Vec<(KeyRef, Vec<ValueVersion>)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum Event {
    PutValues(Vec<PutValue>),
    DeleteValues(Vec<DeleteValue>),
}

enum Command {
    Commit(Event, mpsc::Sender<Result<u64, EngineError>>),
}

pub struct KvEngine {
    tx: Sender<Command>,
    wal: Arc<Mutex<Wal>>,
    shards: Arc<Vec<RwLock<ShardState>>>,
    next_seq: Arc<AtomicU64>,
    metrics: Arc<RwLock<Metrics>>,
    subscribers: Arc<RwLock<Vec<mpsc::SyncSender<ReplicationRecord>>>>,
    commit_barrier: Arc<RwLock<()>>,
    replication_subscriber_capacity: usize,
    replication_max_lag: u64,
    replication_max_backpressure_events: u64,
    config: EngineConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationSloStatus {
    pub ok: bool,
    pub lag: u64,
    pub backpressure_events: u64,
    pub dropped_subscribers: u64,
    pub alerts: Vec<String>,
}

impl KvEngine {
    pub fn open(config: EngineConfig) -> Result<Self, EngineError> {
        fs::create_dir_all(&config.dir)?;
        let mut wal =
            Wal::open_with_options(wal_path(&config), config.fsync_mode.into(), wal_options(&config))?;
        let scrub = if config.wal_scrub_on_startup {
            Some(wal.scrub_checksum(config.wal_quarantine_corrupt)?)
        } else {
            None
        };

        let checkpoint = read_checkpoint_for_config(&config, checkpoint_path(&config))?;
        let mut recovery_metrics = None;
        let mut shards = if let Some(checkpoint) = checkpoint.as_ref() {
            let (shards, metrics) = shards_and_metrics_from_checkpoint_payload(&checkpoint.payload)?;
            recovery_metrics = Some((checkpoint.seq, metrics));
            shards
        } else {
            (0..shard_count())
                .map(|_| RwLock::new(ShardState::default()))
                .collect()
        };

        let recovery_started = Instant::now();
        let wal_records = wal.read_all()?;
        let recovered_records = if wal_records.is_empty() {
            0
        } else {
            let seq = checkpoint.as_ref().map(|checkpoint| checkpoint.seq).unwrap_or_default();
            let mut state = aggregate_state_from_shards(seq, &shards);
            let recovered = recover_from_wal(&mut state, wal_records)?;
            shards = shards_from_state(&state, shard_count());
            recovery_metrics = Some((
                state.seq,
                metrics_from_state(&state, state.seq),
            ));
            recovered
        };
        let recovery_elapsed_ms = recovery_started.elapsed().as_millis() as u64;

        let (state_seq, mut metrics) = recovery_metrics.unwrap_or((0, Metrics::default()));
        metrics.replica_commit_index = state_seq;
        metrics.replica_applied_seq = state_seq;
        metrics.recovery_records_applied = recovered_records;
        metrics.recovery_elapsed_ms = recovery_elapsed_ms;
        if let Some(report) = scrub {
            metrics.wal_scrub_scanned_files = report.scanned_files as u64;
            metrics.wal_quarantined_files = report.quarantined_files as u64;
            metrics.wal_scrub_issues = report.issues.len() as u64;
        }
        if config.metadata_catalog_enabled && upsert_catalog(catalog_path(&config), state_seq)? {
            metrics.metadata_catalog_updates += 1;
            metrics.metadata_catalog_seq = state_seq;
        }

        let wal = Arc::new(Mutex::new(wal));
        let shards = Arc::new(shards);
        let next_seq = Arc::new(AtomicU64::new(state_seq));
        let metrics = Arc::new(RwLock::new(metrics));
        let subscribers = Arc::new(RwLock::new(Vec::new()));
        let (tx, rx) = bounded(config.queue_capacity);

        let worker_wal = Arc::clone(&wal);
        let worker_shards = Arc::clone(&shards);
        let worker_next_seq = Arc::clone(&next_seq);
        let worker_metrics = Arc::clone(&metrics);
        let worker_subscribers = Arc::clone(&subscribers);
        let worker_barrier = Arc::new(RwLock::new(()));
        let worker_barrier_thread = Arc::clone(&worker_barrier);
        let worker_config = config.clone();
        thread::spawn(move || {
            writer_loop(
                rx,
                worker_wal,
                worker_shards,
                worker_next_seq,
                worker_metrics,
                worker_subscribers,
                worker_barrier_thread,
                worker_config,
            );
        });

        Ok(Self {
            tx,
            wal,
            shards,
            next_seq,
            metrics,
            subscribers,
            commit_barrier: worker_barrier,
            replication_subscriber_capacity: config.replication_subscriber_capacity,
            replication_max_lag: config.replication_max_lag,
            replication_max_backpressure_events: config.replication_max_backpressure_events,
            config,
        })
    }

    pub fn put_values(&self, batch: &[PutValue]) -> Result<u64, EngineError> {
        self.send(Command::Commit(Event::PutValues(batch.to_vec()), mpsc::channel().0))
    }

    pub fn delete_values(&self, batch: &[DeleteValue]) -> Result<u64, EngineError> {
        self.send(Command::Commit(Event::DeleteValues(batch.to_vec()), mpsc::channel().0))
    }

    pub fn compact(&self) -> Result<u64, EngineError> {
        let _barrier = self.commit_barrier.write().expect("lock");
        let seq = self.next_seq.load(Ordering::SeqCst);
        let mut all_shards = lock_all_shards(&self.shards);
        for shard in &mut all_shards {
            prune_versions_in_shard(&mut shard.1);
        }
        let aggregate = state_from_locked_shards(seq, &all_shards);
        write_checkpoint_for_config(
            &self.config,
            checkpoint_path(&self.config),
            Checkpoint {
                seq,
                payload: encode_checkpoint_state(&aggregate)?,
            },
        )?;
        if self.config.truncate_wal_on_checkpoint {
            self.wal.lock().expect("wal").reset()?;
        }
        {
            let mut metrics = self.metrics.write().expect("lock");
            metrics.checkpoints += 1;
            refresh_metrics(&mut metrics, &aggregate, seq);
            if self.config.metadata_catalog_enabled && upsert_catalog(catalog_path(&self.config), seq)? {
                metrics.metadata_catalog_updates += 1;
                metrics.metadata_catalog_seq = seq;
            }
        }
        Ok(seq)
    }

    pub fn apply_replication(&self, record: ReplicationRecord) -> Result<u64, EngineError> {
        {
            let _barrier = self.commit_barrier.read().expect("lock");
            let expected = self.next_seq.load(Ordering::SeqCst).saturating_add(1);
            if record.seq != expected {
                return Err(EngineError::ReplicationSeqMismatch {
                    expected,
                    got: record.seq,
                });
            }
            let event = decode_event(&record.payload)?;
            let mut shard_guards = self.lock_event_shards(&event);
            validate_event_in_locked_shards(&event, &mut shard_guards)?;
            self.wal.lock().expect("wal").append(&WalRecord {
                seq: record.seq,
                payload: record.payload.clone(),
            })?;
            let delta = apply_event_in_locked_shards(record.seq, event, &mut shard_guards)?;
            self.next_seq.store(record.seq, Ordering::SeqCst);
            broadcast_replication(&self.subscribers, &self.metrics, record.seq, record.payload.clone());
            {
                let mut metrics = self.metrics.write().expect("lock");
                metrics.replicated_commits += 1;
                metrics.replica_commit_index = record.seq;
                metrics.replica_applied_seq = record.seq;
                apply_metrics_delta(&mut metrics, record.seq, delta);
            }
        }
        self.maybe_checkpoint_after_commit(record.seq)?;
        Ok(record.seq)
    }

    pub fn install_replication_snapshot(
        &self,
        snapshot: ReplicationSnapshot,
    ) -> Result<u64, EngineError> {
        let snapshot: Snapshot = serde_json::from_slice(&snapshot.payload)?;
        let _barrier = self.commit_barrier.write().expect("lock");
        let state = state_from_persisted(PersistedState {
            seq: snapshot.seq,
            entries: snapshot.entries,
            versions: snapshot.versions,
        });
        replace_shards_from_state(&self.shards, &state);
        self.next_seq.store(state.seq, Ordering::SeqCst);
        write_checkpoint_for_config(
            &self.config,
            checkpoint_path(&self.config),
            Checkpoint {
                seq: state.seq,
                payload: encode_checkpoint_state(&state)?,
            },
        )?;
        self.wal.lock().expect("wal").reset()?;
        refresh_metrics(&mut self.metrics.write().expect("lock"), &state, state.seq);
        Ok(state.seq)
    }

    pub fn replication_snapshot(&self) -> Result<ReplicationSnapshot, EngineError> {
        Ok(ReplicationSnapshot {
            seq: self.snapshot().seq,
            payload: serde_json::to_vec(&self.snapshot())?,
        })
    }

    pub fn subscribe_replication(&self) -> mpsc::Receiver<ReplicationRecord> {
        let (tx, rx) = mpsc::sync_channel(self.replication_subscriber_capacity.max(1));
        self.subscribers.write().expect("lock").push(tx);
        rx
    }

    pub fn get(&self, key: &KeyRef) -> Option<ValueEntry> {
        self.get_at(key, now_unix_ms())
    }

    pub fn get_with_mode(
        &self,
        key: &KeyRef,
        mode: ReplicaReadMode,
        min_seq: u64,
    ) -> Result<Option<ValueEntry>, EngineError> {
        self.ensure_read_mode(mode, min_seq)?;
        Ok(self.get(key))
    }

    pub fn get_batch(&self, keys: &[KeyRef]) -> Vec<ValueEntry> {
        let now = now_unix_ms();
        let mut grouped: HashMap<usize, Vec<&KeyRef>> = HashMap::new();
        for key in keys {
            grouped.entry(shard_index(key, self.shards.len())).or_default().push(key);
        }
        let mut values = Vec::with_capacity(keys.len());
        for (shard_id, shard_keys) in grouped {
            let shard = self.shards[shard_id].read().expect("lock");
            for key in shard_keys {
                if let Some(entry) = shard.entries.get(key).cloned() {
                    if !entry.tombstone && !is_expired(&entry, now) {
                        values.push(entry);
                    }
                }
            }
        }
        values
    }

    pub fn list_namespace_page(
        &self,
        namespace: &str,
        limit: usize,
        page_token: Option<String>,
        filter: Option<NamespaceQueryFilter>,
    ) -> QueryPage<ValueEntry> {
        let filter = filter.unwrap_or_default();
        let cursor = page_token.unwrap_or_default();
        let now = now_unix_ms();
        let mut items = Vec::new();
        for shard in self.shards.iter() {
            items.extend(
                shard
                    .read().expect("lock")
                    .entries
                    .values()
                    .filter(|entry| entry.key.namespace == namespace)
                    .filter(|entry| {
                        filter
                            .prefix
                            .as_ref()
                            .map(|prefix| entry.key.key.starts_with(prefix))
                            .unwrap_or(true)
                    })
                    .filter(|entry| filter.include_tombstones || !entry.tombstone)
                    .filter(|entry| filter.include_expired || !is_expired(entry, now))
                    .cloned(),
            );
        }
        items.sort_by(|a, b| a.key.key.cmp(&b.key.key));
        if !cursor.is_empty() {
            items.retain(|entry| entry.key.key > cursor);
        }
        let limit = limit.max(1);
        let next_page_token = items.get(limit).map(|entry| entry.key.key.clone());
        items.truncate(limit);
        QueryPage {
            items,
            next_page_token,
        }
    }

    pub fn list_key_versions(&self, key: &KeyRef, limit: usize) -> Vec<ValueVersion> {
        let shard = self.shards[shard_index(key, self.shards.len())].read().expect("lock");
        let mut versions = Vec::new();
        if let Some(entry) = shard.entries.get(key) {
            versions.push(version_from_entry(entry));
        }
        if let Some(history) = shard.history_by_key.get(key) {
            versions.extend(history.iter().rev().cloned());
        }
        versions.truncate(limit.max(1));
        versions
    }

    pub fn namespace_stats(&self, namespace: &str) -> NamespaceStats {
        let now = now_unix_ms();
        let mut stats = NamespaceStats {
            namespace: namespace.to_string(),
            ..NamespaceStats::default()
        };
        for shard in self.shards.iter() {
            let shard = shard.read().expect("lock");
            for entry in shard.entries.values().filter(|entry| entry.key.namespace == namespace) {
                stats.latest_seq = stats.latest_seq.max(entry.version_seq);
                if entry.tombstone {
                    stats.tombstones += 1;
                } else if is_expired(entry, now) {
                    stats.expired_keys += 1;
                } else {
                    stats.live_keys += 1;
                    stats.total_value_bytes += entry.value.len() as u64;
                }
            }
            stats.versions += shard
                .entries
                .values()
                .filter(|entry| entry.key.namespace == namespace)
                .count() as u64;
            for versions in shard.history_by_key.values() {
                for version in versions.iter().filter(|version| version.key.namespace == namespace) {
                    let _ = version;
                    stats.versions += 1;
                }
            }
        }
        stats
    }

    pub fn snapshot(&self) -> Snapshot {
        let state = aggregate_state_from_shards(self.next_seq.load(Ordering::SeqCst), &self.shards);
        let persisted = persisted_state_from_state(&state);
        Snapshot {
            seq: state.seq,
            entries: persisted.entries,
            versions: persisted.versions,
        }
    }

    pub fn snapshot_info(&self) -> SnapshotInfo {
        let now = now_unix_ms();
        let state = aggregate_state_from_shards(self.next_seq.load(Ordering::SeqCst), &self.shards);
        let live_keys = state.entries.values().filter(|entry| !entry.tombstone && !is_expired(entry, now)).count();
        let expired_keys = state.entries.values().filter(|entry| !entry.tombstone && is_expired(entry, now)).count();
        let tombstones = state.entries.values().filter(|entry| entry.tombstone).count();
        let total_value_bytes = state.entries.values().filter(|entry| !entry.tombstone && !is_expired(entry, now)).map(|entry| entry.value.len() as u64).sum();
        SnapshotInfo {
            seq: state.seq,
            live_keys,
            expired_keys,
            total_versions: state.entries.len() + state.history_by_key.values().map(Vec::len).sum::<usize>(),
            tombstones,
            total_value_bytes,
        }
    }

    pub fn metrics(&self) -> Metrics {
        let mut metrics = *self.metrics.read().expect("lock");
        let now = now_unix_ms();
        metrics.expired_keys = self.shards.iter().map(|shard| {
            shard.read().expect("lock").entries.values().filter(|entry| !entry.tombstone && is_expired(entry, now)).count() as u64
        }).sum();
        metrics
    }

    pub fn replication_slo_status(&self) -> ReplicationSloStatus {
        let metrics = self.metrics();
        let lag = metrics.last_seq.saturating_sub(metrics.replica_applied_seq);
        let mut alerts = Vec::new();
        if lag > self.replication_max_lag {
            alerts.push(format!("replication lag {} exceeds max {}", lag, self.replication_max_lag));
        }
        if metrics.replication_backpressure_events > self.replication_max_backpressure_events {
            alerts.push(format!(
                "replication backpressure {} exceeds max {}",
                metrics.replication_backpressure_events, self.replication_max_backpressure_events
            ));
        }
        ReplicationSloStatus {
            ok: alerts.is_empty(),
            lag,
            backpressure_events: metrics.replication_backpressure_events,
            dropped_subscribers: metrics.replication_dropped_subscribers,
            alerts,
        }
    }

    pub fn hot_backup(
        &self,
        backup_dir: impl AsRef<Path>,
        archive_wal: bool,
    ) -> Result<HotBackupInfo, EngineError> {
        fs::create_dir_all(backup_dir.as_ref())?;
        let seq = self.compact()?;
        let checkpoint_src = checkpoint_path(&self.config);
        let checkpoint_dst = backup_dir.as_ref().join("kv.checkpoint");
        if checkpoint_src.exists() {
            fs::copy(&checkpoint_src, &checkpoint_dst)?;
        }
        let mut wal_archive_dir = None;
        let mut archived_wal_files = 0usize;
        if archive_wal {
            let wal_dir = backup_dir.as_ref().join("wal");
            fs::create_dir_all(&wal_dir)?;
            let base = wal_path(&self.config);
            let prefix = base.file_name().and_then(|n| n.to_str()).unwrap_or("kv.wal");
            let parent = base.parent().unwrap_or(self.config.dir.as_path());
            for entry in fs::read_dir(parent)? {
                let entry = entry?;
                let path = entry.path();
                let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
                if name == prefix || name.starts_with(&format!("{prefix}.seg.")) {
                    fs::copy(&path, wal_dir.join(name))?;
                    archived_wal_files += 1;
                }
            }
            wal_archive_dir = Some(wal_dir);
        }
        Ok(HotBackupInfo {
            seq,
            checkpoint_path: checkpoint_dst,
            wal_archive_dir,
            archived_wal_files,
        })
    }

    pub fn restore_from_backup(
        backup_dir: impl AsRef<Path>,
        dest_dir: impl AsRef<Path>,
        _target_seq: Option<u64>,
    ) -> Result<Self, EngineError> {
        fs::create_dir_all(dest_dir.as_ref())?;
        let checkpoint = backup_dir.as_ref().join("kv.checkpoint");
        if checkpoint.exists() {
            fs::copy(&checkpoint, dest_dir.as_ref().join("kv.checkpoint"))?;
        }
        let wal_dir = backup_dir.as_ref().join("wal");
        if wal_dir.exists() {
            for entry in fs::read_dir(&wal_dir)? {
                let entry = entry?;
                let path = entry.path();
                if let Some(name) = path.file_name() {
                    fs::copy(&path, dest_dir.as_ref().join(name))?;
                }
            }
        }
        Self::open(EngineConfig::new(dest_dir))
    }

    fn commit_event(&self, event: Event) -> Result<u64, EngineError> {
        commit_event_shared(
            &self.wal,
            &self.shards,
            &self.next_seq,
            &self.metrics,
            &self.subscribers,
            &self.commit_barrier,
            &self.config,
            event,
        )
    }

    fn ensure_read_mode(&self, mode: ReplicaReadMode, min_seq: u64) -> Result<(), EngineError> {
        if mode == ReplicaReadMode::Stale {
            return Ok(());
        }
        let current_seq = self.next_seq.load(Ordering::SeqCst);
        if current_seq < min_seq {
            return Err(EngineError::ReadModeNotReady {
                mode,
                required_seq: min_seq,
                current_seq,
            });
        }
        Ok(())
    }

    fn get_at(&self, key: &KeyRef, now_ms: u64) -> Option<ValueEntry> {
        let entry = self.shards[shard_index(key, self.shards.len())]
            .read().expect("lock")
            .entries
            .get(key)
            .cloned()?;
        if entry.tombstone || is_expired(&entry, now_ms) {
            None
        } else {
            Some(entry)
        }
    }

    fn maybe_checkpoint_after_commit(&self, seq: u64) -> Result<(), EngineError> {
        if self.config.checkpoint_every == 0 || seq % self.config.checkpoint_every != 0 {
            return Ok(());
        }
        let _barrier = self.commit_barrier.write().expect("lock");
        let current_seq = self.next_seq.load(Ordering::SeqCst);
        let state = aggregate_state_from_shards(current_seq, &self.shards);
        write_checkpoint_for_config(
            &self.config,
            checkpoint_path(&self.config),
            Checkpoint {
                seq: current_seq,
                payload: encode_checkpoint_state(&state)?,
            },
        )?;
        if self.config.truncate_wal_on_checkpoint {
            self.wal.lock().expect("wal").reset()?;
        }
        let mut metrics = self.metrics.write().expect("lock");
        metrics.checkpoints += 1;
        if self.config.metadata_catalog_enabled && upsert_catalog(catalog_path(&self.config), current_seq)? {
            metrics.metadata_catalog_updates += 1;
            metrics.metadata_catalog_seq = current_seq;
        }
        Ok(())
    }

    fn lock_event_shards<'a>(
        &'a self,
        event: &Event,
    ) -> Vec<(usize, RwLockWriteGuard<'a, ShardState>)> {
        let mut ids = shard_ids_for_event(event, self.shards.len());
        ids.sort_unstable();
        ids.dedup();
        ids.into_iter()
            .map(|id| (id, self.shards[id].write().expect("lock")))
            .collect()
    }

    fn send(&self, command: Command) -> Result<u64, EngineError> {
        let (reply_tx, reply_rx) = mpsc::channel();
        let command = match command {
            Command::Commit(event, _) => Command::Commit(event, reply_tx),
        };
        self.tx.send(command).map_err(|_| EngineError::Closed)?;
        reply_rx.recv().map_err(|_| EngineError::Closed)?
    }
}

fn shard_count() -> usize {
    256
}

fn shard_index(key: &KeyRef, total: usize) -> usize {
    let mut hasher = Hasher::new();
    hasher.update(key.namespace.as_bytes());
    hasher.update(&[0]);
    hasher.update(key.key.as_bytes());
    (hasher.finalize() as usize) % total.max(1)
}

fn shard_ids_for_event(event: &Event, total: usize) -> Vec<usize> {
    match event {
        Event::PutValues(batch) => batch.iter().map(|put| shard_index(&put.key, total)).collect(),
        Event::DeleteValues(batch) => batch.iter().map(|delete| shard_index(&delete.key, total)).collect(),
    }
}

fn lock_all_shards<'a>(shards: &'a [RwLock<ShardState>]) -> Vec<(usize, RwLockWriteGuard<'a, ShardState>)> {
    shards
        .iter()
        .enumerate()
        .map(|(id, shard)| (id, shard.write().expect("lock")))
        .collect()
}

fn shards_from_state(state: &State, total: usize) -> Vec<RwLock<ShardState>> {
    let mut shards = vec![ShardState::default(); total];
    for (key, entry) in &state.entries {
        shards[shard_index(key, total)]
            .entries
            .insert(key.clone(), entry.clone());
    }
    for (key, versions) in &state.history_by_key {
        shards[shard_index(key, total)]
            .history_by_key
            .insert(key.clone(), versions.clone());
    }
    shards.into_iter().map(RwLock::new).collect()
}

fn replace_shards_from_state(shards: &[RwLock<ShardState>], state: &State) {
    for shard in shards {
        let mut shard = shard.write().expect("lock");
        shard.entries.clear();
        shard.history_by_key.clear();
    }
    for (key, entry) in &state.entries {
        let mut shard = shards[shard_index(key, shards.len())].write().expect("lock");
        shard.entries.insert(key.clone(), entry.clone());
    }
    for (key, versions) in &state.history_by_key {
        let mut shard = shards[shard_index(key, shards.len())].write().expect("lock");
        shard.history_by_key.insert(key.clone(), versions.clone());
    }
}

fn aggregate_state_from_shards(seq: u64, shards: &[RwLock<ShardState>]) -> State {
    let mut state = State {
        seq,
        ..State::default()
    };
    for shard in shards {
        let shard = shard.read().expect("lock");
        for (key, entry) in &shard.entries {
            state.entries.insert(key.clone(), entry.clone());
        }
        for (key, versions) in &shard.history_by_key {
            state.history_by_key.insert(key.clone(), versions.clone());
        }
    }
    state
}

fn state_from_locked_shards(seq: u64, shards: &[(usize, RwLockWriteGuard<'_, ShardState>)]) -> State {
    let mut state = State {
        seq,
        ..State::default()
    };
    for (_, shard) in shards {
        for (key, entry) in &shard.entries {
            state.entries.insert(key.clone(), entry.clone());
        }
        for (key, versions) in &shard.history_by_key {
            state.history_by_key.insert(key.clone(), versions.clone());
        }
    }
    state
}

fn validate_event_in_locked_shards(
    event: &Event,
    shards: &mut [(usize, RwLockWriteGuard<'_, ShardState>)],
) -> Result<(), EngineError> {
    match event {
        Event::PutValues(batch) => {
            for put in batch {
                if let Some(expected) = put.expected_seq {
                    let shard = shard_for_locked_key(shards, &put.key)?;
                    let actual = shard.entries.get(&put.key).map(|entry| entry.version_seq);
                    if actual != Some(expected) {
                        return Err(ApplyError::CasMismatch {
                            key: put.key.clone(),
                            expected,
                            actual,
                        }
                        .into());
                    }
                }
            }
        }
        Event::DeleteValues(batch) => {
            for delete in batch {
                let shard = shard_for_locked_key(shards, &delete.key)?;
                let current = shard.entries.get(&delete.key).cloned();
                if current.is_none() {
                    return Err(ApplyError::KeyMissing(delete.key.clone()).into());
                }
                if let Some(expected) = delete.expected_seq {
                    let actual = current.as_ref().map(|entry| entry.version_seq);
                    if actual != Some(expected) {
                        return Err(ApplyError::CasMismatch {
                            key: delete.key.clone(),
                            expected,
                            actual,
                        }
                        .into());
                    }
                }
            }
        }
    }
    Ok(())
}

fn validate_event_static(event: &Event) -> Result<(), EngineError> {
    match event {
        Event::PutValues(batch) => {
            for put in batch {
                validate_put(put).map_err(ApplyError::from)?;
            }
        }
        Event::DeleteValues(batch) => {
            for delete in batch {
                validate_delete(delete).map_err(ApplyError::from)?;
            }
        }
    }
    Ok(())
}

fn can_append_before_lock(event: &Event) -> bool {
    match event {
        Event::PutValues(batch) => batch.iter().all(|put| put.expected_seq.is_none()),
        Event::DeleteValues(_) => false,
    }
}

fn apply_event_in_locked_shards(
    seq: u64,
    event: Event,
    shards: &mut [(usize, RwLockWriteGuard<'_, ShardState>)],
) -> Result<MetricsDelta, EngineError> {
    let mut delta = MetricsDelta::default();
    match event {
        Event::PutValues(batch) => {
            for put in batch {
                let shard = shard_for_locked_key(shards, &put.key)?;
                let PutValue {
                    key,
                    value,
                    content_type,
                    cache_control,
                    tags,
                    ttl_ms,
                    expected_seq: _,
                    created_at_ms,
                    flags,
                    user_data,
                } = put;
                let value_len = value.len() as i64;
                let expires_at_ms = ttl_ms.map(|ttl| created_at_ms.saturating_add(ttl));
                let etag = etag_for(&key, &value, seq);
                let entry = ValueEntry {
                    key: key.clone(),
                    value,
                    content_type,
                    cache_control,
                    tags,
                    expires_at_ms,
                    flags: flags & !FLAG_TOMBSTONE,
                    user_data,
                    version_seq: seq,
                    committed_at_ms: created_at_ms,
                    tombstone: false,
                    etag,
                };
                let previous = shard.entries.insert(key.clone(), entry);
                adjust_delta_for_replaced_entry(&mut delta, previous.as_ref());
                delta.live_key_delta += 1;
                delta.total_value_bytes_delta += value_len;
                delta.writes += 1;
                delta.total_versions += 1;
                if let Some(previous) = previous.as_ref() {
                    shard
                        .history_by_key
                        .entry(key)
                        .or_default()
                        .push(version_from_entry(previous));
                }
            }
        }
        Event::DeleteValues(batch) => {
            for delete in batch {
                let shard = shard_for_locked_key(shards, &delete.key)?;
                let current = shard.entries.remove(&delete.key);
                let etag = etag_for(&delete.key, &[], seq);
                let tombstone = ValueEntry {
                    key: delete.key.clone(),
                    value: Bytes::new(),
                    content_type: None,
                    cache_control: None,
                    tags: Vec::new(),
                    expires_at_ms: None,
                    flags: FLAG_TOMBSTONE,
                    user_data: delete.user_data,
                    version_seq: seq,
                    committed_at_ms: delete.deleted_at_ms,
                    tombstone: true,
                    etag: etag.clone(),
                };
                adjust_delta_for_replaced_entry(&mut delta, current.as_ref());
                delta.tombstone_delta += 1;
                delta.deletes += 1;
                delta.total_versions += 1;
                if let Some(current) = current.as_ref() {
                    shard
                        .history_by_key
                        .entry(delete.key.clone())
                        .or_default()
                        .push(version_from_entry(current));
                }
                shard.entries.insert(delete.key.clone(), tombstone);
            }
        }
    }
    Ok(delta)
}

fn shard_for_locked_key<'a>(
    shards: &'a mut [(usize, RwLockWriteGuard<'_, ShardState>)],
    key: &KeyRef,
) -> Result<&'a mut ShardState, EngineError> {
    let shard_id = shard_index(key, shard_count());
    shards
        .iter_mut()
        .find(|(id, _)| *id == shard_id)
        .map(|(_, shard)| &mut **shard)
        .ok_or_else(|| {
            EngineError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "missing shard lock",
            ))
        })
}

fn prune_versions_in_shard(shard: &mut ShardState) {
    let now = now_unix_ms();
    for (key, versions) in &mut shard.history_by_key {
        versions.sort_by_key(|version| version.version_seq);
        let latest_seq = shard.entries.get(key).map(|entry| entry.version_seq);
        versions.retain(|version| {
            let expired = version.expires_at_ms.map(|ts| ts <= now).unwrap_or(false);
            latest_seq != Some(version.version_seq) && (!version.tombstone && !expired)
        });
    }
    shard.history_by_key.retain(|_, versions| !versions.is_empty());
}

fn writer_loop(
    rx: Receiver<Command>,
    wal: Arc<Mutex<Wal>>,
    shards: Arc<Vec<RwLock<ShardState>>>,
    next_seq: Arc<AtomicU64>,
    metrics: Arc<RwLock<Metrics>>,
    subscribers: Arc<RwLock<Vec<mpsc::SyncSender<ReplicationRecord>>>>,
    commit_barrier: Arc<RwLock<()>>,
    config: EngineConfig,
) {
    while let Ok(first) = rx.recv() {
        let mut batch = Vec::with_capacity(4096);
        batch.push(first);
        let available = rx.len().min(4095);
        if available > 0 {
            batch.reserve(available);
        }
        while batch.len() < 4096 {
            match rx.try_recv() {
                Ok(cmd) => batch.push(cmd),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => break,
            }
        }
        process_command_batch(
            batch,
            &wal,
            &shards,
            &next_seq,
            &metrics,
            &subscribers,
            &commit_barrier,
            &config,
        );
    }
}

fn process_command_batch(
    batch: Vec<Command>,
    wal: &Arc<Mutex<Wal>>,
    shards: &Arc<Vec<RwLock<ShardState>>>,
    next_seq: &Arc<AtomicU64>,
    metrics: &Arc<RwLock<Metrics>>,
    subscribers: &Arc<RwLock<Vec<mpsc::SyncSender<ReplicationRecord>>>>,
    commit_barrier: &Arc<RwLock<()>>,
    config: &EngineConfig,
) {
    let mut groups: Vec<(Event, Vec<mpsc::Sender<Result<u64, EngineError>>>)> = Vec::new();
    for command in batch {
        match command {
            Command::Commit(Event::PutValues(puts), reply) if can_coalesce_put_batch(&puts) => {
                if let Some((Event::PutValues(existing), replies)) = groups.last_mut() {
                    existing.extend(puts);
                    replies.push(reply);
                } else {
                    groups.push((Event::PutValues(puts), vec![reply]));
                }
            }
            Command::Commit(event, reply) => groups.push((event, vec![reply])),
        }
    }

    let results = commit_grouped_events(
        wal,
        shards,
        next_seq,
        metrics,
        subscribers,
        commit_barrier,
        config,
        groups.iter().map(|(event, _)| event).collect(),
    );

    for ((_, replies), result) in groups.into_iter().zip(results.into_iter()) {
        for reply in replies {
            let _ = reply.send(clone_commit_result(&result));
        }
    }
}

fn commit_grouped_events(
    wal: &Arc<Mutex<Wal>>,
    shards: &Arc<Vec<RwLock<ShardState>>>,
    next_seq: &Arc<AtomicU64>,
    metrics: &Arc<RwLock<Metrics>>,
    subscribers: &Arc<RwLock<Vec<mpsc::SyncSender<ReplicationRecord>>>>,
    commit_barrier: &Arc<RwLock<()>>,
    config: &EngineConfig,
    events: Vec<&Event>,
) -> Vec<Result<u64, EngineError>> {
    let started = Instant::now();
    let seq_start = next_seq.fetch_add(events.len() as u64, Ordering::SeqCst) + 1;
    let seqs: Vec<u64> = (0..events.len()).map(|idx| seq_start + idx as u64).collect();

    for event in &events {
        if let Err(err) = validate_event_static(event) {
            next_seq.fetch_sub(events.len() as u64, Ordering::SeqCst);
            metrics.write().expect("lock").commit_failures += 1;
            return events
                .iter()
                .map(|_| Err(EngineError::Io(std::io::Error::new(std::io::ErrorKind::Other, err.to_string()))))
                .collect();
        }
    }

    let payloads: Vec<Vec<u8>> = events.iter().map(|event| encode_event(event)).collect();
    let wal_records: Vec<WalRecord> = seqs
        .iter()
        .zip(payloads.iter())
        .map(|(seq, payload)| WalRecord {
            seq: *seq,
            payload: payload.clone(),
        })
        .collect();

    let results = {
        let _barrier = commit_barrier.read().expect("lock");
        if let Err(err) = wal.lock().expect("wal").append_many(&wal_records) {
            next_seq.fetch_sub(events.len() as u64, Ordering::SeqCst);
            metrics.write().expect("lock").commit_failures += events.len() as u64;
            let message = err.to_string();
            return events
                .iter()
                .map(|_| {
                    Err(EngineError::Io(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        message.clone(),
                    )))
                })
                .collect();
        }

        let mut results = Vec::with_capacity(events.len());
        for ((event, seq), payload) in events.into_iter().zip(seqs.iter()).zip(payloads.into_iter()) {
            match event {
                Event::PutValues(batch) if can_apply_put_batch_in_parallel(batch) => {
                    match apply_put_values_parallel(*seq, batch.clone(), shards) {
                        Ok(delta) => {
                            apply_metrics_delta(&mut metrics.write().expect("lock"), *seq, delta);
                            broadcast_replication(subscribers, metrics, *seq, payload);
                            results.push(Ok(*seq));
                        }
                        Err(err) => {
                            metrics.write().expect("lock").commit_failures += 1;
                            results.push(Err(err));
                        }
                    }
                }
                _ => {
                    let mut shard_guards = lock_event_shards_for(shards, event);
                    if !can_append_before_lock(event) {
                        if let Err(err) = validate_event_in_locked_shards(event, &mut shard_guards) {
                            metrics.write().expect("lock").commit_failures += 1;
                            results.push(Err(err));
                            continue;
                        }
                    }
                    match apply_event_in_locked_shards(*seq, event.clone(), &mut shard_guards) {
                        Ok(delta) => {
                            apply_metrics_delta(&mut metrics.write().expect("lock"), *seq, delta);
                            broadcast_replication(subscribers, metrics, *seq, payload);
                            results.push(Ok(*seq));
                        }
                        Err(err) => {
                            metrics.write().expect("lock").commit_failures += 1;
                            results.push(Err(err));
                        }
                    }
                }
            }
        }
        update_latency(metrics, started.elapsed().as_micros() as u64);
        results
    };

    if let Some(last_seq) = seqs.last().copied() {
        let _ = maybe_checkpoint_after_commit_shared(
            wal,
            shards,
            next_seq,
            metrics,
            commit_barrier,
            config,
            last_seq,
        );
    }
    results
}

fn clone_commit_result(result: &Result<u64, EngineError>) -> Result<u64, EngineError> {
    match result {
        Ok(seq) => Ok(*seq),
        Err(err) => Err(EngineError::Io(std::io::Error::new(
            std::io::ErrorKind::Other,
            err.to_string(),
        ))),
    }
}

fn commit_event_shared(
    wal: &Arc<Mutex<Wal>>,
    shards: &Arc<Vec<RwLock<ShardState>>>,
    next_seq: &Arc<AtomicU64>,
    metrics: &Arc<RwLock<Metrics>>,
    subscribers: &Arc<RwLock<Vec<mpsc::SyncSender<ReplicationRecord>>>>,
    commit_barrier: &Arc<RwLock<()>>,
    config: &EngineConfig,
    event: Event,
) -> Result<u64, EngineError> {
    let started = Instant::now();
    let seq = next_seq.fetch_add(1, Ordering::SeqCst) + 1;
    let payload = encode_event(&event);
    if let Err(err) = validate_event_static(&event) {
        next_seq.fetch_sub(1, Ordering::SeqCst);
        metrics.write().expect("lock").commit_failures += 1;
        return Err(err);
    }
    {
        let _barrier = commit_barrier.read().expect("lock");
        let append_before_lock = can_append_before_lock(&event);
        if append_before_lock {
            if let Err(err) = wal.lock().expect("wal").append(&WalRecord {
                seq,
                payload: payload.clone(),
            }) {
                next_seq.fetch_sub(1, Ordering::SeqCst);
                metrics.write().expect("lock").commit_failures += 1;
                return Err(err.into());
            }
        }
        let mut shard_guards = lock_event_shards_for(shards, &event);
        if !append_before_lock {
            if let Err(err) = validate_event_in_locked_shards(&event, &mut shard_guards) {
                next_seq.fetch_sub(1, Ordering::SeqCst);
                metrics.write().expect("lock").commit_failures += 1;
                return Err(err);
            }
            if let Err(err) = wal.lock().expect("wal").append(&WalRecord {
                seq,
                payload: payload.clone(),
            }) {
                next_seq.fetch_sub(1, Ordering::SeqCst);
                metrics.write().expect("lock").commit_failures += 1;
                return Err(err.into());
            }
        }
        let delta = match apply_event_in_locked_shards(seq, event, &mut shard_guards) {
            Ok(delta) => delta,
            Err(err) => {
                metrics.write().expect("lock").commit_failures += 1;
                return Err(err);
            }
        };
        apply_metrics_delta(&mut metrics.write().expect("lock"), seq, delta);
    }
    update_latency(metrics, started.elapsed().as_micros() as u64);
    broadcast_replication(subscribers, metrics, seq, payload);
    maybe_checkpoint_after_commit_shared(wal, shards, next_seq, metrics, commit_barrier, config, seq)?;
    Ok(seq)
}

fn lock_event_shards_for<'a>(
    shards: &'a Arc<Vec<RwLock<ShardState>>>,
    event: &Event,
) -> Vec<(usize, RwLockWriteGuard<'a, ShardState>)> {
    let mut ids = shard_ids_for_event(event, shards.len());
    ids.sort_unstable();
    ids.dedup();
    ids.into_iter()
        .map(|id| (id, shards[id].write().expect("lock")))
        .collect()
}

fn maybe_checkpoint_after_commit_shared(
    wal: &Arc<Mutex<Wal>>,
    shards: &Arc<Vec<RwLock<ShardState>>>,
    next_seq: &Arc<AtomicU64>,
    metrics: &Arc<RwLock<Metrics>>,
    commit_barrier: &Arc<RwLock<()>>,
    config: &EngineConfig,
    seq: u64,
) -> Result<(), EngineError> {
    if config.checkpoint_every == 0 || seq % config.checkpoint_every != 0 {
        return Ok(());
    }
    let _barrier = commit_barrier.write().expect("lock");
    let current_seq = next_seq.load(Ordering::SeqCst);
    let state = aggregate_state_from_shards(current_seq, shards);
    write_checkpoint_for_config(
        config,
        checkpoint_path(config),
        Checkpoint {
            seq: current_seq,
            payload: encode_checkpoint_state(&state)?,
        },
    )?;
    if config.truncate_wal_on_checkpoint {
        wal.lock().expect("wal").reset()?;
    }
    let mut metrics = metrics.write().expect("lock");
    metrics.checkpoints += 1;
    if config.metadata_catalog_enabled && upsert_catalog(catalog_path(config), current_seq)? {
        metrics.metadata_catalog_updates += 1;
        metrics.metadata_catalog_seq = current_seq;
    }
    Ok(())
}

fn can_coalesce_put_batch(batch: &[PutValue]) -> bool {
    batch.iter().all(|put| put.expected_seq.is_none())
}

fn can_apply_put_batch_in_parallel(batch: &[PutValue]) -> bool {
    batch.iter().all(|put| put.expected_seq.is_none())
}

fn apply_put_values_parallel(
    seq: u64,
    batch: Vec<PutValue>,
    shards: &Arc<Vec<RwLock<ShardState>>>,
) -> Result<MetricsDelta, EngineError> {
    let mut shard_batches: Vec<Vec<PutValue>> = vec![Vec::new(); shards.len()];
    for put in batch {
        let shard_id = shard_index(&put.key, shards.len());
        shard_batches[shard_id].push(put);
    }

    shard_batches
        .into_par_iter()
        .enumerate()
        .try_fold(MetricsDelta::default, |mut delta, (shard_id, puts)| {
            if puts.is_empty() {
                return Ok(delta);
            }
            let mut shard = shards[shard_id].write().expect("lock");
            shard.entries.reserve(puts.len());
            for put in puts {
                let PutValue {
                    key,
                    value,
                    content_type,
                    cache_control,
                    tags,
                    ttl_ms,
                    expected_seq: _,
                    created_at_ms,
                    flags,
                    user_data,
                } = put;
                let value_len = value.len() as i64;
                let expires_at_ms = ttl_ms.map(|ttl| created_at_ms.saturating_add(ttl));
                let etag = etag_for(&key, &value, seq);
                let entry = ValueEntry {
                    key: key.clone(),
                    value,
                    content_type,
                    cache_control,
                    tags,
                    expires_at_ms,
                    flags: flags & !FLAG_TOMBSTONE,
                    user_data,
                    version_seq: seq,
                    committed_at_ms: created_at_ms,
                    tombstone: false,
                    etag,
                };
                let previous = shard.entries.insert(key.clone(), entry);
                adjust_delta_for_replaced_entry(&mut delta, previous.as_ref());
                delta.live_key_delta += 1;
                delta.total_value_bytes_delta += value_len;
                delta.writes += 1;
                delta.total_versions += 1;
                if let Some(previous) = previous.as_ref() {
                    shard
                        .history_by_key
                        .entry(key)
                        .or_default()
                        .push(version_from_entry(previous));
                }
            }
            Ok(delta)
        })
        .try_reduce(MetricsDelta::default, |left, right| Ok(merge_metrics_delta(left, right)))
}

fn merge_metrics_delta(left: MetricsDelta, right: MetricsDelta) -> MetricsDelta {
    MetricsDelta {
        writes: left.writes.saturating_add(right.writes),
        deletes: left.deletes.saturating_add(right.deletes),
        total_versions: left.total_versions.saturating_add(right.total_versions),
        live_key_delta: left.live_key_delta.saturating_add(right.live_key_delta),
        tombstone_delta: left.tombstone_delta.saturating_add(right.tombstone_delta),
        total_value_bytes_delta: left
            .total_value_bytes_delta
            .saturating_add(right.total_value_bytes_delta),
    }
}

fn commit_event(
    config: &EngineConfig,
    wal: &mut Wal,
    state: &Arc<RwLock<State>>,
    metrics: &Arc<RwLock<Metrics>>,
    subscribers: &Arc<RwLock<Vec<mpsc::SyncSender<ReplicationRecord>>>>,
    event: Event,
) -> Result<u64, EngineError> {
    let mut state = state.write().expect("lock");
    let seq = state.seq + 1;
    let payload = encode_event(&event);
    wal.append(&WalRecord {
        seq,
        payload: payload.clone(),
    })?;
    let delta = apply_event(&mut state, seq, event)?;
    maybe_checkpoint(config, wal, &state, metrics, seq)?;
    broadcast_replication(subscribers, metrics, seq, payload);
    apply_metrics_delta(&mut metrics.write().expect("lock"), seq, delta);
    Ok(seq)
}

fn apply_replication_record(
    config: &EngineConfig,
    wal: &mut Wal,
    state: &Arc<RwLock<State>>,
    metrics: &Arc<RwLock<Metrics>>,
    subscribers: &Arc<RwLock<Vec<mpsc::SyncSender<ReplicationRecord>>>>,
    record: ReplicationRecord,
) -> Result<u64, EngineError> {
    let mut state = state.write().expect("lock");
    let expected = state.seq + 1;
    if record.seq != expected {
        return Err(EngineError::ReplicationSeqMismatch {
            expected,
            got: record.seq,
        });
    }
    wal.append(&WalRecord {
        seq: record.seq,
        payload: record.payload.clone(),
    })?;
    let event = decode_event(&record.payload)?;
    let delta = apply_event(&mut state, record.seq, event)?;
    maybe_checkpoint(config, wal, &state, metrics, record.seq)?;
    broadcast_replication(subscribers, metrics, record.seq, record.payload);
    {
        let mut metrics = metrics.write().expect("lock");
        metrics.replicated_commits += 1;
        metrics.replica_commit_index = record.seq;
        metrics.replica_applied_seq = record.seq;
        apply_metrics_delta(&mut metrics, record.seq, delta);
    }
    Ok(record.seq)
}

fn install_snapshot(
    config: &EngineConfig,
    wal: &mut Wal,
    state: &Arc<RwLock<State>>,
    metrics: &Arc<RwLock<Metrics>>,
    snapshot: ReplicationSnapshot,
) -> Result<u64, EngineError> {
    let snapshot: Snapshot = serde_json::from_slice(&snapshot.payload)?;
    let mut state = state.write().expect("lock");
    state.seq = snapshot.seq;
    state.entries = snapshot
        .entries
        .into_iter()
        .map(|entry| (entry.key.clone(), entry))
        .collect();
    state.history_by_key.clear();
    for version in snapshot.versions {
        state
            .history_by_key
            .entry(version.key.clone())
            .or_default()
            .push(version);
    }
    write_checkpoint_for_config(
        config,
        checkpoint_path(config),
        Checkpoint {
            seq: state.seq,
            payload: encode_checkpoint_state(&state)?,
        },
    )?;
    wal.reset()?;
    refresh_metrics(&mut metrics.write().expect("lock"), &state, state.seq);
    Ok(state.seq)
}

fn compact_state(
    config: &EngineConfig,
    wal: &mut Wal,
    state: &Arc<RwLock<State>>,
    metrics: &Arc<RwLock<Metrics>>,
) -> Result<u64, EngineError> {
    let mut state = state.write().expect("lock");
    prune_versions(&mut state);
    write_checkpoint_for_config(
        config,
        checkpoint_path(config),
        Checkpoint {
            seq: state.seq,
            payload: encode_checkpoint_state(&state)?,
        },
    )?;
    if config.truncate_wal_on_checkpoint {
        wal.reset()?;
    }
    if config.metadata_catalog_enabled && upsert_catalog(catalog_path(config), state.seq)? {
        let mut metrics = metrics.write().expect("lock");
        metrics.metadata_catalog_updates += 1;
        metrics.metadata_catalog_seq = state.seq;
    }
    {
        let mut metrics = metrics.write().expect("lock");
        metrics.checkpoints += 1;
        refresh_metrics(&mut metrics, &state, state.seq);
    }
    Ok(state.seq)
}

fn maybe_checkpoint(
    config: &EngineConfig,
    wal: &mut Wal,
    state: &State,
    metrics: &Arc<RwLock<Metrics>>,
    seq: u64,
) -> Result<(), EngineError> {
    if config.checkpoint_every == 0 || seq % config.checkpoint_every != 0 {
        return Ok(());
    }
    write_checkpoint_for_config(
        config,
        checkpoint_path(config),
        Checkpoint {
            seq,
            payload: encode_checkpoint_state(state)?,
        },
    )?;
    if config.truncate_wal_on_checkpoint {
        wal.reset()?;
    }
    let mut metrics = metrics.write().expect("lock");
    metrics.checkpoints += 1;
    if config.metadata_catalog_enabled && upsert_catalog(catalog_path(config), seq)? {
        metrics.metadata_catalog_updates += 1;
        metrics.metadata_catalog_seq = seq;
    }
    Ok(())
}

fn recover_from_wal(state: &mut State, records: Vec<WalRecord>) -> Result<u64, EngineError> {
    let mut applied = 0u64;
    for record in records {
        if record.seq <= state.seq {
            continue;
        }
        let event = decode_event(&record.payload)?;
        apply_event(state, record.seq, event)?;
        applied += 1;
    }
    Ok(applied)
}

fn apply_event(state: &mut State, seq: u64, event: Event) -> Result<MetricsDelta, EngineError> {
    let mut delta = MetricsDelta::default();
    match event {
        Event::PutValues(batch) => {
            for put in batch {
                validate_put(&put).map_err(ApplyError::from)?;
                if let Some(expected) = put.expected_seq {
                    let actual = state.entries.get(&put.key).map(|entry| entry.version_seq);
                    if actual != Some(expected) {
                        return Err(ApplyError::CasMismatch {
                            key: put.key,
                            expected,
                            actual,
                        }
                        .into());
                    }
                }
                let PutValue {
                    key,
                    value,
                    content_type,
                    cache_control,
                    tags,
                    ttl_ms,
                    expected_seq: _,
                    created_at_ms,
                    flags,
                    user_data,
                } = put;
                let value_len = value.len() as i64;
                let expires_at_ms = ttl_ms.map(|ttl| created_at_ms.saturating_add(ttl));
                let etag = etag_for(&key, &value, seq);
                let entry = ValueEntry {
                    key: key.clone(),
                    value,
                    content_type,
                    cache_control,
                    tags,
                    expires_at_ms,
                    flags: flags & !FLAG_TOMBSTONE,
                    user_data,
                    version_seq: seq,
                    committed_at_ms: created_at_ms,
                    tombstone: false,
                    etag,
                };
                let previous = state.entries.insert(key.clone(), entry);
                adjust_delta_for_replaced_entry(&mut delta, previous.as_ref());
                delta.live_key_delta += 1;
                delta.total_value_bytes_delta += value_len;
                delta.writes += 1;
                delta.total_versions += 1;
                if let Some(previous) = previous.as_ref() {
                    state
                        .history_by_key
                        .entry(key)
                        .or_default()
                        .push(version_from_entry(previous));
                }
            }
        }
        Event::DeleteValues(batch) => {
            for delete in batch {
                validate_delete(&delete).map_err(ApplyError::from)?;
                let current = state.entries.remove(&delete.key);
                if current.is_none() {
                    return Err(ApplyError::KeyMissing(delete.key).into());
                }
                if let Some(expected) = delete.expected_seq {
                    let actual = current.as_ref().map(|entry| entry.version_seq);
                    if actual != Some(expected) {
                        return Err(ApplyError::CasMismatch {
                            key: delete.key,
                            expected,
                            actual,
                        }
                        .into());
                    }
                }
                let etag = etag_for(&delete.key, &[], seq);
                let tombstone = ValueEntry {
                    key: delete.key.clone(),
                    value: Bytes::new(),
                    content_type: None,
                    cache_control: None,
                    tags: Vec::new(),
                    expires_at_ms: None,
                    flags: FLAG_TOMBSTONE,
                    user_data: delete.user_data,
                    version_seq: seq,
                    committed_at_ms: delete.deleted_at_ms,
                    tombstone: true,
                    etag: etag.clone(),
                };
                adjust_delta_for_replaced_entry(&mut delta, current.as_ref());
                delta.tombstone_delta += 1;
                delta.deletes += 1;
                delta.total_versions += 1;
                if let Some(current) = current.as_ref() {
                    state
                        .history_by_key
                        .entry(delete.key.clone())
                        .or_default()
                        .push(version_from_entry(current));
                }
                state.entries.insert(delete.key.clone(), tombstone);
            }
        }
    }
    state.seq = seq;
    Ok(delta)
}

fn refresh_metrics(metrics: &mut Metrics, state: &State, seq: u64) {
    let now = now_unix_ms();
    metrics.last_seq = seq;
    metrics.live_keys = state
        .entries
        .values()
        .filter(|entry| !entry.tombstone && !is_expired(entry, now))
        .count() as u64;
    metrics.expired_keys = state
        .entries
        .values()
        .filter(|entry| !entry.tombstone && is_expired(entry, now))
        .count() as u64;
    metrics.tombstones = state.entries.values().filter(|entry| entry.tombstone).count() as u64;
    metrics.total_versions =
        (state.entries.len() + state.history_by_key.values().map(Vec::len).sum::<usize>()) as u64;
    metrics.total_value_bytes = state
        .entries
        .values()
        .filter(|entry| !entry.tombstone && !is_expired(entry, now))
        .map(|entry| entry.value.len() as u64)
        .sum();
    metrics.writes = state
        .entries
        .values()
        .filter(|entry| !entry.tombstone)
        .count() as u64
        + state
            .history_by_key
            .values()
            .flat_map(|versions| versions.iter())
            .filter(|version| !version.tombstone)
            .count() as u64;
    metrics.deletes = state
        .entries
        .values()
        .filter(|entry| entry.tombstone)
        .count() as u64
        + state
            .history_by_key
            .values()
            .flat_map(|versions| versions.iter())
            .filter(|version| version.tombstone)
            .count() as u64;
}

fn apply_metrics_delta(metrics: &mut Metrics, seq: u64, delta: MetricsDelta) {
    metrics.last_seq = seq;
    metrics.writes = metrics.writes.saturating_add(delta.writes);
    metrics.deletes = metrics.deletes.saturating_add(delta.deletes);
    metrics.total_versions = metrics.total_versions.saturating_add(delta.total_versions);
    metrics.live_keys = apply_signed_delta(metrics.live_keys, delta.live_key_delta);
    metrics.tombstones = apply_signed_delta(metrics.tombstones, delta.tombstone_delta);
    metrics.total_value_bytes = apply_signed_delta(metrics.total_value_bytes, delta.total_value_bytes_delta);
}

fn adjust_delta_for_replaced_entry(delta: &mut MetricsDelta, previous: Option<&ValueEntry>) {
    let Some(previous) = previous else {
        return;
    };
    if previous.tombstone {
        delta.tombstone_delta -= 1;
    } else if !is_expired(previous, now_unix_ms()) {
        delta.live_key_delta -= 1;
        delta.total_value_bytes_delta -= previous.value.len() as i64;
    }
}

fn version_from_entry(entry: &ValueEntry) -> ValueVersion {
    ValueVersion {
        key: entry.key.clone(),
        value: entry.value.clone(),
        version_seq: entry.version_seq,
        committed_at_ms: entry.committed_at_ms,
        tombstone: entry.tombstone,
        content_type: entry.content_type.clone(),
        cache_control: entry.cache_control.clone(),
        tags: entry.tags.clone(),
        expires_at_ms: entry.expires_at_ms,
        flags: entry.flags,
        user_data: entry.user_data,
        etag: entry.etag.clone(),
    }
}

fn apply_signed_delta(current: u64, delta: i64) -> u64 {
    if delta >= 0 {
        current.saturating_add(delta as u64)
    } else {
        current.saturating_sub((-delta) as u64)
    }
}

fn update_latency(metrics: &Arc<RwLock<Metrics>>, elapsed_us: u64) {
    let mut metrics = metrics.write().expect("lock");
    metrics.last_commit_us = elapsed_us;
    metrics.total_commit_us += elapsed_us as u128;
    metrics.p50_commit_us = elapsed_us;
    metrics.p95_commit_us = elapsed_us;
    metrics.p99_commit_us = elapsed_us;
    metrics.p999_commit_us = elapsed_us;
}

fn broadcast_replication(
    subscribers: &Arc<RwLock<Vec<mpsc::SyncSender<ReplicationRecord>>>>,
    metrics: &Arc<RwLock<Metrics>>,
    seq: u64,
    payload: Vec<u8>,
) {
    let mut dropped = 0u64;
    let mut backpressure = 0u64;
    let mut subscribers = subscribers.write().expect("lock");
    subscribers.retain(|subscriber| match subscriber.try_send(ReplicationRecord {
        seq,
        payload: payload.clone(),
    }) {
        Ok(()) => true,
        Err(TrySendError::Full(_)) => {
            backpressure += 1;
            true
        }
        Err(TrySendError::Disconnected(_)) => {
            dropped += 1;
            false
        }
    });
    let mut metrics = metrics.write().expect("lock");
    metrics.replication_backpressure_events += backpressure;
    metrics.replication_dropped_subscribers += dropped;
}

fn prune_versions(state: &mut State) {
    let now = now_unix_ms();
    for (key, versions) in &mut state.history_by_key {
        versions.sort_by_key(|version| version.version_seq);
        let latest_seq = state.entries.get(key).map(|entry| entry.version_seq);
        versions.retain(|version| {
            let expired = version.expires_at_ms.map(|ts| ts <= now).unwrap_or(false);
            latest_seq != Some(version.version_seq) && (!version.tombstone && !expired)
        });
    }
    state.history_by_key.retain(|_, versions| !versions.is_empty());
}

fn is_expired(entry: &ValueEntry, now_ms: u64) -> bool {
    entry.expires_at_ms.map(|expires_at| expires_at <= now_ms).unwrap_or(false)
}

fn wal_options(config: &EngineConfig) -> WalOptions {
    WalOptions {
        segment_max_bytes: config.wal_segment_max_bytes,
        retain_segments: config.wal_retain_segments,
        page_cache_segments: config.wal_page_cache_segments,
        read_buffer_bytes: config.wal_read_buffer_bytes,
    }
}

fn wal_path(config: &EngineConfig) -> PathBuf {
    config.dir.join("kv.wal")
}

fn checkpoint_path(config: &EngineConfig) -> PathBuf {
    config.dir.join("kv.checkpoint")
}

fn catalog_path(config: &EngineConfig) -> PathBuf {
    config.dir.join("kv.catalog.json")
}

fn read_checkpoint_for_config(
    config: &EngineConfig,
    path: impl AsRef<Path>,
) -> Result<Option<Checkpoint>, EngineError> {
    match resolve_encryption(config)? {
        Some(encryption) => Ok(read_checkpoint_encrypted(path, &encryption)?),
        None => Ok(read_checkpoint(path)?),
    }
}

fn write_checkpoint_for_config(
    config: &EngineConfig,
    path: impl AsRef<Path>,
    checkpoint: Checkpoint,
) -> Result<(), EngineError> {
    match resolve_encryption(config)? {
        Some(encryption) => Ok(write_checkpoint_encrypted(path, &checkpoint, &encryption)?),
        None => Ok(write_checkpoint(path, &checkpoint)?),
    }
}

fn resolve_encryption(config: &EngineConfig) -> Result<Option<AtRestEncryption>, EngineError> {
    let Some(key_env) = &config.at_rest_key_env else {
        return Ok(None);
    };
    let key = std::env::var(key_env)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::NotFound, err.to_string()))?
        .into_bytes();
    Ok(Some(AtRestEncryption {
        key_id: config
            .at_rest_key_id
            .clone()
            .unwrap_or_else(|| "default".to_string()),
        key,
    }))
}

fn upsert_catalog(path: PathBuf, seq: u64) -> Result<bool, EngineError> {
    let existing = read_catalog(&path)?;
    if existing.as_ref().map(|catalog| catalog.checkpoint_seq) == Some(seq) {
        return Ok(false);
    }
    let now = now_unix_ms();
    write_catalog(
        path,
        &MetadataCatalog {
            format_version: STORAGE_FORMAT_V2,
            storage_version: STORAGE_VERSION,
            created_at_unix_ms: existing
                .as_ref()
                .map(|catalog| catalog.created_at_unix_ms)
                .unwrap_or(now),
            updated_at_unix_ms: now,
            checkpoint_seq: seq,
            migration_from_version: None,
        },
    )?;
    Ok(true)
}

fn persisted_state_from_state(state: &State) -> PersistedState {
    let mut entries: Vec<_> = state.entries.values().cloned().collect();
    entries.sort_by(|a, b| a.key.cmp(&b.key));
    let mut versions: Vec<_> = state
        .history_by_key
        .values()
        .flat_map(|versions| versions.iter().cloned())
        .collect();
    versions.extend(state.entries.values().map(version_from_entry));
    versions.sort_by(|a, b| a.key.cmp(&b.key).then(a.version_seq.cmp(&b.version_seq)));
    PersistedState {
        seq: state.seq,
        entries,
        versions,
    }
}

fn encode_checkpoint_state(state: &State) -> Result<Vec<u8>, EngineError> {
    Ok(bincode::serialize(&checkpoint_state_from_state(state))?)
}

fn shards_and_metrics_from_checkpoint_payload(
    bytes: &[u8],
) -> Result<(Vec<RwLock<ShardState>>, Metrics), EngineError> {
    let persisted: PersistedCheckpointState = bincode::deserialize(bytes)?;
    let seq = persisted.seq;
    let now = now_unix_ms();
    let mut metrics = Metrics {
        ..Metrics::default()
    };
    metrics.last_seq = seq;

    let shards = persisted
        .shards
        .into_iter()
        .map(|persisted_shard| {
            let mut shard = ShardState::default();
            for entry in persisted_shard.entries {
                if entry.tombstone {
                    metrics.tombstones += 1;
                    metrics.deletes += 1;
                } else if is_expired(&entry, now) {
                    metrics.expired_keys += 1;
                    metrics.writes += 1;
                } else {
                    metrics.live_keys += 1;
                    metrics.total_value_bytes += entry.value.len() as u64;
                    metrics.writes += 1;
                }
                metrics.total_versions += 1;
                shard.entries.insert(entry.key.clone(), entry);
            }
            for (key, versions) in persisted_shard.history_by_key {
                for version in &versions {
                    metrics.total_versions += 1;
                    if version.tombstone {
                        metrics.deletes += 1;
                    } else {
                        metrics.writes += 1;
                    }
                }
                shard.history_by_key.insert(key, versions);
            }
            RwLock::new(shard)
        })
        .collect();

    Ok((shards, metrics))
}

fn metrics_from_state(state: &State, seq: u64) -> Metrics {
    let mut metrics = Metrics::default();
    refresh_metrics(&mut metrics, state, seq);
    metrics
}

fn checkpoint_state_from_state(state: &State) -> PersistedCheckpointState {
    let total = shard_count();
    let mut shards = vec![PersistedCheckpointShard::default(); total];
    for entry in state.entries.values().cloned() {
        let shard_id = shard_index(&entry.key, total);
        shards[shard_id].entries.push(entry);
    }
    for (key, versions) in &state.history_by_key {
        let shard_id = shard_index(key, total);
        shards[shard_id]
            .history_by_key
            .push((key.clone(), versions.clone()));
    }
    for shard in &mut shards {
        shard.entries.sort_by(|a, b| a.key.cmp(&b.key));
        shard.history_by_key.sort_by(|a, b| a.0.cmp(&b.0));
    }
    PersistedCheckpointState { seq: state.seq, shards }
}

fn state_from_persisted(persisted: PersistedState) -> State {
    let entries: HashMap<KeyRef, ValueEntry> = persisted
        .entries
        .into_iter()
        .map(|entry| (entry.key.clone(), entry))
        .collect();
    let mut history_by_key: HashMap<KeyRef, Vec<ValueVersion>> = HashMap::new();
    for version in persisted.versions {
        match entries.get(&version.key) {
            Some(entry) if entry.version_seq == version.version_seq => {}
            _ => history_by_key.entry(version.key.clone()).or_default().push(version),
        }
    }
    State {
        seq: persisted.seq,
        entries,
        history_by_key,
    }
}

const EVENT_PUT_VALUES: u8 = 1;
const EVENT_DELETE_VALUES: u8 = 2;
const PUT_BATCH_SHARED_NAMESPACE: u8 = 1 << 0;
const PUT_BATCH_SHARED_CONTENT_TYPE: u8 = 1 << 1;
const PUT_BATCH_SHARED_CACHE_CONTROL: u8 = 1 << 2;
const PUT_ITEM_HAS_TAGS: u8 = 1 << 0;
const PUT_ITEM_HAS_TTL: u8 = 1 << 1;
const PUT_ITEM_HAS_EXPECTED_SEQ: u8 = 1 << 2;
const PUT_ITEM_HAS_FLAGS: u8 = 1 << 3;
const PUT_ITEM_HAS_USER_DATA: u8 = 1 << 4;
const DELETE_BATCH_SHARED_NAMESPACE: u8 = 1 << 0;
const DELETE_ITEM_HAS_EXPECTED_SEQ: u8 = 1 << 0;
const DELETE_ITEM_HAS_USER_DATA: u8 = 1 << 1;

fn encode_event(event: &Event) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    match event {
        Event::PutValues(batch) => {
            out.push(EVENT_PUT_VALUES);
            push_u32(&mut out, batch.len() as u32);
            let shared_namespace = shared_namespace_for_put_batch(batch);
            let shared_content_type = shared_opt_string_for_put_batch(batch, |put| put.content_type.as_deref());
            let shared_cache_control =
                shared_opt_string_for_put_batch(batch, |put| put.cache_control.as_deref());
            let mut batch_flags = 0u8;
            if shared_namespace.is_some() {
                batch_flags |= PUT_BATCH_SHARED_NAMESPACE;
            }
            if shared_content_type.is_some() {
                batch_flags |= PUT_BATCH_SHARED_CONTENT_TYPE;
            }
            if shared_cache_control.is_some() {
                batch_flags |= PUT_BATCH_SHARED_CACHE_CONTROL;
            }
            out.push(batch_flags);
            if let Some(namespace) = shared_namespace.as_deref() {
                encode_string(&mut out, namespace);
            }
            if let Some(content_type) = shared_content_type {
                encode_opt_string(&mut out, content_type);
            }
            if let Some(cache_control) = shared_cache_control {
                encode_opt_string(&mut out, cache_control);
            }
            for put in batch {
                let mut item_flags = 0u8;
                if !put.tags.is_empty() {
                    item_flags |= PUT_ITEM_HAS_TAGS;
                }
                if put.ttl_ms.is_some() {
                    item_flags |= PUT_ITEM_HAS_TTL;
                }
                if put.expected_seq.is_some() {
                    item_flags |= PUT_ITEM_HAS_EXPECTED_SEQ;
                }
                if put.flags != 0 {
                    item_flags |= PUT_ITEM_HAS_FLAGS;
                }
                if put.user_data != [0; 32] {
                    item_flags |= PUT_ITEM_HAS_USER_DATA;
                }
                out.push(item_flags);
                if shared_namespace.is_some() {
                    encode_string(&mut out, &put.key.key);
                } else {
                    encode_key_ref(&mut out, &put.key);
                }
                encode_bytes(&mut out, &put.value);
                if shared_content_type.is_none() {
                    encode_opt_string(&mut out, put.content_type.as_deref());
                }
                if shared_cache_control.is_none() {
                    encode_opt_string(&mut out, put.cache_control.as_deref());
                }
                if item_flags & PUT_ITEM_HAS_TAGS != 0 {
                    push_u32(&mut out, put.tags.len() as u32);
                    for tag in &put.tags {
                        encode_string(&mut out, tag);
                    }
                }
                if let Some(ttl_ms) = put.ttl_ms {
                    push_u64(&mut out, ttl_ms);
                }
                if let Some(expected_seq) = put.expected_seq {
                    push_u64(&mut out, expected_seq);
                }
                push_u64(&mut out, put.created_at_ms);
                if item_flags & PUT_ITEM_HAS_FLAGS != 0 {
                    push_u32(&mut out, put.flags);
                }
                if item_flags & PUT_ITEM_HAS_USER_DATA != 0 {
                    out.extend_from_slice(&put.user_data);
                }
            }
        }
        Event::DeleteValues(batch) => {
            out.push(EVENT_DELETE_VALUES);
            push_u32(&mut out, batch.len() as u32);
            let shared_namespace = shared_namespace_for_delete_batch(batch);
            let mut batch_flags = 0u8;
            if shared_namespace.is_some() {
                batch_flags |= DELETE_BATCH_SHARED_NAMESPACE;
            }
            out.push(batch_flags);
            if let Some(namespace) = shared_namespace.as_deref() {
                encode_string(&mut out, namespace);
            }
            for delete in batch {
                let mut item_flags = 0u8;
                if delete.expected_seq.is_some() {
                    item_flags |= DELETE_ITEM_HAS_EXPECTED_SEQ;
                }
                if delete.user_data != [0; 32] {
                    item_flags |= DELETE_ITEM_HAS_USER_DATA;
                }
                out.push(item_flags);
                if shared_namespace.is_some() {
                    encode_string(&mut out, &delete.key.key);
                } else {
                    encode_key_ref(&mut out, &delete.key);
                }
                if let Some(expected_seq) = delete.expected_seq {
                    push_u64(&mut out, expected_seq);
                }
                push_u64(&mut out, delete.deleted_at_ms);
                if item_flags & DELETE_ITEM_HAS_USER_DATA != 0 {
                    out.extend_from_slice(&delete.user_data);
                }
            }
        }
    }
    out
}

fn decode_event(bytes: &[u8]) -> Result<Event, EngineError> {
    let Some((&kind, mut rest)) = bytes.split_first() else {
        return Err(EngineError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "empty wal event payload",
        )));
    };
    let count = take_u32(&mut rest)? as usize;
    match kind {
        EVENT_PUT_VALUES => {
            let batch_flags = take_byte(&mut rest)?;
            let shared_namespace = if batch_flags & PUT_BATCH_SHARED_NAMESPACE != 0 {
                Some(take_string(&mut rest)?)
            } else {
                None
            };
            let shared_content_type = if batch_flags & PUT_BATCH_SHARED_CONTENT_TYPE != 0 {
                Some(decode_opt_string(&mut rest)?)
            } else {
                None
            };
            let shared_cache_control = if batch_flags & PUT_BATCH_SHARED_CACHE_CONTROL != 0 {
                Some(decode_opt_string(&mut rest)?)
            } else {
                None
            };
            let mut batch = Vec::with_capacity(count);
            for _ in 0..count {
                let item_flags = take_byte(&mut rest)?;
                let key = if let Some(namespace) = shared_namespace.as_ref() {
                    KeyRef {
                        namespace: namespace.clone(),
                        key: take_string(&mut rest)?,
                    }
                } else {
                    decode_key_ref(&mut rest)?
                };
                let value = Bytes::copy_from_slice(take_bytes(&mut rest)?);
                let content_type = match &shared_content_type {
                    Some(value) => value.clone(),
                    None => decode_opt_string(&mut rest)?,
                };
                let cache_control = match &shared_cache_control {
                    Some(value) => value.clone(),
                    None => decode_opt_string(&mut rest)?,
                };
                let tags = if item_flags & PUT_ITEM_HAS_TAGS != 0 {
                    let tags_len = take_u32(&mut rest)? as usize;
                    let mut tags = Vec::with_capacity(tags_len);
                    for _ in 0..tags_len {
                        tags.push(take_string(&mut rest)?);
                    }
                    tags
                } else {
                    Vec::new()
                };
                let ttl_ms = if item_flags & PUT_ITEM_HAS_TTL != 0 {
                    Some(take_u64(&mut rest)?)
                } else {
                    None
                };
                let expected_seq = if item_flags & PUT_ITEM_HAS_EXPECTED_SEQ != 0 {
                    Some(take_u64(&mut rest)?)
                } else {
                    None
                };
                let created_at_ms = take_u64(&mut rest)?;
                let flags = if item_flags & PUT_ITEM_HAS_FLAGS != 0 {
                    take_u32(&mut rest)?
                } else {
                    0
                };
                let user_data = if item_flags & PUT_ITEM_HAS_USER_DATA != 0 {
                    take_fixed::<32>(&mut rest)?
                } else {
                    [0; 32]
                };
                batch.push(PutValue {
                    key,
                    value,
                    content_type,
                    cache_control,
                    tags,
                    ttl_ms,
                    expected_seq,
                    created_at_ms,
                    flags,
                    user_data,
                });
            }
            Ok(Event::PutValues(batch))
        }
        EVENT_DELETE_VALUES => {
            let batch_flags = take_byte(&mut rest)?;
            let shared_namespace = if batch_flags & DELETE_BATCH_SHARED_NAMESPACE != 0 {
                Some(take_string(&mut rest)?)
            } else {
                None
            };
            let mut batch = Vec::with_capacity(count);
            for _ in 0..count {
                let item_flags = take_byte(&mut rest)?;
                let key = if let Some(namespace) = shared_namespace.as_ref() {
                    KeyRef {
                        namespace: namespace.clone(),
                        key: take_string(&mut rest)?,
                    }
                } else {
                    decode_key_ref(&mut rest)?
                };
                let expected_seq = if item_flags & DELETE_ITEM_HAS_EXPECTED_SEQ != 0 {
                    Some(take_u64(&mut rest)?)
                } else {
                    None
                };
                let deleted_at_ms = take_u64(&mut rest)?;
                let user_data = if item_flags & DELETE_ITEM_HAS_USER_DATA != 0 {
                    take_fixed::<32>(&mut rest)?
                } else {
                    [0; 32]
                };
                batch.push(DeleteValue {
                    key,
                    expected_seq,
                    deleted_at_ms,
                    user_data,
                });
            }
            Ok(Event::DeleteValues(batch))
        }
        _ => Err(EngineError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unsupported wal event kind {kind}"),
        ))),
    }
}

fn shared_namespace_for_put_batch(batch: &[PutValue]) -> Option<String> {
    let namespace = batch.first()?.key.namespace.as_str();
    batch.iter()
        .all(|put| put.key.namespace == namespace)
        .then(|| namespace.to_string())
}

fn shared_namespace_for_delete_batch(batch: &[DeleteValue]) -> Option<String> {
    let namespace = batch.first()?.key.namespace.as_str();
    batch.iter()
        .all(|delete| delete.key.namespace == namespace)
        .then(|| namespace.to_string())
}

fn shared_opt_string_for_put_batch<'a, F>(batch: &'a [PutValue], mut f: F) -> Option<Option<&'a str>>
where
    F: FnMut(&'a PutValue) -> Option<&'a str>,
{
    let first = f(batch.first()?);
    batch.iter().all(|put| f(put) == first).then_some(first)
}

fn encode_key_ref(out: &mut Vec<u8>, key: &KeyRef) {
    encode_string(out, &key.namespace);
    encode_string(out, &key.key);
}

fn decode_key_ref(input: &mut &[u8]) -> Result<KeyRef, EngineError> {
    Ok(KeyRef {
        namespace: take_string(input)?,
        key: take_string(input)?,
    })
}

fn encode_string(out: &mut Vec<u8>, value: &str) {
    encode_bytes(out, value.as_bytes());
}

fn encode_opt_string(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(value) => {
            out.push(1);
            encode_string(out, value);
        }
        None => out.push(0),
    }
}

fn decode_opt_string(input: &mut &[u8]) -> Result<Option<String>, EngineError> {
    Ok(match take_byte(input)? {
        0 => None,
        1 => Some(take_string(input)?),
        other => {
            return Err(EngineError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid optional string tag {other}"),
            )))
        }
    })
}

fn encode_opt_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(value) => {
            out.push(1);
            push_u64(out, value);
        }
        None => out.push(0),
    }
}

fn take_opt_u64(input: &mut &[u8]) -> Result<Option<u64>, EngineError> {
    Ok(match take_byte(input)? {
        0 => None,
        1 => Some(take_u64(input)?),
        other => {
            return Err(EngineError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid optional u64 tag {other}"),
            )))
        }
    })
}

fn encode_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    push_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn take_byte(input: &mut &[u8]) -> Result<u8, EngineError> {
    let Some((&head, tail)) = input.split_first() else {
        return decode_truncated();
    };
    *input = tail;
    Ok(head)
}

fn take_u32(input: &mut &[u8]) -> Result<u32, EngineError> {
    Ok(u32::from_le_bytes(take_fixed::<4>(input)?))
}

fn take_u64(input: &mut &[u8]) -> Result<u64, EngineError> {
    Ok(u64::from_le_bytes(take_fixed::<8>(input)?))
}

fn take_string(input: &mut &[u8]) -> Result<String, EngineError> {
    String::from_utf8(take_bytes(input)?.to_vec()).map_err(|err| {
        EngineError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            err.to_string(),
        ))
    })
}

fn take_bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], EngineError> {
    let len = take_u32(input)? as usize;
    if input.len() < len {
        return decode_truncated();
    }
    let (bytes, tail) = input.split_at(len);
    *input = tail;
    Ok(bytes)
}

fn take_fixed<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], EngineError> {
    if input.len() < N {
        return decode_truncated();
    }
    let (bytes, tail) = input.split_at(N);
    *input = tail;
    let mut out = [0u8; N];
    out.copy_from_slice(bytes);
    Ok(out)
}

fn decode_truncated<T>() -> Result<T, EngineError> {
    Err(EngineError::Io(std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        "truncated wal event payload",
    )))
}

fn etag_for(key: &KeyRef, value: &[u8], seq: u64) -> String {
    let mut hasher = Hasher::new();
    hasher.update(key.namespace.as_bytes());
    hasher.update(&[0]);
    hasher.update(key.key.as_bytes());
    hasher.update(&[0]);
    hasher.update(&seq.to_le_bytes());
    hasher.update(value);
    let checksum = hasher.finalize();
    format!("{seq:016x}{checksum:08x}")
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use bytes::Bytes;
    use model::{DeleteValue, KeyRef, PutValue};

    use super::{EngineConfig, FsyncMode, KvEngine, ReplicaReadMode};

    fn temp_dir() -> std::path::PathBuf {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        std::env::temp_dir().join(format!("fozzykv-engine-{ts}"))
    }

    fn put(namespace: &str, key: &str, value: &[u8], ts: u64) -> PutValue {
        PutValue {
            key: KeyRef::new(namespace, key),
            value: Bytes::copy_from_slice(value),
            content_type: Some("application/octet-stream".to_string()),
            cache_control: None,
            tags: vec![],
            ttl_ms: None,
            expected_seq: None,
            created_at_ms: ts,
            flags: 0,
            user_data: [0; 32],
        }
    }

    #[test]
    fn recovery_round_trip_preserves_state() {
        let dir = temp_dir();
        let mut config = EngineConfig::new(&dir);
        config.fsync_mode = FsyncMode::Always;
        config.checkpoint_every = 1;

        let engine = KvEngine::open(config.clone()).expect("engine open");
        engine.put_values(&[put("tenant-a", "k1", b"v1", 1)]).expect("put");
        engine.put_values(&[put("tenant-a", "k2", b"v2", 2)]).expect("put");
        engine
            .delete_values(&[DeleteValue {
                key: KeyRef::new("tenant-a", "k1"),
                expected_seq: Some(1),
                deleted_at_ms: 3,
                user_data: [0; 32],
            }])
            .expect("delete");
        let before = engine.snapshot();
        drop(engine);

        let recovered = KvEngine::open(config).expect("recovered open");
        let after = recovered.snapshot();
        assert_eq!(before.seq, after.seq);
        assert_eq!(before.entries, after.entries);
        assert_eq!(before.versions, after.versions);
    }

    #[test]
    fn cas_mismatch_is_rejected() {
        let dir = temp_dir();
        let engine = KvEngine::open(EngineConfig::new(&dir)).expect("engine open");
        engine.put_values(&[put("tenant-a", "k1", b"v1", 1)]).expect("put");
        let err = engine
            .put_values(&[PutValue {
                expected_seq: Some(999),
                ..put("tenant-a", "k1", b"v2", 2)
            }])
            .expect_err("cas mismatch");
        assert!(err.to_string().contains("compare-and-set"));
    }

    #[test]
    fn ttl_entries_expire_on_read() {
        let dir = temp_dir();
        let engine = KvEngine::open(EngineConfig::new(&dir)).expect("engine open");
        engine
            .put_values(&[PutValue {
                ttl_ms: Some(1),
                ..put("tenant-a", "k1", b"v1", 1)
            }])
            .expect("put");
        assert!(engine.get(&KeyRef::new("tenant-a", "k1")).is_none());
    }

    #[test]
    fn read_after_apply_blocks_on_future_seq() {
        let dir = temp_dir();
        let engine = KvEngine::open(EngineConfig::new(&dir)).expect("engine open");
        let err = engine
            .get_with_mode(&KeyRef::new("n", "k"), ReplicaReadMode::ReadAfterApply, 1)
            .expect_err("read mode should fail");
        assert!(err.to_string().contains("read mode not ready"));
    }
}
