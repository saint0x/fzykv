use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crc32fast::Hasher;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

const WAL_MAGIC: [u8; 4] = *b"FZWL";
const CHECKPOINT_MAGIC: [u8; 4] = *b"FZCP";
const ENCRYPTED_CHECKPOINT_MAGIC: [u8; 4] = *b"FZEN";
pub const STORAGE_VERSION: u16 = 1;
pub const STORAGE_FORMAT_V2: u16 = 2;

#[derive(Debug, Clone, Copy)]
pub enum SyncPolicy {
    Always,
    Never,
    Interval(Duration),
}

#[derive(Debug, Clone, Copy)]
pub struct WalOptions {
    pub segment_max_bytes: u64,
    pub retain_segments: usize,
    pub page_cache_segments: usize,
    pub read_buffer_bytes: usize,
}

impl Default for WalOptions {
    fn default() -> Self {
        Self {
            segment_max_bytes: 0,
            retain_segments: usize::MAX,
            page_cache_segments: 32,
            read_buffer_bytes: 64 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct WalCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

#[derive(Debug, Clone)]
struct CachedWalSegment {
    len: u64,
    records: Vec<WalRecord>,
}

#[derive(Debug, Error)]
pub enum WalError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("wal header truncated")]
    HeaderTruncated,
    #[error("wal payload truncated")]
    PayloadTruncated,
    #[error("wal record checksum mismatch")]
    ChecksumMismatch,
    #[error("wal magic mismatch")]
    MagicMismatch,
    #[error("unsupported wal version: {0}")]
    UnsupportedVersion(u16),
}

#[derive(Debug, Clone)]
pub struct WalScrubIssue {
    pub path: PathBuf,
    pub error: String,
}

#[derive(Debug, Clone, Default)]
pub struct WalScrubReport {
    pub scanned_files: usize,
    pub healthy_files: usize,
    pub quarantined_files: usize,
    pub issues: Vec<WalScrubIssue>,
}

#[derive(Debug, Clone)]
pub struct WalRecord {
    pub seq: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug)]
pub struct Wal {
    file: File,
    path: PathBuf,
    policy: SyncPolicy,
    last_sync: Instant,
    options: WalOptions,
    current_segment_id: Option<u64>,
    page_cache: HashMap<PathBuf, CachedWalSegment>,
    page_cache_order: VecDeque<PathBuf>,
    cache_stats: WalCacheStats,
}

impl Wal {
    pub fn open(path: impl AsRef<Path>, policy: SyncPolicy) -> Result<Self, WalError> {
        Self::open_with_options(path, policy, WalOptions::default())
    }

    pub fn open_with_options(
        path: impl AsRef<Path>,
        policy: SyncPolicy,
        options: WalOptions,
    ) -> Result<Self, WalError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let (active_path, current_segment_id) = if options.segment_max_bytes > 0 {
            let segments = list_segment_paths(&path)?;
            let next = segments.last().map(|(_, id)| *id).unwrap_or(1);
            (segment_path(&path, next), Some(next))
        } else {
            (path.clone(), None)
        };

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&active_path)?;

        Ok(Self {
            file,
            path,
            policy,
            last_sync: Instant::now(),
            options,
            current_segment_id,
            page_cache: HashMap::new(),
            page_cache_order: VecDeque::new(),
            cache_stats: WalCacheStats::default(),
        })
    }

    pub fn append(&mut self, record: &WalRecord) -> Result<(), WalError> {
        self.append_many(std::slice::from_ref(record))
    }

    pub fn append_many(&mut self, records: &[WalRecord]) -> Result<(), WalError> {
        for record in records {
            self.roll_segment_if_needed(record.payload.len() as u64)?;
            let encoded = encode_wal_record(record);
            self.file.write_all(&encoded)?;
        }

        if self.should_sync() {
            self.file.sync_data()?;
            self.last_sync = Instant::now();
        }

        if self.options.segment_max_bytes > 0 {
            self.enforce_retention()?;
        }
        Ok(())
    }

    pub fn read_all(&mut self) -> Result<Vec<WalRecord>, WalError> {
        let mut out = Vec::new();
        for path in self.read_paths()? {
            out.extend(self.read_segment_with_cache(&path)?);
        }
        out.sort_by_key(|r| r.seq);
        out.dedup_by_key(|r| r.seq);

        Ok(out)
    }

    fn should_sync(&self) -> bool {
        match self.policy {
            SyncPolicy::Always => true,
            SyncPolicy::Never => false,
            SyncPolicy::Interval(duration) => self.last_sync.elapsed() >= duration,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn reset(&mut self) -> Result<(), WalError> {
        if self.options.segment_max_bytes > 0 {
            for path in self.read_paths()? {
                if path.exists() {
                    fs::remove_file(path)?;
                }
            }
            self.current_segment_id = Some(1);
            let active = self.current_path();
            self.file = OpenOptions::new()
                .create(true)
                .append(true)
                .read(true)
                .open(active)?;
        } else {
            self.file.set_len(0)?;
            self.file.seek(SeekFrom::Start(0))?;
        }
        self.file.sync_data()?;
        self.last_sync = Instant::now();
        self.page_cache.clear();
        self.page_cache_order.clear();
        Ok(())
    }

    pub fn disk_usage_bytes(&self) -> Result<u64, WalError> {
        let mut total = 0u64;
        for path in self.read_paths()? {
            if path.exists() {
                total = total.saturating_add(path.metadata()?.len());
            }
        }
        Ok(total)
    }

    pub fn segment_count(&self) -> Result<usize, WalError> {
        Ok(list_segment_paths(&self.path)?.len())
    }

    pub fn cache_stats(&self) -> WalCacheStats {
        self.cache_stats
    }

    pub fn scrub_checksum(&mut self, quarantine_corrupt: bool) -> Result<WalScrubReport, WalError> {
        let mut report = WalScrubReport::default();
        for path in self.read_paths()? {
            report.scanned_files += 1;
            match read_wal_records(&path, self.options.read_buffer_bytes) {
                Ok(_) => {
                    report.healthy_files += 1;
                }
                Err(err) => {
                    report.issues.push(WalScrubIssue {
                        path: path.clone(),
                        error: err.to_string(),
                    });
                    if !quarantine_corrupt {
                        return Err(err);
                    }
                    let quarantined = quarantine_path(&path);
                    fs::rename(&path, quarantined)?;
                    report.quarantined_files += 1;
                    self.page_cache.remove(&path);
                    if let Some(pos) = self.page_cache_order.iter().position(|p| *p == path) {
                        let _ = self.page_cache_order.remove(pos);
                    }
                    if path == self.current_path() {
                        let active = self.current_path();
                        self.file = OpenOptions::new()
                            .create(true)
                            .append(true)
                            .read(true)
                            .open(active)?;
                        self.last_sync = Instant::now();
                    }
                }
            }
        }
        Ok(report)
    }

    fn current_path(&self) -> PathBuf {
        match self.current_segment_id {
            Some(id) => segment_path(&self.path, id),
            None => self.path.clone(),
        }
    }

    fn read_paths(&self) -> Result<Vec<PathBuf>, WalError> {
        let mut paths = Vec::new();
        if self.path.exists() {
            paths.push(self.path.clone());
        }
        let segments = list_segment_paths(&self.path)?;
        for (path, _) in segments {
            paths.push(path);
        }
        Ok(paths)
    }

    fn roll_segment_if_needed(&mut self, payload_len: u64) -> Result<(), WalError> {
        if self.options.segment_max_bytes == 0 {
            return Ok(());
        }
        let current = self.file.metadata()?.len();
        let record_bytes = 4 + 2 + 8 + 4 + 4 + payload_len;
        if current > 0 && current.saturating_add(record_bytes) > self.options.segment_max_bytes {
            self.file.sync_data()?;
            let next_id = self.current_segment_id.unwrap_or(1).saturating_add(1);
            self.current_segment_id = Some(next_id);
            let next = self.current_path();
            self.file = OpenOptions::new()
                .create(true)
                .append(true)
                .read(true)
                .open(next)?;
            self.last_sync = Instant::now();
        }
        Ok(())
    }

    fn enforce_retention(&mut self) -> Result<(), WalError> {
        let keep = self.options.retain_segments.max(1);
        let segments = list_segment_paths(&self.path)?;
        if segments.len() <= keep {
            return Ok(());
        }
        let to_delete = segments.len() - keep;
        for (path, _) in segments.into_iter().take(to_delete) {
            if self.current_path() == path {
                continue;
            }
            let _ = fs::remove_file(path);
        }
        Ok(())
    }

    fn read_segment_with_cache(&mut self, path: &Path) -> Result<Vec<WalRecord>, WalError> {
        let len = path.metadata()?.len();
        let cached_records = self
            .page_cache
            .get(path)
            .and_then(|cached| (cached.len == len).then(|| cached.records.clone()));
        if let Some(records) = cached_records {
            self.cache_stats.hits += 1;
            self.touch_cache_key(path);
            return Ok(records);
        }

        self.cache_stats.misses += 1;
        let records = read_wal_records(path, self.options.read_buffer_bytes)?;
        self.insert_cache(path.to_path_buf(), len, records.clone());
        Ok(records)
    }

    fn touch_cache_key(&mut self, path: &Path) {
        if self.options.page_cache_segments == 0 {
            return;
        }
        if let Some(pos) = self.page_cache_order.iter().position(|p| p == path) {
            let key = self.page_cache_order.remove(pos).expect("cache key exists");
            self.page_cache_order.push_back(key);
        } else {
            self.page_cache_order.push_back(path.to_path_buf());
        }
    }

    fn insert_cache(&mut self, path: PathBuf, len: u64, records: Vec<WalRecord>) {
        if self.options.page_cache_segments == 0 {
            return;
        }
        self.page_cache
            .insert(path.clone(), CachedWalSegment { len, records });
        self.touch_cache_key(&path);
        while self.page_cache.len() > self.options.page_cache_segments {
            if let Some(oldest) = self.page_cache_order.pop_front() {
                if self.page_cache.remove(&oldest).is_some() {
                    self.cache_stats.evictions += 1;
                }
            } else {
                break;
            }
        }
    }
}

fn quarantine_path(path: &Path) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_nanos();
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("ledger.wal");
    path.with_file_name(format!("{name}.quarantine.{nanos}"))
}

fn segment_path(base: &Path, id: u64) -> PathBuf {
    let name = base
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("ledger.wal");
    let file = format!("{name}.seg.{id:020}");
    base.with_file_name(file)
}

fn list_segment_paths(base: &Path) -> Result<Vec<(PathBuf, u64)>, WalError> {
    let mut out = Vec::new();
    let Some(parent) = base.parent() else {
        return Ok(out);
    };
    let base_name = base
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("ledger.wal");
    let prefix = format!("{base_name}.seg.");
    for entry in fs::read_dir(parent)? {
        let entry = entry?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.starts_with(&prefix) {
            continue;
        }
        let Some(id_str) = name.strip_prefix(&prefix) else {
            continue;
        };
        if let Ok(id) = id_str.parse::<u64>() {
            out.push((path, id));
        }
    }
    out.sort_by_key(|(_, id)| *id);
    Ok(out)
}

fn read_wal_records(path: &Path, read_buffer_bytes: usize) -> Result<Vec<WalRecord>, WalError> {
    let mut file = OpenOptions::new().read(true).open(path)?;
    file.seek(SeekFrom::Start(0))?;
    let capacity = read_buffer_bytes.max(4096);
    let mut file = BufReader::with_capacity(capacity, file);
    let mut out = Vec::new();
    loop {
        let mut magic = [0u8; 4];
        let read = file.read(&mut magic)?;
        if read == 0 {
            break;
        }
        if read != magic.len() {
            return Err(WalError::HeaderTruncated);
        }
        if magic != WAL_MAGIC {
            return Err(WalError::MagicMismatch);
        }

        let mut version = [0u8; 2];
        let mut seq = [0u8; 8];
        let mut len = [0u8; 4];
        let mut checksum = [0u8; 4];
        file.read_exact(&mut version)?;
        file.read_exact(&mut seq)?;
        file.read_exact(&mut len)?;
        file.read_exact(&mut checksum)?;

        let version = u16::from_le_bytes(version);
        if version != STORAGE_VERSION {
            return Err(WalError::UnsupportedVersion(version));
        }
        let payload_len = u32::from_le_bytes(len) as usize;
        let mut payload = vec![0u8; payload_len];
        if let Err(err) = file.read_exact(&mut payload) {
            if err.kind() == std::io::ErrorKind::UnexpectedEof {
                return Err(WalError::PayloadTruncated);
            }
            return Err(WalError::Io(err));
        }

        let expected = u32::from_le_bytes(checksum);
        let mut hasher = Hasher::new();
        hasher.update(&magic);
        hasher.update(&version.to_le_bytes());
        hasher.update(&seq);
        hasher.update(&len);
        hasher.update(&payload);
        if hasher.finalize() != expected {
            return Err(WalError::ChecksumMismatch);
        }
        out.push(WalRecord {
            seq: u64::from_le_bytes(seq),
            payload,
        });
    }
    Ok(out)
}

fn encode_wal_record(record: &WalRecord) -> Vec<u8> {
    let version = STORAGE_VERSION;
    let payload_len = record.payload.len() as u32;

    let mut hasher = Hasher::new();
    hasher.update(&WAL_MAGIC);
    hasher.update(&version.to_le_bytes());
    hasher.update(&record.seq.to_le_bytes());
    hasher.update(&payload_len.to_le_bytes());
    hasher.update(&record.payload);
    let checksum = hasher.finalize();

    let mut out = Vec::with_capacity(4 + 2 + 8 + 4 + 4 + record.payload.len());
    out.extend_from_slice(&WAL_MAGIC);
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(&record.seq.to_le_bytes());
    out.extend_from_slice(&payload_len.to_le_bytes());
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(&record.payload);
    out
}

#[derive(Debug, Error)]
pub enum CheckpointError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("checkpoint magic mismatch")]
    MagicMismatch,
    #[error("unsupported checkpoint version: {0}")]
    UnsupportedVersion(u16),
    #[error("checkpoint checksum mismatch")]
    ChecksumMismatch,
    #[error("checkpoint truncated")]
    Truncated,
    #[error("checkpoint encryption key id mismatch: expected={expected} got={got}")]
    EncryptionKeyIdMismatch { expected: String, got: String },
    #[error("checkpoint encryption malformed")]
    EncryptionMalformed,
}

#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serde error: {0}")]
    Serde(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetadataCatalog {
    pub format_version: u16,
    pub storage_version: u16,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
    pub checkpoint_seq: u64,
    pub migration_from_version: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationReport {
    pub source_dir: PathBuf,
    pub dest_dir: PathBuf,
    pub copied_wal_files: usize,
    pub checkpoint_seq: u64,
    pub catalog_path: PathBuf,
}

#[derive(Debug, Clone)]
pub struct Checkpoint {
    pub seq: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct AtRestEncryption {
    pub key_id: String,
    pub key: Vec<u8>,
}

pub fn read_checkpoint(path: impl AsRef<Path>) -> Result<Option<Checkpoint>, CheckpointError> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(None);
    }

    let mut file = File::open(path)?;
    let mut magic = [0u8; 4];
    if file.read(&mut magic)? != magic.len() {
        return Err(CheckpointError::Truncated);
    }
    if magic != CHECKPOINT_MAGIC {
        return Err(CheckpointError::MagicMismatch);
    }

    let mut version = [0u8; 2];
    let mut seq = [0u8; 8];
    let mut len = [0u8; 4];
    let mut checksum = [0u8; 4];

    file.read_exact(&mut version)?;
    file.read_exact(&mut seq)?;
    file.read_exact(&mut len)?;
    file.read_exact(&mut checksum)?;

    let version = u16::from_le_bytes(version);
    if version != STORAGE_VERSION {
        return Err(CheckpointError::UnsupportedVersion(version));
    }

    let payload_len = u32::from_le_bytes(len) as usize;
    let mut payload = vec![0u8; payload_len];
    if let Err(err) = file.read_exact(&mut payload) {
        if err.kind() == std::io::ErrorKind::UnexpectedEof {
            return Err(CheckpointError::Truncated);
        }
        return Err(CheckpointError::Io(err));
    }

    let expected = u32::from_le_bytes(checksum);
    let mut hasher = Hasher::new();
    hasher.update(&magic);
    hasher.update(&version.to_le_bytes());
    hasher.update(&seq);
    hasher.update(&len);
    hasher.update(&payload);
    if hasher.finalize() != expected {
        return Err(CheckpointError::ChecksumMismatch);
    }

    Ok(Some(Checkpoint {
        seq: u64::from_le_bytes(seq),
        payload,
    }))
}

pub fn read_checkpoint_encrypted(
    path: impl AsRef<Path>,
    encryption: &AtRestEncryption,
) -> Result<Option<Checkpoint>, CheckpointError> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    if bytes.len() < 4 {
        return Err(CheckpointError::Truncated);
    }
    if bytes[..4] == CHECKPOINT_MAGIC {
        return read_checkpoint(path);
    }
    if bytes[..4] != ENCRYPTED_CHECKPOINT_MAGIC {
        return Err(CheckpointError::MagicMismatch);
    }
    let mut cursor = 4usize;
    let version = read_u16(&bytes, &mut cursor)?;
    if version != STORAGE_VERSION {
        return Err(CheckpointError::UnsupportedVersion(version));
    }
    let key_id_len = read_u16(&bytes, &mut cursor)? as usize;
    if cursor + key_id_len > bytes.len() {
        return Err(CheckpointError::EncryptionMalformed);
    }
    let key_id = String::from_utf8(bytes[cursor..cursor + key_id_len].to_vec())
        .map_err(|_| CheckpointError::EncryptionMalformed)?;
    cursor += key_id_len;
    if key_id != encryption.key_id {
        return Err(CheckpointError::EncryptionKeyIdMismatch {
            expected: encryption.key_id.clone(),
            got: key_id,
        });
    }
    let nonce = read_u64(&bytes, &mut cursor)?;
    let payload_len = read_u32(&bytes, &mut cursor)? as usize;
    let checksum = read_u32(&bytes, &mut cursor)?;
    if cursor + payload_len > bytes.len() {
        return Err(CheckpointError::EncryptionMalformed);
    }
    let mut ciphertext = bytes[cursor..cursor + payload_len].to_vec();
    let expected = crc32(&[
        &ENCRYPTED_CHECKPOINT_MAGIC[..],
        &version.to_le_bytes(),
        &(key_id_len as u16).to_le_bytes(),
        encryption.key_id.as_bytes(),
        &nonce.to_le_bytes(),
        &(payload_len as u32).to_le_bytes(),
        &ciphertext,
    ]);
    if expected != checksum {
        return Err(CheckpointError::ChecksumMismatch);
    }
    xor_keystream(&mut ciphertext, &encryption.key, nonce);
    parse_plain_checkpoint(&ciphertext).map(Some)
}

pub fn write_checkpoint(
    path: impl AsRef<Path>,
    checkpoint: &Checkpoint,
) -> Result<(), CheckpointError> {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;

    let version = STORAGE_VERSION;
    let payload_len = checkpoint.payload.len() as u32;
    let mut hasher = Hasher::new();
    hasher.update(&CHECKPOINT_MAGIC);
    hasher.update(&version.to_le_bytes());
    hasher.update(&checkpoint.seq.to_le_bytes());
    hasher.update(&payload_len.to_le_bytes());
    hasher.update(&checkpoint.payload);
    let checksum = hasher.finalize();

    file.write_all(&CHECKPOINT_MAGIC)?;
    file.write_all(&version.to_le_bytes())?;
    file.write_all(&checkpoint.seq.to_le_bytes())?;
    file.write_all(&payload_len.to_le_bytes())?;
    file.write_all(&checksum.to_le_bytes())?;
    file.write_all(&checkpoint.payload)?;
    file.sync_data()?;
    drop(file);

    fs::rename(&tmp, path)?;

    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_data();
        }
    }

    Ok(())
}

pub fn write_checkpoint_encrypted(
    path: impl AsRef<Path>,
    checkpoint: &Checkpoint,
    encryption: &AtRestEncryption,
) -> Result<(), CheckpointError> {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let plain = encode_plain_checkpoint(checkpoint);
    let mut ciphertext = plain.clone();
    let nonce = now_unix_ms();
    xor_keystream(&mut ciphertext, &encryption.key, nonce);

    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    let version = STORAGE_VERSION;
    let key_id_bytes = encryption.key_id.as_bytes();
    let key_id_len = key_id_bytes.len() as u16;
    let payload_len = ciphertext.len() as u32;
    let checksum = crc32(&[
        &ENCRYPTED_CHECKPOINT_MAGIC[..],
        &version.to_le_bytes(),
        &key_id_len.to_le_bytes(),
        key_id_bytes,
        &nonce.to_le_bytes(),
        &payload_len.to_le_bytes(),
        &ciphertext,
    ]);

    file.write_all(&ENCRYPTED_CHECKPOINT_MAGIC)?;
    file.write_all(&version.to_le_bytes())?;
    file.write_all(&key_id_len.to_le_bytes())?;
    file.write_all(key_id_bytes)?;
    file.write_all(&nonce.to_le_bytes())?;
    file.write_all(&payload_len.to_le_bytes())?;
    file.write_all(&checksum.to_le_bytes())?;
    file.write_all(&ciphertext)?;
    file.sync_data()?;
    drop(file);

    fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_data();
        }
    }
    Ok(())
}

pub fn rotate_checkpoint_key(
    path: impl AsRef<Path>,
    old: &AtRestEncryption,
    new: &AtRestEncryption,
) -> Result<(), CheckpointError> {
    let Some(checkpoint) = read_checkpoint_encrypted(&path, old)? else {
        return Ok(());
    };
    write_checkpoint_encrypted(path, &checkpoint, new)
}

fn parse_plain_checkpoint(bytes: &[u8]) -> Result<Checkpoint, CheckpointError> {
    if bytes.len() < 4 {
        return Err(CheckpointError::Truncated);
    }
    if bytes[..4] != CHECKPOINT_MAGIC {
        return Err(CheckpointError::MagicMismatch);
    }
    let mut cursor = 4usize;
    let version = read_u16(bytes, &mut cursor)?;
    if version != STORAGE_VERSION {
        return Err(CheckpointError::UnsupportedVersion(version));
    }
    let seq = read_u64(bytes, &mut cursor)?;
    let payload_len = read_u32(bytes, &mut cursor)? as usize;
    let checksum = read_u32(bytes, &mut cursor)?;
    if cursor + payload_len > bytes.len() {
        return Err(CheckpointError::Truncated);
    }
    let payload = bytes[cursor..cursor + payload_len].to_vec();
    let expected = crc32(&[
        &CHECKPOINT_MAGIC[..],
        &version.to_le_bytes(),
        &seq.to_le_bytes(),
        &(payload_len as u32).to_le_bytes(),
        &payload,
    ]);
    if expected != checksum {
        return Err(CheckpointError::ChecksumMismatch);
    }
    Ok(Checkpoint { seq, payload })
}

fn encode_plain_checkpoint(checkpoint: &Checkpoint) -> Vec<u8> {
    let version = STORAGE_VERSION;
    let payload_len = checkpoint.payload.len() as u32;
    let checksum = crc32(&[
        &CHECKPOINT_MAGIC[..],
        &version.to_le_bytes(),
        &checkpoint.seq.to_le_bytes(),
        &payload_len.to_le_bytes(),
        &checkpoint.payload,
    ]);
    let mut out = Vec::with_capacity(4 + 2 + 8 + 4 + 4 + checkpoint.payload.len());
    out.extend_from_slice(&CHECKPOINT_MAGIC);
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(&checkpoint.seq.to_le_bytes());
    out.extend_from_slice(&payload_len.to_le_bytes());
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(&checkpoint.payload);
    out
}

fn crc32(parts: &[&[u8]]) -> u32 {
    let mut hasher = Hasher::new();
    for p in parts {
        hasher.update(p);
    }
    hasher.finalize()
}

fn read_u16(bytes: &[u8], cursor: &mut usize) -> Result<u16, CheckpointError> {
    if *cursor + 2 > bytes.len() {
        return Err(CheckpointError::Truncated);
    }
    let v = u16::from_le_bytes([bytes[*cursor], bytes[*cursor + 1]]);
    *cursor += 2;
    Ok(v)
}

fn read_u32(bytes: &[u8], cursor: &mut usize) -> Result<u32, CheckpointError> {
    if *cursor + 4 > bytes.len() {
        return Err(CheckpointError::Truncated);
    }
    let v = u32::from_le_bytes([
        bytes[*cursor],
        bytes[*cursor + 1],
        bytes[*cursor + 2],
        bytes[*cursor + 3],
    ]);
    *cursor += 4;
    Ok(v)
}

fn read_u64(bytes: &[u8], cursor: &mut usize) -> Result<u64, CheckpointError> {
    if *cursor + 8 > bytes.len() {
        return Err(CheckpointError::Truncated);
    }
    let v = u64::from_le_bytes([
        bytes[*cursor],
        bytes[*cursor + 1],
        bytes[*cursor + 2],
        bytes[*cursor + 3],
        bytes[*cursor + 4],
        bytes[*cursor + 5],
        bytes[*cursor + 6],
        bytes[*cursor + 7],
    ]);
    *cursor += 8;
    Ok(v)
}

fn xor_keystream(bytes: &mut [u8], key: &[u8], nonce: u64) {
    let mut offset = 0usize;
    let mut block = 0u64;
    while offset < bytes.len() {
        let mut hasher = Sha256::new();
        hasher.update(key);
        hasher.update(nonce.to_le_bytes());
        hasher.update(block.to_le_bytes());
        let stream = hasher.finalize();
        let take = (bytes.len() - offset).min(stream.len());
        for i in 0..take {
            bytes[offset + i] ^= stream[i];
        }
        offset += take;
        block = block.saturating_add(1);
    }
}

pub fn read_catalog(path: impl AsRef<Path>) -> Result<Option<MetadataCatalog>, CatalogError> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    Ok(Some(serde_json::from_slice(&bytes)?))
}

pub fn write_catalog(
    path: impl AsRef<Path>,
    catalog: &MetadataCatalog,
) -> Result<(), CatalogError> {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    let bytes = serde_json::to_vec_pretty(catalog)?;
    file.write_all(&bytes)?;
    file.sync_data()?;
    drop(file);

    fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_data();
        }
    }
    Ok(())
}

pub fn migrate_v1_to_v2(
    source_dir: impl AsRef<Path>,
    dest_dir: impl AsRef<Path>,
) -> Result<MigrationReport, CatalogError> {
    let source_dir = source_dir.as_ref();
    let dest_dir = dest_dir.as_ref();
    fs::create_dir_all(dest_dir)?;

    let source_wal = source_dir.join("ledger.wal");
    let dest_wal = dest_dir.join("ledger.wal");
    if source_wal.exists() {
        fs::copy(&source_wal, &dest_wal)?;
    }

    let source_checkpoint = source_dir.join("ledger.checkpoint");
    let dest_checkpoint = dest_dir.join("ledger.checkpoint");
    let checkpoint_seq = if source_checkpoint.exists() {
        fs::copy(&source_checkpoint, &dest_checkpoint)?;
        match read_checkpoint(&dest_checkpoint)
            .map_err(|e| CatalogError::Io(std::io::Error::other(e.to_string())))?
        {
            Some(cp) => cp.seq,
            None => 0,
        }
    } else {
        0
    };

    let mut copied_wal_files = usize::from(source_wal.exists());
    for entry in fs::read_dir(source_dir)? {
        let entry = entry?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.starts_with("ledger.wal.seg.") {
            continue;
        }
        fs::copy(&path, dest_dir.join(name))?;
        copied_wal_files += 1;
    }

    let now = now_unix_ms();
    let catalog_path = dest_dir.join("ledger.catalog.json");
    write_catalog(
        &catalog_path,
        &MetadataCatalog {
            format_version: STORAGE_FORMAT_V2,
            storage_version: STORAGE_VERSION,
            created_at_unix_ms: now,
            updated_at_unix_ms: now,
            checkpoint_seq,
            migration_from_version: Some(STORAGE_VERSION),
        },
    )?;

    Ok(MigrationReport {
        source_dir: source_dir.to_path_buf(),
        dest_dir: dest_dir.to_path_buf(),
        copied_wal_files,
        checkpoint_seq,
        catalog_path,
    })
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::{
        migrate_v1_to_v2, read_catalog, read_checkpoint_encrypted, rotate_checkpoint_key,
        write_catalog, write_checkpoint_encrypted, AtRestEncryption, Checkpoint, MetadataCatalog,
        SyncPolicy, Wal, WalOptions, WalRecord, STORAGE_FORMAT_V2, STORAGE_VERSION,
    };

    fn temp_dir() -> std::path::PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("fozzystorage-{ts}-{n}"))
    }

    #[test]
    fn segmented_wal_rolls_and_reads_records() {
        let dir = temp_dir();
        let path = dir.join("ledger.wal");
        let mut wal = Wal::open_with_options(
            &path,
            SyncPolicy::Always,
            WalOptions {
                segment_max_bytes: 96,
                retain_segments: usize::MAX,
                ..WalOptions::default()
            },
        )
        .expect("open");

        for seq in 1..=20 {
            wal.append(&WalRecord {
                seq,
                payload: vec![1, 2, 3, 4, 5, 6, 7, 8],
            })
            .expect("append");
        }

        let records = wal.read_all().expect("read");
        assert_eq!(records.len(), 20);
        assert_eq!(records.first().expect("first").seq, 1);
        assert_eq!(records.last().expect("last").seq, 20);
    }

    #[test]
    fn page_cache_hits_on_repeated_reads() {
        let dir = temp_dir();
        let path = dir.join("ledger.wal");
        let mut wal = Wal::open_with_options(
            &path,
            SyncPolicy::Always,
            WalOptions {
                segment_max_bytes: 96,
                retain_segments: usize::MAX,
                page_cache_segments: 4,
                read_buffer_bytes: 4096,
            },
        )
        .expect("open");
        for seq in 1..=10 {
            wal.append(&WalRecord {
                seq,
                payload: vec![0; 8],
            })
            .expect("append");
        }
        let first = wal.read_all().expect("first read");
        assert_eq!(first.len(), 10);
        let stats_after_first = wal.cache_stats();
        assert!(stats_after_first.misses > 0);

        let second = wal.read_all().expect("second read");
        assert_eq!(second.len(), 10);
        let stats_after_second = wal.cache_stats();
        assert!(stats_after_second.hits > 0);
    }

    #[test]
    fn segmented_wal_retention_keeps_latest_segments() {
        let dir = temp_dir();
        let path = dir.join("ledger.wal");
        let mut wal = Wal::open_with_options(
            &path,
            SyncPolicy::Always,
            WalOptions {
                segment_max_bytes: 96,
                retain_segments: 2,
                ..WalOptions::default()
            },
        )
        .expect("open");
        for seq in 1..=40 {
            wal.append(&WalRecord {
                seq,
                payload: vec![0; 8],
            })
            .expect("append");
        }
        drop(wal);

        let mut count = 0usize;
        let prefix = "ledger.wal.seg.";
        for entry in std::fs::read_dir(&dir).expect("read dir") {
            let entry = entry.expect("entry");
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with(prefix) {
                count += 1;
            }
        }
        assert!(count <= 2);
    }

    #[test]
    fn reset_clears_segmented_wal() {
        let dir = temp_dir();
        let path = dir.join("ledger.wal");
        let mut wal = Wal::open_with_options(
            &path,
            SyncPolicy::Always,
            WalOptions {
                segment_max_bytes: 96,
                retain_segments: usize::MAX,
                ..WalOptions::default()
            },
        )
        .expect("open");

        for seq in 1..=10 {
            wal.append(&WalRecord {
                seq,
                payload: vec![0; 8],
            })
            .expect("append");
        }
        wal.reset().expect("reset");
        let records = wal.read_all().expect("read");
        assert!(records.is_empty());
    }

    #[test]
    fn scrub_quarantines_corrupt_wal() {
        let dir = temp_dir();
        let path = dir.join("ledger.wal");
        let mut wal = Wal::open_with_options(
            &path,
            SyncPolicy::Always,
            WalOptions {
                segment_max_bytes: 0,
                retain_segments: usize::MAX,
                ..WalOptions::default()
            },
        )
        .expect("open");
        wal.append(&WalRecord {
            seq: 1,
            payload: vec![1, 2, 3, 4, 5],
        })
        .expect("append");
        drop(wal);

        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("open wal");
        f.seek(SeekFrom::Start(12)).expect("seek");
        f.write_all(&[0xFF]).expect("corrupt");
        f.sync_data().expect("sync");
        drop(f);

        let mut wal = Wal::open_with_options(&path, SyncPolicy::Always, WalOptions::default())
            .expect("reopen");
        let report = wal.scrub_checksum(true).expect("scrub");
        assert_eq!(report.quarantined_files, 1);
        assert_eq!(wal.read_all().expect("read").len(), 0);

        let quarantined = std::fs::read_dir(&dir)
            .expect("list")
            .filter_map(|e| e.ok())
            .any(|e| e.file_name().to_string_lossy().contains(".quarantine."));
        assert!(quarantined);
    }

    #[test]
    fn catalog_round_trip() {
        let dir = temp_dir();
        let path = dir.join("ledger.catalog.json");
        let catalog = MetadataCatalog {
            format_version: STORAGE_FORMAT_V2,
            storage_version: STORAGE_VERSION,
            created_at_unix_ms: 1,
            updated_at_unix_ms: 2,
            checkpoint_seq: 3,
            migration_from_version: Some(1),
        };
        write_catalog(&path, &catalog).expect("write");
        let loaded = read_catalog(&path).expect("read").expect("exists");
        assert_eq!(loaded.format_version, STORAGE_FORMAT_V2);
        assert_eq!(loaded.checkpoint_seq, 3);
    }

    #[test]
    fn encrypted_checkpoint_round_trip_and_rotation() {
        let dir = temp_dir();
        let path = dir.join("ledger.checkpoint");
        let cp = Checkpoint {
            seq: 7,
            payload: b"{\"state\":\"ok\"}".to_vec(),
        };
        let key1 = AtRestEncryption {
            key_id: "k1".to_string(),
            key: b"super-secret-key-1".to_vec(),
        };
        let key2 = AtRestEncryption {
            key_id: "k2".to_string(),
            key: b"super-secret-key-2".to_vec(),
        };
        write_checkpoint_encrypted(&path, &cp, &key1).expect("write encrypted");
        let read = read_checkpoint_encrypted(&path, &key1)
            .expect("read encrypted")
            .expect("checkpoint");
        assert_eq!(read.seq, cp.seq);
        assert_eq!(read.payload, cp.payload);

        rotate_checkpoint_key(&path, &key1, &key2).expect("rotate");
        let rotated = read_checkpoint_encrypted(&path, &key2)
            .expect("read rotated")
            .expect("checkpoint");
        assert_eq!(rotated.seq, cp.seq);
        assert_eq!(rotated.payload, cp.payload);
    }

    #[test]
    fn migrate_v1_to_v2_writes_catalog_and_files() {
        let src = temp_dir();
        let dst = temp_dir();
        let src_wal = src.join("ledger.wal");
        let mut wal = Wal::open_with_options(&src_wal, SyncPolicy::Always, WalOptions::default())
            .expect("open");
        wal.append(&WalRecord {
            seq: 1,
            payload: vec![1, 2, 3],
        })
        .expect("append");
        drop(wal);

        let report = migrate_v1_to_v2(&src, &dst).expect("migrate");
        assert!(report.copied_wal_files >= 1);
        let catalog = read_catalog(dst.join("ledger.catalog.json"))
            .expect("catalog")
            .expect("exists");
        assert_eq!(catalog.format_version, STORAGE_FORMAT_V2);
    }
}
