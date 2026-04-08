use engine::{
    HotBackupInfo, Metrics, NamespaceQueryFilter, QueryPage, ReplicaReadMode,
    ReplicationSloStatus, ReplicationSnapshot, SnapshotInfo,
};
use model::{DeleteValue, KeyRef, NamespaceStats, PutValue, ValueEntry, ValueVersion};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ApiVersion {
    V1,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiPolicy {
    pub current: ApiVersion,
    pub supported: Vec<ApiVersion>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub category: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Request {
    Signed {
        api_key_id: String,
        timestamp_ms: u64,
        nonce: u64,
        signature_hex: String,
        inner: Box<Request>,
    },
    ApiPolicy,
    PutValues(Vec<PutValue>),
    DeleteValues(Vec<DeleteValue>),
    GetValue(KeyRef),
    GetValueWithMode {
        key: KeyRef,
        mode: ReplicaReadMode,
        min_seq: u64,
    },
    GetValues(Vec<KeyRef>),
    ListNamespacePage {
        namespace: String,
        limit: usize,
        page_token: Option<String>,
        filter: Option<NamespaceQueryFilter>,
    },
    ListKeyVersions {
        key: KeyRef,
        limit: usize,
    },
    NamespaceStats {
        namespace: String,
    },
    SnapshotInfo,
    Metrics,
    ReplicationSlo,
    Compact,
    ReplicationSnapshot,
    InstallReplicationSnapshot(ReplicationSnapshot),
    HotBackup {
        backup_dir: String,
        archive_wal: bool,
    },
    Health,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Response {
    ApiPolicy(ApiPolicy),
    Commit { seq: u64 },
    Value(Option<ValueEntry>),
    Values(Vec<ValueEntry>),
    ValuePage(QueryPage<ValueEntry>),
    ValueVersions(Vec<ValueVersion>),
    NamespaceStats(NamespaceStats),
    SnapshotInfo(SnapshotInfo),
    Metrics(Metrics),
    ReplicationSlo(ReplicationSloStatus),
    ReplicationSnapshot(ReplicationSnapshot),
    HotBackup(HotBackupInfo),
    Health { ok: bool, message: String },
    ApiError(ApiError),
    Error(String),
}

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("serde error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("binary codec error: {0}")]
    Binary(#[from] Box<bincode::ErrorKind>),
}

pub fn encode(request: &Request) -> Result<Vec<u8>, CodecError> {
    Ok(serde_json::to_vec(request)?)
}

pub fn decode(bytes: &[u8]) -> Result<Request, CodecError> {
    Ok(serde_json::from_slice(bytes)?)
}

pub fn encode_response(response: &Response) -> Result<Vec<u8>, CodecError> {
    Ok(serde_json::to_vec(response)?)
}

pub fn decode_response(bytes: &[u8]) -> Result<Response, CodecError> {
    Ok(serde_json::from_slice(bytes)?)
}

pub fn encode_binary_request(request: &Request) -> Result<Vec<u8>, CodecError> {
    Ok(bincode::serialize(request)?)
}

pub fn decode_binary_request(bytes: &[u8]) -> Result<Request, CodecError> {
    Ok(bincode::deserialize(bytes)?)
}

pub fn encode_binary_response(response: &Response) -> Result<Vec<u8>, CodecError> {
    Ok(bincode::serialize(response)?)
}

pub fn decode_binary_response(bytes: &[u8]) -> Result<Response, CodecError> {
    Ok(bincode::deserialize(bytes)?)
}

pub fn sign_request(
    inner: Request,
    api_key_id: impl Into<String>,
    secret: &[u8],
    timestamp_ms: u64,
    nonce: u64,
) -> Result<Request, CodecError> {
    let api_key_id = api_key_id.into();
    let signature_hex = compute_signature_hex(secret, &api_key_id, timestamp_ms, nonce, &inner)?;
    Ok(Request::Signed {
        api_key_id,
        timestamp_ms,
        nonce,
        signature_hex,
        inner: Box::new(inner),
    })
}

pub fn verify_signed_request<'a>(
    request: &'a Request,
    secret: &[u8],
    max_skew_ms: u64,
    now_unix_ms: u64,
) -> Result<Option<&'a Request>, String> {
    let Request::Signed {
        api_key_id,
        timestamp_ms,
        nonce,
        signature_hex,
        inner,
    } = request
    else {
        return Ok(None);
    };
    if timestamp_ms.abs_diff(now_unix_ms) > max_skew_ms {
        return Err("signature timestamp outside allowed skew".to_string());
    }
    let expected = compute_signature_hex(secret, api_key_id, *timestamp_ms, *nonce, inner)
        .map_err(|e| e.to_string())?;
    if expected != *signature_hex {
        return Err("signature mismatch".to_string());
    }
    Ok(Some(inner))
}

fn compute_signature_hex(
    secret: &[u8],
    api_key_id: &str,
    timestamp_ms: u64,
    nonce: u64,
    inner: &Request,
) -> Result<String, CodecError> {
    let inner_bytes = encode(inner)?;
    let mut hasher = Sha256::new();
    hasher.update(secret);
    hasher.update(api_key_id.as_bytes());
    hasher.update(timestamp_ms.to_le_bytes());
    hasher.update(nonce.to_le_bytes());
    hasher.update(inner_bytes);
    Ok(format!("{:x}", hasher.finalize()))
}
