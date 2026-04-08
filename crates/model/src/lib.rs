use bytes::Bytes;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const FLAG_TOMBSTONE: u32 = 1 << 0;
pub const FLAG_COMPRESSED: u32 = 1 << 1;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct KeyRef {
    pub namespace: String,
    pub key: String,
}

impl KeyRef {
    pub fn new(namespace: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            key: key.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutValue {
    pub key: KeyRef,
    pub value: Bytes,
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default)]
    pub cache_control: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub ttl_ms: Option<u64>,
    #[serde(default)]
    pub expected_seq: Option<u64>,
    pub created_at_ms: u64,
    #[serde(default)]
    pub flags: u32,
    pub user_data: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteValue {
    pub key: KeyRef,
    #[serde(default)]
    pub expected_seq: Option<u64>,
    pub deleted_at_ms: u64,
    pub user_data: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValueEntry {
    pub key: KeyRef,
    pub value: Bytes,
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default)]
    pub cache_control: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub expires_at_ms: Option<u64>,
    pub flags: u32,
    pub user_data: [u8; 32],
    pub version_seq: u64,
    pub committed_at_ms: u64,
    pub tombstone: bool,
    pub etag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValueVersion {
    pub key: KeyRef,
    pub value: Bytes,
    pub version_seq: u64,
    pub committed_at_ms: u64,
    pub tombstone: bool,
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default)]
    pub cache_control: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub expires_at_ms: Option<u64>,
    pub flags: u32,
    pub user_data: [u8; 32],
    pub etag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct NamespaceStats {
    pub namespace: String,
    pub live_keys: u64,
    pub expired_keys: u64,
    pub tombstones: u64,
    pub versions: u64,
    pub total_value_bytes: u64,
    pub latest_seq: u64,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ValidationError {
    #[error("namespace must not be empty")]
    EmptyNamespace,
    #[error("key must not be empty")]
    EmptyKey,
    #[error("key is too large")]
    KeyTooLarge,
    #[error("value is too large")]
    ValueTooLarge,
    #[error("ttl must be greater than zero")]
    InvalidTtl,
}

pub fn validate_put(input: &PutValue) -> Result<(), ValidationError> {
    validate_key(&input.key)?;
    if input.value.len() > 8 * 1024 * 1024 {
        return Err(ValidationError::ValueTooLarge);
    }
    if matches!(input.ttl_ms, Some(0)) {
        return Err(ValidationError::InvalidTtl);
    }
    Ok(())
}

pub fn validate_delete(input: &DeleteValue) -> Result<(), ValidationError> {
    validate_key(&input.key)
}

fn validate_key(key: &KeyRef) -> Result<(), ValidationError> {
    if key.namespace.is_empty() {
        return Err(ValidationError::EmptyNamespace);
    }
    if key.key.is_empty() {
        return Err(ValidationError::EmptyKey);
    }
    if key.namespace.len() + key.key.len() > 4096 {
        return Err(ValidationError::KeyTooLarge);
    }
    Ok(())
}
