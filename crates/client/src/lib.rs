use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use engine::{
    HotBackupInfo, Metrics, NamespaceQueryFilter, QueryPage, ReplicaReadMode, ReplicationSloStatus,
    ReplicationSnapshot, SnapshotInfo,
};
use model::{DeleteValue, KeyRef, NamespaceStats, PutValue, ValueEntry, ValueVersion};
use protocol::{
    decode_binary_response, encode_binary_request, sign_request, ApiPolicy, Request, Response,
};
use server::KvServer;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("server error: {0}")]
    Server(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("codec error: {0}")]
    Codec(String),
    #[error("unexpected response")]
    UnexpectedResponse,
}

#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub max_retries: usize,
    pub base_delay_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            base_delay_ms: 5,
        }
    }
}

pub trait KvClient {
    fn api_policy(&self) -> Result<ApiPolicy, ClientError>;
    fn put_values(&self, batch: Vec<PutValue>) -> Result<u64, ClientError>;
    fn delete_values(&self, batch: Vec<DeleteValue>) -> Result<u64, ClientError>;
    fn get(&self, key: KeyRef) -> Result<Option<ValueEntry>, ClientError>;
    fn get_with_mode(
        &self,
        key: KeyRef,
        mode: ReplicaReadMode,
        min_seq: u64,
    ) -> Result<Option<ValueEntry>, ClientError>;
    fn get_batch(&self, keys: Vec<KeyRef>) -> Result<Vec<ValueEntry>, ClientError>;
    fn list_namespace_page(
        &self,
        namespace: String,
        limit: usize,
        page_token: Option<String>,
        filter: Option<NamespaceQueryFilter>,
    ) -> Result<QueryPage<ValueEntry>, ClientError>;
    fn list_key_versions(
        &self,
        key: KeyRef,
        limit: usize,
    ) -> Result<Vec<ValueVersion>, ClientError>;
    fn namespace_stats(&self, namespace: String) -> Result<NamespaceStats, ClientError>;
    fn snapshot_info(&self) -> Result<SnapshotInfo, ClientError>;
    fn metrics(&self) -> Result<Metrics, ClientError>;
    fn replication_slo(&self) -> Result<ReplicationSloStatus, ClientError>;
    fn compact(&self) -> Result<u64, ClientError>;
    fn replication_snapshot(&self) -> Result<ReplicationSnapshot, ClientError>;
    fn install_replication_snapshot(
        &self,
        snapshot: ReplicationSnapshot,
    ) -> Result<u64, ClientError>;
    fn hot_backup(
        &self,
        backup_dir: String,
        archive_wal: bool,
    ) -> Result<HotBackupInfo, ClientError>;
}

#[derive(Clone)]
pub struct InProcessClient {
    server: Arc<KvServer>,
    retry: RetryPolicy,
    auth: Option<AuthSigner>,
}

#[derive(Debug, Clone)]
pub struct AuthSigner {
    pub api_key_id: String,
    pub secret: Vec<u8>,
}

impl InProcessClient {
    pub fn new(server: Arc<KvServer>) -> Self {
        Self {
            server,
            retry: RetryPolicy::default(),
            auth: None,
        }
    }

    pub fn with_retry_policy(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    pub fn with_auth(mut self, auth: AuthSigner) -> Self {
        self.auth = Some(auth);
        self
    }

    fn request_with_retry(&self, request: Request) -> Result<Response, ClientError> {
        for attempt in 0..=self.retry.max_retries {
            let request = self.sign_if_needed(request.clone())?;
            let response = self.server.handle(request);
            match &response {
                Response::ApiError(err) if err.retryable && attempt < self.retry.max_retries => {
                    let delay = self
                        .retry
                        .base_delay_ms
                        .saturating_mul((attempt + 1) as u64);
                    thread::sleep(Duration::from_millis(delay));
                }
                Response::ApiError(err) => {
                    return Err(ClientError::Server(format!(
                        "{}: {}",
                        err.code, err.message
                    )))
                }
                Response::Error(message) => return Err(ClientError::Server(message.clone())),
                _ => return Ok(response),
            }
        }
        Err(ClientError::UnexpectedResponse)
    }

    fn sign_if_needed(&self, request: Request) -> Result<Request, ClientError> {
        let Some(auth) = &self.auth else {
            return Ok(request);
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or(std::time::Duration::from_secs(0))
            .as_millis() as u64;
        sign_request(request, auth.api_key_id.clone(), &auth.secret, now, now)
            .map_err(|e| ClientError::Codec(e.to_string()))
    }
}

impl KvClient for InProcessClient {
    fn api_policy(&self) -> Result<ApiPolicy, ClientError> {
        match self.request_with_retry(Request::ApiPolicy)? {
            Response::ApiPolicy(policy) => Ok(policy),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn put_values(&self, batch: Vec<PutValue>) -> Result<u64, ClientError> {
        match self.request_with_retry(Request::PutValues(batch))? {
            Response::Commit { seq } => Ok(seq),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn delete_values(&self, batch: Vec<DeleteValue>) -> Result<u64, ClientError> {
        match self.request_with_retry(Request::DeleteValues(batch))? {
            Response::Commit { seq } => Ok(seq),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn get(&self, key: KeyRef) -> Result<Option<ValueEntry>, ClientError> {
        match self.request_with_retry(Request::GetValue(key))? {
            Response::Value(value) => Ok(value),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn get_with_mode(
        &self,
        key: KeyRef,
        mode: ReplicaReadMode,
        min_seq: u64,
    ) -> Result<Option<ValueEntry>, ClientError> {
        match self.request_with_retry(Request::GetValueWithMode { key, mode, min_seq })? {
            Response::Value(value) => Ok(value),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn get_batch(&self, keys: Vec<KeyRef>) -> Result<Vec<ValueEntry>, ClientError> {
        match self.request_with_retry(Request::GetValues(keys))? {
            Response::Values(values) => Ok(values),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn list_namespace_page(
        &self,
        namespace: String,
        limit: usize,
        page_token: Option<String>,
        filter: Option<NamespaceQueryFilter>,
    ) -> Result<QueryPage<ValueEntry>, ClientError> {
        match self.request_with_retry(Request::ListNamespacePage {
            namespace,
            limit,
            page_token,
            filter,
        })? {
            Response::ValuePage(page) => Ok(page),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn list_key_versions(
        &self,
        key: KeyRef,
        limit: usize,
    ) -> Result<Vec<ValueVersion>, ClientError> {
        match self.request_with_retry(Request::ListKeyVersions { key, limit })? {
            Response::ValueVersions(versions) => Ok(versions),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn namespace_stats(&self, namespace: String) -> Result<NamespaceStats, ClientError> {
        match self.request_with_retry(Request::NamespaceStats { namespace })? {
            Response::NamespaceStats(stats) => Ok(stats),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn snapshot_info(&self) -> Result<SnapshotInfo, ClientError> {
        match self.request_with_retry(Request::SnapshotInfo)? {
            Response::SnapshotInfo(info) => Ok(info),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn metrics(&self) -> Result<Metrics, ClientError> {
        match self.request_with_retry(Request::Metrics)? {
            Response::Metrics(metrics) => Ok(metrics),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn replication_slo(&self) -> Result<ReplicationSloStatus, ClientError> {
        match self.request_with_retry(Request::ReplicationSlo)? {
            Response::ReplicationSlo(status) => Ok(status),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn compact(&self) -> Result<u64, ClientError> {
        match self.request_with_retry(Request::Compact)? {
            Response::Commit { seq } => Ok(seq),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn replication_snapshot(&self) -> Result<ReplicationSnapshot, ClientError> {
        match self.request_with_retry(Request::ReplicationSnapshot)? {
            Response::ReplicationSnapshot(snapshot) => Ok(snapshot),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn install_replication_snapshot(
        &self,
        snapshot: ReplicationSnapshot,
    ) -> Result<u64, ClientError> {
        match self.request_with_retry(Request::InstallReplicationSnapshot(snapshot))? {
            Response::Commit { seq } => Ok(seq),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }

    fn hot_backup(
        &self,
        backup_dir: String,
        archive_wal: bool,
    ) -> Result<HotBackupInfo, ClientError> {
        match self.request_with_retry(Request::HotBackup {
            backup_dir,
            archive_wal,
        })? {
            Response::HotBackup(info) => Ok(info),
            _ => Err(ClientError::UnexpectedResponse),
        }
    }
}

#[derive(Debug, Clone)]
pub struct TcpClient {
    addr: String,
    auth: Option<AuthSigner>,
    stream: Arc<Mutex<Option<TcpStream>>>,
}

impl TcpClient {
    pub fn connect(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            auth: None,
            stream: Arc::new(Mutex::new(None)),
        }
    }

    pub fn with_auth(mut self, auth: AuthSigner) -> Self {
        self.auth = Some(auth);
        self
    }

    pub fn request(&self, request: Request) -> Result<Response, ClientError> {
        let request = if let Some(auth) = &self.auth {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or(std::time::Duration::from_secs(0))
                .as_millis() as u64;
            sign_request(request, auth.api_key_id.clone(), &auth.secret, now, now)
                .map_err(|e| ClientError::Codec(e.to_string()))?
        } else {
            request
        };
        let bytes =
            encode_binary_request(&request).map_err(|e| ClientError::Codec(e.to_string()))?;
        self.request_preencoded(&bytes)
    }

    pub fn request_preencoded(&self, bytes: &[u8]) -> Result<Response, ClientError> {
        let mut guard = self.stream.lock().expect("tcp stream");
        if guard.is_none() {
            let stream = TcpStream::connect(&self.addr)?;
            stream.set_nodelay(true)?;
            *guard = Some(stream);
        }
        let stream = guard.as_mut().expect("tcp stream connected");
        stream.write_all(&(bytes.len() as u32).to_be_bytes())?;
        stream.write_all(bytes)?;
        let mut len = [0u8; 4];
        if let Err(err) = stream.read_exact(&mut len) {
            *guard = None;
            return Err(ClientError::Io(err));
        }
        let mut body = vec![0u8; u32::from_be_bytes(len) as usize];
        if let Err(err) = stream.read_exact(&mut body) {
            *guard = None;
            return Err(ClientError::Io(err));
        }
        decode_binary_response(&body).map_err(|e| ClientError::Codec(e.to_string()))
    }
}
