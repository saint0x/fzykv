use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use engine::KvEngine;
use protocol::{
    decode, decode_binary_request, encode_binary_response, encode_response, verify_signed_request,
    ApiError, ApiPolicy, ApiVersion, Request, Response,
};

pub mod tenant;

#[derive(Clone)]
pub struct KvServer {
    engine: Arc<KvEngine>,
    options: ServerOptions,
    limiter: Option<Arc<Mutex<RateLimiter>>>,
}

#[derive(Debug, Clone)]
pub struct ServerOptions {
    pub max_batch_size: usize,
    pub max_query_limit: usize,
    pub rate_limit_rps: u64,
    pub auth_required: bool,
    pub signature_max_skew_ms: u64,
    pub api_keys: HashMap<String, ApiKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Reader,
    Writer,
    Admin,
}

#[derive(Debug, Clone)]
pub struct ApiKey {
    pub secret: Vec<u8>,
    pub role: Role,
}

#[derive(Debug)]
struct RateLimiter {
    capacity: u64,
    tokens: u64,
    last_refill: Instant,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            max_batch_size: 2048,
            max_query_limit: 10_000,
            rate_limit_rps: 0,
            auth_required: false,
            signature_max_skew_ms: 30_000,
            api_keys: HashMap::new(),
        }
    }
}

impl ServerOptions {
    pub fn with_env_api_key(
        mut self,
        key_id: impl Into<String>,
        secret_env: impl AsRef<str>,
        role: Role,
    ) -> Result<Self, std::io::Error> {
        let secret = std::env::var(secret_env.as_ref()).map_err(|err| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("api key secret env {} missing: {err}", secret_env.as_ref()),
            )
        })?;
        self.api_keys.insert(
            key_id.into(),
            ApiKey {
                secret: secret.into_bytes(),
                role,
            },
        );
        Ok(self)
    }
}

impl RateLimiter {
    fn new(capacity: u64) -> Self {
        Self {
            capacity,
            tokens: capacity,
            last_refill: Instant::now(),
        }
    }

    fn allow(&mut self) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill);
        let refill = elapsed.as_secs();
        if refill > 0 {
            self.tokens = (self.tokens + refill.saturating_mul(self.capacity)).min(self.capacity);
            self.last_refill = now;
        }
        if self.tokens == 0 {
            return false;
        }
        self.tokens -= 1;
        true
    }
}

impl KvServer {
    pub fn new(engine: Arc<KvEngine>) -> Self {
        Self::with_options(engine, ServerOptions::default())
    }

    pub fn with_options(engine: Arc<KvEngine>, options: ServerOptions) -> Self {
        Self {
            engine,
            limiter: (options.rate_limit_rps > 0)
                .then(|| Arc::new(Mutex::new(RateLimiter::new(options.rate_limit_rps)))),
            options,
        }
    }

    pub fn handle(&self, request: Request) -> Response {
        if let Some(limiter) = &self.limiter {
            if !limiter.lock().expect("rate limiter").allow() {
                return api_error(
                    "rate_limited",
                    "server rate limit exceeded",
                    true,
                    "throttle",
                );
            }
        }

        let (request, role) = match self.authorize_request(request) {
            Ok(auth) => auth,
            Err(resp) => return *resp,
        };

        match request {
            Request::ApiPolicy => Response::ApiPolicy(ApiPolicy {
                current: ApiVersion::V1,
                supported: vec![ApiVersion::V1],
                notes: vec![
                    "Deterministic KV state machine".to_string(),
                    "Replay, backup, replication snapshot, signed API requests".to_string(),
                ],
            }),
            Request::PutValues(batch) => {
                if !matches!(role, Role::Writer | Role::Admin) {
                    return api_error("forbidden", "write role required", false, "auth");
                }
                if batch.len() > self.options.max_batch_size {
                    return api_error(
                        "batch_too_large",
                        "batch exceeds max batch size",
                        false,
                        "request",
                    );
                }
                self.engine
                    .put_values(&batch)
                    .map(|seq| Response::Commit { seq })
                    .unwrap_or_else(|err| map_engine_error(&err.to_string()))
            }
            Request::DeleteValues(batch) => {
                if !matches!(role, Role::Writer | Role::Admin) {
                    return api_error("forbidden", "write role required", false, "auth");
                }
                if batch.len() > self.options.max_batch_size {
                    return api_error(
                        "batch_too_large",
                        "batch exceeds max batch size",
                        false,
                        "request",
                    );
                }
                self.engine
                    .delete_values(&batch)
                    .map(|seq| Response::Commit { seq })
                    .unwrap_or_else(|err| map_engine_error(&err.to_string()))
            }
            Request::GetValue(key) => Response::Value(self.engine.get(&key)),
            Request::GetValueWithMode { key, mode, min_seq } => self
                .engine
                .get_with_mode(&key, mode, min_seq)
                .map(Response::Value)
                .unwrap_or_else(|err| map_engine_error(&err.to_string())),
            Request::GetValues(keys) => {
                if keys.len() > self.options.max_query_limit {
                    return api_error(
                        "query_too_large",
                        "query exceeds max query limit",
                        false,
                        "request",
                    );
                }
                Response::Values(self.engine.get_batch(&keys))
            }
            Request::ListNamespacePage {
                namespace,
                limit,
                page_token,
                filter,
            } => Response::ValuePage(self.engine.list_namespace_page(
                &namespace,
                limit.min(self.options.max_query_limit),
                page_token,
                filter,
            )),
            Request::ListKeyVersions { key, limit } => {
                Response::ValueVersions(self.engine.list_key_versions(&key, limit))
            }
            Request::NamespaceStats { namespace } => {
                Response::NamespaceStats(self.engine.namespace_stats(&namespace))
            }
            Request::SnapshotInfo => Response::SnapshotInfo(self.engine.snapshot_info()),
            Request::Metrics => Response::Metrics(self.engine.metrics()),
            Request::ReplicationSlo => {
                Response::ReplicationSlo(self.engine.replication_slo_status())
            }
            Request::Compact => {
                if !matches!(role, Role::Admin) {
                    return api_error("forbidden", "admin role required", false, "auth");
                }
                self.engine
                    .compact()
                    .map(|seq| Response::Commit { seq })
                    .unwrap_or_else(|err| map_engine_error(&err.to_string()))
            }
            Request::ReplicationSnapshot => self
                .engine
                .replication_snapshot()
                .map(Response::ReplicationSnapshot)
                .unwrap_or_else(|err| map_engine_error(&err.to_string())),
            Request::InstallReplicationSnapshot(snapshot) => {
                if !matches!(role, Role::Admin) {
                    return api_error("forbidden", "admin role required", false, "auth");
                }
                self.engine
                    .install_replication_snapshot(snapshot)
                    .map(|seq| Response::Commit { seq })
                    .unwrap_or_else(|err| map_engine_error(&err.to_string()))
            }
            Request::HotBackup {
                backup_dir,
                archive_wal,
            } => {
                if !matches!(role, Role::Admin) {
                    return api_error("forbidden", "admin role required", false, "auth");
                }
                self.engine
                    .hot_backup(backup_dir, archive_wal)
                    .map(Response::HotBackup)
                    .unwrap_or_else(|err| map_engine_error(&err.to_string()))
            }
            Request::Health => Response::Health {
                ok: true,
                message: "ok".to_string(),
            },
            Request::Signed { .. } => {
                Response::Error("unexpected nested signed request".to_string())
            }
        }
    }

    pub fn serve_tcp(self: Arc<Self>, addr: &str) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr)?;
        for stream in listener.incoming() {
            let server = Arc::clone(&self);
            match stream {
                Ok(stream) => {
                    std::thread::spawn(move || {
                        let _ = server.handle_tcp_stream(stream);
                    });
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    pub fn serve_http(self: Arc<Self>, addr: &str) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr)?;
        for stream in listener.incoming() {
            let server = Arc::clone(&self);
            match stream {
                Ok(stream) => {
                    std::thread::spawn(move || {
                        let _ = server.handle_http_stream(stream);
                    });
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    fn authorize_request(&self, request: Request) -> Result<(Request, Role), Box<Response>> {
        if !self.options.auth_required {
            return Ok((request, Role::Admin));
        }
        let Request::Signed { api_key_id, .. } = &request else {
            return Err(Box::new(api_error(
                "unauthorized",
                "missing request signature",
                false,
                "auth",
            )));
        };
        let api_key =
            self.options.api_keys.get(api_key_id).ok_or_else(|| {
                Box::new(api_error("unauthorized", "unknown api key", false, "auth"))
            })?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or(Duration::from_secs(0))
            .as_millis() as u64;
        let inner = verify_signed_request(
            &request,
            &api_key.secret,
            self.options.signature_max_skew_ms,
            now,
        )
        .map_err(|message| Box::new(api_error("unauthorized", &message, false, "auth")))?;
        Ok((inner.expect("signed request").clone(), api_key.role))
    }

    fn handle_tcp_stream(&self, mut stream: TcpStream) -> std::io::Result<()> {
        let _ = stream.set_nodelay(true);
        loop {
            let mut len = [0u8; 4];
            match stream.read_exact(&mut len) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(err) => return Err(err),
            }
            let mut body = vec![0u8; u32::from_be_bytes(len) as usize];
            stream.read_exact(&mut body)?;
            let request = decode_binary_request(&body).map_err(|err| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string())
            })?;
            let response = self.handle(request);
            let bytes = encode_binary_response(&response).map_err(|err| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string())
            })?;
            stream.write_all(&(bytes.len() as u32).to_be_bytes())?;
            stream.write_all(&bytes)?;
        }
    }

    fn handle_http_stream(&self, mut stream: TcpStream) -> std::io::Result<()> {
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf)?;
        let body = extract_http_body(&buf);
        let request = decode(body)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
        let response = self.handle(request);
        let bytes = encode_response(&response)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
        let header = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
            bytes.len()
        );
        stream.write_all(header.as_bytes())?;
        stream.write_all(&bytes)?;
        Ok(())
    }
}

fn extract_http_body(bytes: &[u8]) -> &[u8] {
    bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|idx| &bytes[idx + 4..])
        .unwrap_or(bytes)
}

fn map_engine_error(message: &str) -> Response {
    api_error(
        "engine_error",
        message,
        message.contains("retry_after_ms"),
        if message.contains("read mode not ready") {
            "consistency"
        } else {
            "request"
        },
    )
}

fn api_error(code: &str, message: &str, retryable: bool, category: &str) -> Response {
    Response::ApiError(ApiError {
        code: code.to_string(),
        message: message.to_string(),
        retryable,
        category: category.to_string(),
    })
}
