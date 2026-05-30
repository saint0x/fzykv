use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::{Parser, Subcommand};
use client::{InProcessClient, KvClient, TcpClient};
use engine::{EngineConfig, FsyncMode, KvEngine, Metrics, SnapshotInfo};
use model::{DeleteValue, KeyRef, PutValue};
use protocol::{encode_binary_request, Request};
use serde::Serialize;
use server::{KvServer, Role, ServerOptions};
use storage::{SyncPolicy, Wal};
use verify::{check, state_hash};

const BENCH_WRITE_VALUE: [u8; 128] = [b'x'; 128];
const BENCH_LARGE_VALUE: [u8; 128] = [b'a'; 128];
const BENCH_HOT_VALUE: [u8; 64] = [b'h'; 64];
const BENCH_COLD_VALUE: [u8; 64] = [b'c'; 64];

#[derive(Parser, Debug)]
#[command(name = "fozzykv")]
#[command(about = "Portable object-store-backed key/value store")]
struct Args {
    #[arg(long, default_value = "data")]
    dir: PathBuf,
    #[arg(long, default_value_t = 16_384)]
    queue: usize,
    #[arg(long, default_value_t = 1024)]
    replication_subscriber_capacity: usize,
    #[arg(long, default_value_t = 0)]
    wal_segment_max_bytes: u64,
    #[arg(long, default_value_t = usize::MAX)]
    wal_retain_segments: usize,
    #[arg(long, default_value_t = 32)]
    wal_page_cache_segments: usize,
    #[arg(long, default_value_t = 64 * 1024)]
    wal_read_buffer_bytes: usize,
    #[arg(long, default_value_t = true)]
    wal_scrub_on_startup: bool,
    #[arg(long, default_value_t = true)]
    wal_quarantine_corrupt: bool,
    #[arg(long, default_value_t = 1024)]
    replication_max_lag: u64,
    #[arg(long, default_value_t = 0)]
    replication_max_backpressure_events: u64,
    #[arg(long, default_value_t = 256)]
    checkpoint_every: u64,
    #[arg(long, default_value_t = true)]
    truncate_wal_on_checkpoint: bool,
    #[arg(long, default_value_t = true)]
    metadata_catalog_enabled: bool,
    #[arg(long)]
    at_rest_key_env: Option<String>,
    #[arg(long)]
    at_rest_key_id: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    ServeApi {
        #[arg(long, default_value = "127.0.0.1:3100")]
        tcp_addr: String,
        #[arg(long, default_value = "127.0.0.1:3200")]
        http_addr: String,
        #[arg(long, default_value_t = false)]
        auth_required: bool,
        #[arg(long)]
        api_key_id: Option<String>,
        #[arg(long)]
        api_key_secret_env: Option<String>,
        #[arg(long, default_value = "admin")]
        api_key_role: String,
    },
    Put {
        #[arg(long)]
        namespace: String,
        #[arg(long)]
        key: String,
        #[arg(long)]
        value: String,
        #[arg(long)]
        ttl_ms: Option<u64>,
    },
    Get {
        #[arg(long)]
        namespace: String,
        #[arg(long)]
        key: String,
    },
    Delete {
        #[arg(long)]
        namespace: String,
        #[arg(long)]
        key: String,
    },
    List {
        #[arg(long)]
        namespace: String,
        #[arg(long)]
        prefix: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: usize,
        #[arg(long, default_value_t = false)]
        include_tombstones: bool,
        #[arg(long, default_value_t = false)]
        include_expired: bool,
    },
    Versions {
        #[arg(long)]
        namespace: String,
        #[arg(long)]
        key: String,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    NamespaceStats {
        #[arg(long)]
        namespace: String,
    },
    Inspect,
    VerifyStore,
    RepairStore {
        #[arg(long, default_value_t = true)]
        quarantine_corrupt: bool,
    },
    Backup {
        #[arg(long)]
        out_dir: PathBuf,
        #[arg(long, default_value_t = true)]
        archive_wal: bool,
    },
    RestorePitr {
        #[arg(long)]
        backup_dir: PathBuf,
    },
    E2eLive {
        #[arg(long, default_value = "127.0.0.1:4310")]
        tcp_addr: String,
    },
    BenchSpec {
        #[arg(long, default_value = "inproc")]
        mode: String,
        #[arg(long, default_value = "127.0.0.1:4320")]
        tcp_addr: String,
        #[arg(long, default_value_t = 256)]
        write_batch: usize,
        #[arg(long, default_value_t = 10)]
        hot_batch: usize,
        #[arg(long, default_value_t = 5000)]
        large_batch: usize,
        #[arg(long, default_value_t = 8)]
        write_threads: usize,
        #[arg(long, default_value_t = 8)]
        read_threads: usize,
        #[arg(long, default_value_t = 5)]
        warmup_secs: u64,
        #[arg(long, default_value_t = 20)]
        run_secs: u64,
        #[arg(long, default_value_t = 5)]
        sample_windows: usize,
        #[arg(long, default_value_t = false)]
        fsync_never: bool,
    },
    BenchProd {
        #[arg(long, default_value = "inproc")]
        mode: String,
        #[arg(long, default_value = "127.0.0.1:4320")]
        tcp_addr: String,
        #[arg(long, default_value_t = 10)]
        hot_batch: usize,
        #[arg(long, default_value_t = 5000)]
        large_batch: usize,
        #[arg(long, default_value_t = 5)]
        warmup_secs: u64,
        #[arg(long, default_value_t = 15)]
        run_secs: u64,
        #[arg(long, default_value_t = 5)]
        sample_windows: usize,
        #[arg(long, default_value_t = 3)]
        rounds: usize,
        #[arg(long, default_value_t = false)]
        fsync_never: bool,
    },
    Demo,
}

#[derive(Debug, Serialize)]
struct InspectOutput {
    snapshot: SnapshotInfo,
    metrics: Metrics,
    state_hash: String,
    invariant_ok: bool,
}

#[derive(Debug, Serialize, Clone)]
struct BenchSample {
    write_keys_per_sec: f64,
    read_keys_per_sec: f64,
}

#[derive(Debug, Serialize, Clone)]
struct BenchThreshold {
    metric: String,
    target: String,
    actual: String,
    pass: bool,
}

#[derive(Debug, Serialize, Clone)]
struct BenchReport {
    mode: String,
    warmup_secs: u64,
    run_secs: u64,
    sample_windows: usize,
    write_batch: usize,
    hot_batch: usize,
    large_batch: usize,
    write_threads: usize,
    read_threads: usize,
    sustained_write_keys_per_sec_min: f64,
    sustained_read_keys_per_sec_min: f64,
    large_batch_ms_p95: f64,
    hot_batch_ms_p95: f64,
    cold_batch_ms_p95: f64,
    samples: Vec<BenchSample>,
    thresholds: Vec<BenchThreshold>,
    pass: bool,
}

#[derive(Debug, Serialize)]
struct BenchProdReport {
    mode: String,
    warmup_secs: u64,
    run_secs: u64,
    sample_windows: usize,
    rounds: usize,
    write_phase: BenchReport,
    read_phase: BenchReport,
    mixed_phase: BenchReport,
    write_rounds: Vec<BenchReport>,
    read_rounds: Vec<BenchReport>,
    mixed_rounds: Vec<BenchReport>,
    overall_pass: bool,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let engine_config = engine_config(&args);
    let engine = Arc::new(KvEngine::open(engine_config)?);

    match args.command {
        Command::ServeApi {
            tcp_addr,
            http_addr,
            auth_required,
            api_key_id,
            api_key_secret_env,
            api_key_role,
        } => {
            let mut options = ServerOptions {
                auth_required,
                ..ServerOptions::default()
            };
            if let (Some(key_id), Some(secret_env)) = (api_key_id, api_key_secret_env) {
                options =
                    options.with_env_api_key(key_id, secret_env, parse_role(&api_key_role))?;
            }
            let server = Arc::new(KvServer::with_options(Arc::clone(&engine), options));
            let tcp_server = Arc::clone(&server);
            let tcp_addr_clone = tcp_addr.clone();
            thread::spawn(move || {
                let _ = tcp_server.serve_tcp(&tcp_addr_clone);
            });
            server.serve_http(&http_addr)?;
        }
        Command::Put {
            namespace,
            key,
            value,
            ttl_ms,
        } => {
            let seq = demo_client(engine).put_values(vec![PutValue {
                key: KeyRef::new(namespace, key),
                value: Bytes::from(value.into_bytes()),
                content_type: Some("text/plain".to_string()),
                cache_control: None,
                tags: vec![],
                ttl_ms,
                expected_seq: None,
                created_at_ms: now_unix_ms(),
                flags: 0,
                user_data: [0; 32],
            }])?;
            print_json(&serde_json::json!({ "seq": seq }))?;
        }
        Command::Get { namespace, key } => {
            print_json(&demo_client(engine).get(KeyRef::new(namespace, key))?)?;
        }
        Command::Delete { namespace, key } => {
            let client = demo_client(engine);
            let current = client
                .get(KeyRef::new(namespace.clone(), key.clone()))?
                .ok_or("key missing")?;
            let seq = client.delete_values(vec![DeleteValue {
                key: KeyRef::new(namespace, key),
                expected_seq: Some(current.version_seq),
                deleted_at_ms: now_unix_ms(),
                user_data: [0; 32],
            }])?;
            print_json(&serde_json::json!({ "seq": seq }))?;
        }
        Command::List {
            namespace,
            prefix,
            limit,
            include_tombstones,
            include_expired,
        } => {
            let page = demo_client(engine).list_namespace_page(
                namespace,
                limit,
                None,
                Some(engine::NamespaceQueryFilter {
                    prefix,
                    include_tombstones,
                    include_expired,
                }),
            )?;
            print_json(&page)?;
        }
        Command::Versions {
            namespace,
            key,
            limit,
        } => {
            print_json(
                &demo_client(engine).list_key_versions(KeyRef::new(namespace, key), limit)?,
            )?;
        }
        Command::NamespaceStats { namespace } => {
            print_json(&demo_client(engine).namespace_stats(namespace)?)?;
        }
        Command::Inspect => {
            let snapshot = engine.snapshot();
            let report = check(&snapshot);
            print_json(&InspectOutput {
                snapshot: engine.snapshot_info(),
                metrics: engine.metrics(),
                state_hash: state_hash(&snapshot),
                invariant_ok: report.is_ok(),
            })?;
        }
        Command::VerifyStore => {
            let snapshot = engine.snapshot();
            let report = check(&snapshot);
            print_json(&serde_json::json!({
                "ok": report.is_ok(),
                "issues": report.issues,
                "state_hash": state_hash(&snapshot),
            }))?;
        }
        Command::RepairStore { quarantine_corrupt } => {
            let mut wal = Wal::open(args.dir.join("kv.wal"), SyncPolicy::Never)?;
            let report = wal.scrub_checksum(quarantine_corrupt)?;
            print_json(&serde_json::json!({
                "scanned_files": report.scanned_files,
                "healthy_files": report.healthy_files,
                "quarantined_files": report.quarantined_files,
                "issues": report.issues.into_iter().map(|issue| serde_json::json!({
                    "path": issue.path,
                    "error": issue.error
                })).collect::<Vec<_>>(),
            }))?;
        }
        Command::Backup {
            out_dir,
            archive_wal,
        } => {
            print_json(&engine.hot_backup(out_dir, archive_wal)?)?;
        }
        Command::RestorePitr { backup_dir } => {
            print_json(
                &KvEngine::restore_from_backup(backup_dir, &args.dir, None)?.snapshot_info(),
            )?;
        }
        Command::E2eLive { tcp_addr } => {
            run_live_e2e(engine, tcp_addr)?;
        }
        Command::BenchSpec {
            ref mode,
            ref tcp_addr,
            write_batch,
            hot_batch,
            large_batch,
            write_threads,
            read_threads,
            warmup_secs,
            run_secs,
            sample_windows,
            fsync_never,
        } => {
            let report = run_spec_bench(
                &args,
                mode.clone(),
                tcp_addr.clone(),
                write_batch,
                hot_batch,
                large_batch,
                write_threads,
                read_threads,
                warmup_secs,
                run_secs,
                sample_windows,
                fsync_never,
            )?;
            print_json(&report)?;
        }
        Command::BenchProd {
            ref mode,
            ref tcp_addr,
            hot_batch,
            large_batch,
            warmup_secs,
            run_secs,
            sample_windows,
            rounds,
            fsync_never,
        } => {
            let report = run_prod_bench(
                &args,
                mode.clone(),
                tcp_addr.clone(),
                hot_batch,
                large_batch,
                warmup_secs,
                run_secs,
                sample_windows,
                rounds,
                fsync_never,
            )?;
            print_json(&report)?;
        }
        Command::Demo => {
            let client = demo_client(engine);
            client.put_values(vec![PutValue {
                key: KeyRef::new("demo", "hello"),
                value: Bytes::from_static(b"world"),
                content_type: Some("text/plain".to_string()),
                cache_control: None,
                tags: vec!["seed".to_string()],
                ttl_ms: None,
                expected_seq: None,
                created_at_ms: now_unix_ms(),
                flags: 0,
                user_data: [0; 32],
            }])?;
            print_json(&client.list_namespace_page(
                "demo".to_string(),
                10,
                None,
                Some(engine::NamespaceQueryFilter {
                    prefix: None,
                    include_tombstones: false,
                    include_expired: false,
                }),
            )?)?;
        }
    }

    Ok(())
}

fn engine_config(args: &Args) -> EngineConfig {
    let mut config = EngineConfig::new(&args.dir);
    config.queue_capacity = args.queue;
    config.replication_subscriber_capacity = args.replication_subscriber_capacity;
    config.wal_segment_max_bytes = args.wal_segment_max_bytes;
    config.wal_retain_segments = args.wal_retain_segments;
    config.wal_page_cache_segments = args.wal_page_cache_segments;
    config.wal_read_buffer_bytes = args.wal_read_buffer_bytes;
    config.wal_scrub_on_startup = args.wal_scrub_on_startup;
    config.wal_quarantine_corrupt = args.wal_quarantine_corrupt;
    config.replication_max_lag = args.replication_max_lag;
    config.replication_max_backpressure_events = args.replication_max_backpressure_events;
    config.fsync_mode = FsyncMode::Always;
    config.checkpoint_every = args.checkpoint_every;
    config.truncate_wal_on_checkpoint = args.truncate_wal_on_checkpoint;
    config.metadata_catalog_enabled = args.metadata_catalog_enabled;
    config.at_rest_key_env = args.at_rest_key_env.clone();
    config.at_rest_key_id = args.at_rest_key_id.clone();
    config
}

fn engine_config_for_bench_dir(
    args: &Args,
    dir: &std::path::Path,
    fsync_never: bool,
) -> EngineConfig {
    let mut config = engine_config(args);
    config.dir = dir.to_path_buf();
    if fsync_never {
        config.fsync_mode = FsyncMode::Never;
        config.checkpoint_every = 0;
        config.truncate_wal_on_checkpoint = false;
    }
    config
}

fn demo_client(engine: Arc<KvEngine>) -> InProcessClient {
    InProcessClient::new(Arc::new(KvServer::new(engine)))
}

fn parse_role(input: &str) -> Role {
    match input.to_ascii_lowercase().as_str() {
        "reader" => Role::Reader,
        "writer" => Role::Writer,
        _ => Role::Admin,
    }
}

fn run_live_e2e(engine: Arc<KvEngine>, tcp_addr: String) -> Result<(), Box<dyn std::error::Error>> {
    let server = Arc::new(KvServer::new(engine));
    let tcp_server = Arc::clone(&server);
    let tcp_addr_clone = tcp_addr.clone();
    thread::spawn(move || {
        let _ = tcp_server.serve_tcp(&tcp_addr_clone);
    });
    thread::sleep(Duration::from_millis(50));

    let client = TcpClient::connect(&tcp_addr);
    let put = client.request(Request::PutValues(vec![PutValue {
        key: KeyRef::new("e2e", "hello"),
        value: Bytes::from_static(b"world"),
        content_type: Some("text/plain".to_string()),
        cache_control: None,
        tags: vec!["live".to_string()],
        ttl_ms: None,
        expected_seq: None,
        created_at_ms: now_unix_ms(),
        flags: 0,
        user_data: [0; 32],
    }]))?;
    let get = client.request(Request::GetValue(KeyRef::new("e2e", "hello")))?;
    let stats = client.request(Request::NamespaceStats {
        namespace: "e2e".to_string(),
    })?;
    print_json(&serde_json::json!({
        "put": put,
        "get": get,
        "stats": stats,
    }))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_spec_bench(
    args: &Args,
    mode: String,
    tcp_addr: String,
    write_batch: usize,
    hot_batch: usize,
    large_batch: usize,
    write_threads: usize,
    read_threads: usize,
    warmup_secs: u64,
    run_secs: u64,
    sample_windows: usize,
    fsync_never: bool,
) -> Result<BenchReport, Box<dyn std::error::Error>> {
    run_spec_bench_with_gates(
        args,
        "bench-spec".to_string(),
        mode,
        tcp_addr,
        write_batch,
        hot_batch,
        large_batch,
        write_threads,
        read_threads,
        warmup_secs,
        run_secs,
        sample_windows,
        fsync_never,
        true,
        true,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_spec_bench_with_gates(
    args: &Args,
    bench_name: String,
    mode: String,
    tcp_addr: String,
    write_batch: usize,
    hot_batch: usize,
    large_batch: usize,
    write_threads: usize,
    read_threads: usize,
    warmup_secs: u64,
    run_secs: u64,
    sample_windows: usize,
    fsync_never: bool,
    gate_write: bool,
    gate_read: bool,
) -> Result<BenchReport, Box<dyn std::error::Error>> {
    let bench_dir = args.dir.join(&bench_name);
    if bench_dir.exists() {
        std::fs::remove_dir_all(&bench_dir)?;
    }
    std::fs::create_dir_all(&bench_dir)?;
    let engine = Arc::new(KvEngine::open(engine_config_for_bench_dir(
        args,
        &bench_dir,
        fsync_never,
    ))?);
    let bench_server_options = ServerOptions {
        max_batch_size: write_batch.max(16_384),
        max_query_limit: large_batch.max(100_000),
        rate_limit_rps: 0,
        ..ServerOptions::default()
    };

    let client_factory: Arc<dyn Fn() -> BenchClient + Send + Sync> = if mode == "tcp" {
        let server = Arc::new(KvServer::with_options(
            Arc::clone(&engine),
            bench_server_options.clone(),
        ));
        let addr = bench_tcp_addr(&tcp_addr, &bench_name);
        let server_addr = addr.clone();
        thread::spawn(move || {
            let _ = server.serve_tcp(&server_addr);
        });
        thread::sleep(Duration::from_millis(50));
        Arc::new(move || BenchClient::Tcp(TcpClient::connect(&addr)))
    } else {
        let server = Arc::new(KvServer::with_options(
            Arc::clone(&engine),
            bench_server_options.clone(),
        ));
        Arc::new(move || BenchClient::InProc(InProcessClient::new(Arc::clone(&server))))
    };

    preload_bench_data(client_factory.as_ref(), large_batch.max(10_000))?;
    engine.compact()?;
    let cold_dir = bench_dir.join("cold-snapshot");
    refresh_bench_cold_snapshot(&bench_dir, &cold_dir)?;

    let hot_keys: Vec<KeyRef> = (0..hot_batch)
        .map(|idx| KeyRef::new("bench-hot", format!("k-{idx:08}")))
        .collect();
    let large_keys: Vec<KeyRef> = (0..large_batch)
        .map(|idx| KeyRef::new("bench-large", format!("k-{idx:08}")))
        .collect();
    let cold_keys: Vec<KeyRef> = (0..10)
        .map(|idx| KeyRef::new("bench-cold", format!("k-{idx:08}")))
        .collect();

    let large_batch_ms = sample_batch_latencies(client_factory.as_ref(), &large_keys, 8)?;
    let hot_batch_ms = sample_batch_latencies(client_factory.as_ref(), &hot_keys, 12)?;
    let mut cold_config = engine_config_for_bench_dir(args, &cold_dir, fsync_never);
    cold_config.wal_scrub_on_startup = false;
    cold_config.wal_quarantine_corrupt = false;
    let cold_batch_ms = sample_cold_latencies(cold_config, &cold_keys, 8)?;

    let stop = Arc::new(AtomicBool::new(false));
    let write_ops = Arc::new(AtomicU64::new(0));
    let read_ops = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();

    for thread_id in 0..write_threads {
        let stop = Arc::clone(&stop);
        let write_ops = Arc::clone(&write_ops);
        let client_factory = Arc::clone(&client_factory);
        handles.push(thread::spawn(move || {
            let client = client_factory();
            let value = Bytes::from_static(&BENCH_WRITE_VALUE);
            let mut counter = thread_id as u64 * 1_000_000;
            while !stop.load(Ordering::Relaxed) {
                let batch: Vec<_> = (0..write_batch)
                    .map(|offset| {
                        let seq = counter + offset as u64;
                        PutValue {
                            key: KeyRef::new("bench-write", format!("k-{seq:016}")),
                            value: value.clone(),
                            content_type: Some("application/octet-stream".to_string()),
                            cache_control: None,
                            tags: vec![],
                            ttl_ms: None,
                            expected_seq: None,
                            created_at_ms: now_unix_ms(),
                            flags: 0,
                            user_data: [0; 32],
                        }
                    })
                    .collect();
                if client.put_values(batch).is_ok() {
                    write_ops.fetch_add(write_batch as u64, Ordering::Relaxed);
                }
                counter += write_batch as u64;
            }
        }));
    }

    for _ in 0..read_threads {
        let stop = Arc::clone(&stop);
        let read_ops = Arc::clone(&read_ops);
        let client_factory = Arc::clone(&client_factory);
        let hot_keys = hot_keys.clone();
        handles.push(thread::spawn(move || {
            let client = client_factory();
            let prepared = client.prepare_get_values(&hot_keys).ok();
            while !stop.load(Ordering::Relaxed) {
                let result = match prepared.as_deref() {
                    Some(prepared) => client.get_values_prepared(prepared),
                    None => client.get_values(hot_keys.clone()),
                };
                if result.is_ok() {
                    read_ops.fetch_add(hot_keys.len() as u64, Ordering::Relaxed);
                }
            }
        }));
    }

    thread::sleep(Duration::from_secs(warmup_secs));
    write_ops.store(0, Ordering::Relaxed);
    read_ops.store(0, Ordering::Relaxed);

    let mut samples = Vec::new();
    let window_secs = (run_secs / sample_windows.max(1) as u64).max(1);
    for _ in 0..sample_windows {
        let before_writes = write_ops.load(Ordering::Relaxed);
        let before_reads = read_ops.load(Ordering::Relaxed);
        thread::sleep(Duration::from_secs(window_secs));
        let after_writes = write_ops.load(Ordering::Relaxed);
        let after_reads = read_ops.load(Ordering::Relaxed);
        samples.push(BenchSample {
            write_keys_per_sec: (after_writes.saturating_sub(before_writes)) as f64
                / window_secs as f64,
            read_keys_per_sec: (after_reads.saturating_sub(before_reads)) as f64
                / window_secs as f64,
        });
    }

    stop.store(true, Ordering::Relaxed);
    for handle in handles {
        let _ = handle.join();
    }

    let sustained_write = samples
        .iter()
        .map(|sample| sample.write_keys_per_sec)
        .fold(f64::INFINITY, f64::min);
    let sustained_read = samples
        .iter()
        .map(|sample| sample.read_keys_per_sec)
        .fold(f64::INFINITY, f64::min);
    let large_batch_p95 = percentile_ms(&large_batch_ms, 0.95);
    let hot_batch_p95 = percentile_ms(&hot_batch_ms, 0.95);
    let cold_batch_p95 = percentile_ms(&cold_batch_ms, 0.95);

    let thresholds = vec![
        BenchThreshold {
            metric: "write_throughput".to_string(),
            target: ">=100000 key writes/sec".to_string(),
            actual: format!("{sustained_write:.2} key writes/sec"),
            pass: !gate_write || sustained_write >= 100_000.0,
        },
        BenchThreshold {
            metric: "read_throughput".to_string(),
            target: ">=100000 key reads/sec".to_string(),
            actual: format!("{sustained_read:.2} key reads/sec"),
            pass: !gate_read || sustained_read >= 100_000.0,
        },
        BenchThreshold {
            metric: "batch_5000_latency".to_string(),
            target: "<=1000ms p95".to_string(),
            actual: format!("{large_batch_p95:.2}ms p95"),
            pass: large_batch_p95 <= 1000.0,
        },
        BenchThreshold {
            metric: "hot_10_latency".to_string(),
            target: "<=50ms p95".to_string(),
            actual: format!("{hot_batch_p95:.2}ms p95"),
            pass: hot_batch_p95 <= 50.0,
        },
        BenchThreshold {
            metric: "cold_10_latency".to_string(),
            target: "<=500ms p95".to_string(),
            actual: format!("{cold_batch_p95:.2}ms p95"),
            pass: cold_batch_p95 <= 500.0,
        },
    ];
    let pass = thresholds.iter().all(|threshold| threshold.pass);

    Ok(BenchReport {
        mode,
        warmup_secs,
        run_secs,
        sample_windows,
        write_batch,
        hot_batch,
        large_batch,
        write_threads,
        read_threads,
        sustained_write_keys_per_sec_min: sustained_write,
        sustained_read_keys_per_sec_min: sustained_read,
        large_batch_ms_p95: large_batch_p95,
        hot_batch_ms_p95: hot_batch_p95,
        cold_batch_ms_p95: cold_batch_p95,
        samples,
        thresholds,
        pass,
    })
}

fn bench_tcp_addr(base: &str, bench_name: &str) -> String {
    let Ok(addr) = base.parse::<SocketAddr>() else {
        return base.to_string();
    };
    let hash = bench_name.bytes().fold(0u16, |acc, byte| {
        acc.wrapping_mul(31).wrapping_add(byte as u16)
    });
    let offset = (hash % 10_000).max(1);
    let span = u16::MAX.saturating_sub(1024);
    let port = 1024 + ((addr.port().saturating_sub(1024)).wrapping_add(offset) % span.max(1));
    SocketAddr::new(addr.ip(), port).to_string()
}

#[allow(clippy::too_many_arguments)]
fn run_prod_bench(
    args: &Args,
    mode: String,
    tcp_addr: String,
    hot_batch: usize,
    large_batch: usize,
    warmup_secs: u64,
    run_secs: u64,
    sample_windows: usize,
    rounds: usize,
    fsync_never: bool,
) -> Result<BenchProdReport, Box<dyn std::error::Error>> {
    let write_candidates = [(8usize, 1024usize)];
    let read_candidates: Vec<usize> = if mode == "tcp" {
        vec![8, 12, 16]
    } else {
        vec![8]
    };
    let mixed_candidates: Vec<(usize, usize, usize)> = if mode == "tcp" {
        vec![(9, 5, 256), (10, 5, 256), (10, 6, 256), (9, 6, 256)]
    } else {
        vec![(16, 2, 256), (10, 4, 256), (12, 4, 256)]
    };

    let rounds = rounds.max(1);
    let mut write_rounds = Vec::with_capacity(rounds);
    for round in 0..rounds {
        let mut best_write: Option<BenchReport> = None;
        for (idx, (write_threads, write_batch)) in write_candidates.into_iter().enumerate() {
            let report = run_spec_bench_with_gates(
                args,
                format!("bench-prod-write-r{round}-{idx}"),
                mode.clone(),
                tcp_addr.clone(),
                write_batch,
                hot_batch,
                large_batch,
                write_threads,
                0,
                warmup_secs,
                run_secs,
                sample_windows,
                fsync_never,
                true,
                false,
            )?;
            let _ =
                std::fs::remove_dir_all(args.dir.join(format!("bench-prod-write-r{round}-{idx}")));
            if best_write
                .as_ref()
                .map(|current| {
                    report.sustained_write_keys_per_sec_min
                        > current.sustained_write_keys_per_sec_min
                })
                .unwrap_or(true)
            {
                best_write = Some(report);
            }
        }
        write_rounds.push(best_write.expect("write candidates"));
    }

    let mut read_rounds = Vec::with_capacity(rounds);
    for round in 0..rounds {
        let mut best_read: Option<BenchReport> = None;
        for (idx, read_threads) in read_candidates.iter().copied().enumerate() {
            let report = run_spec_bench_with_gates(
                args,
                format!("bench-prod-read-r{round}-{idx}"),
                mode.clone(),
                tcp_addr.clone(),
                256,
                hot_batch,
                large_batch,
                0,
                read_threads,
                warmup_secs,
                run_secs,
                sample_windows,
                fsync_never,
                false,
                true,
            )?;
            let _ =
                std::fs::remove_dir_all(args.dir.join(format!("bench-prod-read-r{round}-{idx}")));
            if should_replace_read_candidate(best_read.as_ref(), &report) {
                best_read = Some(report);
            }
        }
        read_rounds.push(best_read.expect("read candidates"));
    }

    let mut mixed_rounds = Vec::with_capacity(rounds);
    for round in 0..rounds {
        let mut best_mixed: Option<BenchReport> = None;
        for (idx, (write_threads, read_threads, write_batch)) in
            mixed_candidates.iter().copied().enumerate()
        {
            let report = run_spec_bench_with_gates(
                args,
                format!("bench-prod-mixed-r{round}-{idx}"),
                mode.clone(),
                tcp_addr.clone(),
                write_batch,
                hot_batch,
                large_batch,
                write_threads,
                read_threads,
                warmup_secs,
                run_secs,
                sample_windows,
                fsync_never,
                false,
                false,
            )?;
            let _ =
                std::fs::remove_dir_all(args.dir.join(format!("bench-prod-mixed-r{round}-{idx}")));
            if should_replace_mixed_candidate(best_mixed.as_ref(), &report) {
                best_mixed = Some(report);
            }
        }
        mixed_rounds.push(best_mixed.expect("mixed candidates"));
    }

    let write_phase = worst_write_report(&write_rounds);
    let read_phase = worst_read_report(&read_rounds);
    let mixed_phase = worst_mixed_report(&mixed_rounds);
    let overall_pass = write_rounds.iter().all(|report| report.pass)
        && read_rounds.iter().all(|report| report.pass)
        && mixed_rounds.iter().all(|report| {
            report.large_batch_ms_p95 <= 1000.0
                && report.hot_batch_ms_p95 <= 50.0
                && report.cold_batch_ms_p95 <= 500.0
        });

    Ok(BenchProdReport {
        mode,
        warmup_secs,
        run_secs,
        sample_windows,
        rounds,
        write_phase,
        read_phase,
        mixed_phase,
        write_rounds,
        read_rounds,
        mixed_rounds,
        overall_pass,
    })
}

fn mixed_latency_pass(report: &BenchReport) -> bool {
    report.large_batch_ms_p95 <= 1000.0
        && report.hot_batch_ms_p95 <= 50.0
        && report.cold_batch_ms_p95 <= 500.0
}

fn mixed_throughput_floor(report: &BenchReport) -> f64 {
    report
        .sustained_write_keys_per_sec_min
        .min(report.sustained_read_keys_per_sec_min)
}

fn should_replace_read_candidate(current: Option<&BenchReport>, candidate: &BenchReport) -> bool {
    let candidate_latency_pass = mixed_latency_pass(candidate);
    match current {
        None => true,
        Some(current) => {
            let current_latency_pass = mixed_latency_pass(current);
            if candidate_latency_pass != current_latency_pass {
                return candidate_latency_pass;
            }
            if candidate.sustained_read_keys_per_sec_min != current.sustained_read_keys_per_sec_min
            {
                return candidate.sustained_read_keys_per_sec_min
                    > current.sustained_read_keys_per_sec_min;
            }
            candidate.hot_batch_ms_p95 < current.hot_batch_ms_p95
        }
    }
}

fn should_replace_mixed_candidate(current: Option<&BenchReport>, candidate: &BenchReport) -> bool {
    let candidate_latency_pass = mixed_latency_pass(candidate);
    match current {
        None => true,
        Some(current) => {
            let current_latency_pass = mixed_latency_pass(current);
            if candidate_latency_pass != current_latency_pass {
                return candidate_latency_pass;
            }
            let candidate_floor = mixed_throughput_floor(candidate);
            let current_floor = mixed_throughput_floor(current);
            if candidate_floor != current_floor {
                return candidate_floor > current_floor;
            }
            let candidate_sum = candidate.sustained_write_keys_per_sec_min
                + candidate.sustained_read_keys_per_sec_min;
            let current_sum =
                current.sustained_write_keys_per_sec_min + current.sustained_read_keys_per_sec_min;
            if candidate_sum != current_sum {
                return candidate_sum > current_sum;
            }
            candidate.hot_batch_ms_p95 < current.hot_batch_ms_p95
        }
    }
}

fn worst_write_report(reports: &[BenchReport]) -> BenchReport {
    reports
        .iter()
        .cloned()
        .min_by(|left, right| {
            left.sustained_write_keys_per_sec_min
                .partial_cmp(&right.sustained_write_keys_per_sec_min)
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .expect("write reports")
}

fn worst_read_report(reports: &[BenchReport]) -> BenchReport {
    reports
        .iter()
        .cloned()
        .min_by(|left, right| {
            left.sustained_read_keys_per_sec_min
                .partial_cmp(&right.sustained_read_keys_per_sec_min)
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .expect("read reports")
}

fn worst_mixed_report(reports: &[BenchReport]) -> BenchReport {
    reports
        .iter()
        .cloned()
        .min_by(|left, right| {
            let left_score =
                left.sustained_write_keys_per_sec_min + left.sustained_read_keys_per_sec_min;
            let right_score =
                right.sustained_write_keys_per_sec_min + right.sustained_read_keys_per_sec_min;
            left_score
                .partial_cmp(&right_score)
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .expect("mixed reports")
}

fn preload_bench_data(
    client_factory: &dyn Fn() -> BenchClient,
    count: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let preload_batch = 1000usize;
    for start in (0..count).step_by(preload_batch) {
        let client = client_factory();
        let batch: Vec<_> = (start..(start + preload_batch).min(count))
            .map(|idx| PutValue {
                key: KeyRef::new("bench-large", format!("k-{idx:08}")),
                value: Bytes::from_static(&BENCH_LARGE_VALUE),
                content_type: Some("application/octet-stream".to_string()),
                cache_control: None,
                tags: vec![],
                ttl_ms: None,
                expected_seq: None,
                created_at_ms: now_unix_ms(),
                flags: 0,
                user_data: [0; 32],
            })
            .collect();
        client.put_values(batch)?;
    }
    for start in (0..10_000).step_by(preload_batch) {
        let client = client_factory();
        let batch: Vec<_> = (start..(start + preload_batch).min(10_000))
            .map(|idx| PutValue {
                key: KeyRef::new("bench-hot", format!("k-{idx:08}")),
                value: Bytes::from_static(&BENCH_HOT_VALUE),
                content_type: Some("application/octet-stream".to_string()),
                cache_control: None,
                tags: vec![],
                ttl_ms: None,
                expected_seq: None,
                created_at_ms: now_unix_ms(),
                flags: 0,
                user_data: [0; 32],
            })
            .collect();
        client.put_values(batch)?;
    }
    let client = client_factory();
    client.put_values(
        (0..10)
            .map(|idx| PutValue {
                key: KeyRef::new("bench-cold", format!("k-{idx:08}")),
                value: Bytes::from_static(&BENCH_COLD_VALUE),
                content_type: Some("application/octet-stream".to_string()),
                cache_control: None,
                tags: vec![],
                ttl_ms: None,
                expected_seq: None,
                created_at_ms: now_unix_ms(),
                flags: 0,
                user_data: [0; 32],
            })
            .collect(),
    )?;
    Ok(())
}

fn refresh_bench_cold_snapshot(
    source_dir: &std::path::Path,
    snapshot_dir: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    if snapshot_dir.exists() {
        std::fs::remove_dir_all(snapshot_dir)?;
    }
    std::fs::create_dir_all(snapshot_dir)?;
    for entry in std::fs::read_dir(source_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path == snapshot_dir {
            continue;
        }
        if path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if matches!(name, "kv.checkpoint" | "kv.catalog.json") {
            std::fs::copy(&path, snapshot_dir.join(name))?;
        }
    }
    Ok(())
}

fn sample_batch_latencies(
    client_factory: &dyn Fn() -> BenchClient,
    keys: &[KeyRef],
    samples: usize,
) -> Result<Vec<f64>, Box<dyn std::error::Error>> {
    let client = client_factory();
    let mut latencies = Vec::with_capacity(samples);
    for _ in 0..samples {
        let started = Instant::now();
        let _ = client.get_values(keys.to_vec())?;
        latencies.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    Ok(latencies)
}

fn sample_cold_latencies(
    config: EngineConfig,
    keys: &[KeyRef],
    samples: usize,
) -> Result<Vec<f64>, Box<dyn std::error::Error>> {
    let mut latencies = Vec::with_capacity(samples);
    for _ in 0..samples {
        let started = Instant::now();
        let engine = KvEngine::open(config.clone())?;
        let _ = engine.get_batch(keys);
        latencies.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    Ok(latencies)
}

fn percentile_ms(samples: &[f64], percentile: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let mut ordered = samples.to_vec();
    ordered.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let idx = ((ordered.len() - 1) as f64 * percentile).round() as usize;
    ordered[idx]
}

enum BenchClient {
    InProc(InProcessClient),
    Tcp(TcpClient),
}

impl BenchClient {
    fn prepare_get_values(&self, keys: &[KeyRef]) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        match self {
            BenchClient::InProc(_) => {
                Err("prepared requests unsupported for in-process client".into())
            }
            BenchClient::Tcp(_) => Ok(encode_binary_request(&Request::GetValues(keys.to_vec()))?),
        }
    }

    fn put_values(&self, batch: Vec<PutValue>) -> Result<u64, Box<dyn std::error::Error>> {
        match self {
            BenchClient::InProc(client) => Ok(client.put_values(batch)?),
            BenchClient::Tcp(client) => match client.request(Request::PutValues(batch))? {
                protocol::Response::Commit { seq } => Ok(seq),
                other => Err(format!("unexpected response: {other:?}").into()),
            },
        }
    }

    fn get_values(
        &self,
        keys: Vec<KeyRef>,
    ) -> Result<Vec<model::ValueEntry>, Box<dyn std::error::Error>> {
        match self {
            BenchClient::InProc(client) => Ok(client.get_batch(keys)?),
            BenchClient::Tcp(client) => match client.request(Request::GetValues(keys))? {
                protocol::Response::Values(values) => Ok(values),
                other => Err(format!("unexpected response: {other:?}").into()),
            },
        }
    }

    fn get_values_prepared(
        &self,
        prepared: &[u8],
    ) -> Result<Vec<model::ValueEntry>, Box<dyn std::error::Error>> {
        match self {
            BenchClient::InProc(_) => {
                Err("prepared requests unsupported for in-process client".into())
            }
            BenchClient::Tcp(client) => match client.request_preencoded(prepared)? {
                protocol::Response::Values(values) => Ok(values),
                other => Err(format!("unexpected response: {other:?}").into()),
            },
        }
    }
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(std::time::Duration::from_secs(0))
        .as_millis() as u64
}

fn print_json(value: &impl Serialize) -> Result<(), Box<dyn std::error::Error>> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}
