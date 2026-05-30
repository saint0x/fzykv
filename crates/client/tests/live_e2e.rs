use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use client::TcpClient;
use engine::{EngineConfig, KvEngine};
use model::{KeyRef, PutValue};
use protocol::{Request, Response};
use server::KvServer;

fn temp_dir() -> std::path::PathBuf {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time")
        .as_nanos();
    std::env::temp_dir().join(format!("fozzykv-live-e2e-{ts}"))
}

fn put(namespace: &str, key: &str, value: &[u8], ts: u64) -> PutValue {
    PutValue {
        key: KeyRef::new(namespace, key),
        value: Bytes::copy_from_slice(value),
        content_type: Some("application/octet-stream".to_string()),
        cache_control: None,
        tags: vec!["e2e".to_string()],
        ttl_ms: None,
        expected_seq: None,
        created_at_ms: ts,
        flags: 0,
        user_data: [0; 32],
    }
}

#[test]
fn tcp_e2e_put_get_and_namespace_stats_work() {
    let dir = temp_dir();
    let engine = Arc::new(KvEngine::open(EngineConfig::new(&dir)).expect("engine"));
    let server = Arc::new(KvServer::new(engine));
    let port = 43000
        + (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_millis()
            % 1000) as u16;
    let addr = format!("127.0.0.1:{port}");
    let server_addr = addr.clone();
    thread::spawn(move || {
        let _ = server.serve_tcp(&server_addr);
    });
    thread::sleep(Duration::from_millis(50));

    let client = TcpClient::connect(&addr);
    let put_response = client
        .request(Request::PutValues(vec![put("e2e", "hello", b"world", 1)]))
        .expect("put response");
    assert!(matches!(put_response, Response::Commit { .. }));

    let get_response = client
        .request(Request::GetValue(KeyRef::new("e2e", "hello")))
        .expect("get response");
    match get_response {
        Response::Value(Some(value)) => assert_eq!(&value.value[..], b"world"),
        other => panic!("unexpected get response: {other:?}"),
    }

    let stats_response = client
        .request(Request::NamespaceStats {
            namespace: "e2e".to_string(),
        })
        .expect("stats response");
    match stats_response {
        Response::NamespaceStats(stats) => {
            assert_eq!(stats.namespace, "e2e");
            assert_eq!(stats.live_keys, 1);
            assert_eq!(stats.versions, 1);
        }
        other => panic!("unexpected stats response: {other:?}"),
    }
}
