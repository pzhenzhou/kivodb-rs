//! Controlled HTTP responses through the real S3Store and query retry owner.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::{QueryReads, ReadRetry};
use crate::common::config::{ObjectLimits, ReadRetryConfig, S3Config};
use crate::domain::error::EngineError;
use crate::object_store::{
    ObjectError, ObjectIdentity, ObjectKey, ReadTarget, RetryQuota, S3Credentials, S3Store,
};
use crate::query::tests;
use crate::storage::analytics::read::ObjectRangeSource;
use crate::storage::analytics::{ByteRange, ObjectKind, ObjectRef};

const MODEL: &[u8] = b"0123456789abcdef";
const KEY: &str = "rust-analytics-1/checkpoint/http/data-0";

#[derive(Clone, Copy)]
enum Reply {
    Whole,
    IgnoreRange,
    WrongRange,
}
struct State {
    requests: Vec<String>,
    reply: Reply,
    stopped: bool,
}
/// The lock protects the response mode, observed requests, and stop flag.
struct Control {
    state: Mutex<State>,
    stopped: Condvar,
}
struct Endpoint {
    address: String,
    control: Arc<Control>,
    worker: Option<JoinHandle<()>>,
}
impl Endpoint {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let control = Arc::new(Control {
            state: Mutex::new(State {
                requests: Vec::new(),
                reply: Reply::Whole,
                stopped: false,
            }),
            stopped: Condvar::new(),
        });
        let worker_control = control.clone();
        // One bounded blocking worker owns the listener and every accepted socket.
        let worker = thread::Builder::new().name("range-http-fixture".into()).spawn(move || {
            loop {
                let (mut stream, _) = listener.accept().unwrap();
                if worker_control.state.lock().unwrap().stopped {
                    break;
                }
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let mut header = Vec::new();
                while !header.ends_with(b"\r\n\r\n") {
                    let mut byte = [0];
                    stream.read_exact(&mut byte).unwrap();
                    header.push(byte[0]);
                    assert!(header.len() <= 65536);
                }
                let text = String::from_utf8(header).unwrap().to_ascii_lowercase();
                let reply = {
                    let mut state = worker_control.state.lock().unwrap();
                    state.requests.push(text);
                    state.reply
                };
                let status = match reply {
                    Reply::WrongRange => "206 Partial Content",
                    _ => "200 OK",
                };
                write!(stream, "HTTP/1.1 {status}\r\nContent-Length: {}\r\nETag: \"fixture\"\r\nLast-Modified: Sat, 07 Nov 2026 00:00:00 GMT\r\nConnection: close\r\n", MODEL.len()).unwrap();
                if matches!(reply, Reply::WrongRange) {
                    stream
                        .write_all(b"Content-Range: bytes 4-8/16\r\n")
                        .unwrap();
                }
                stream.write_all(b"\r\n").unwrap();
                if matches!(reply, Reply::Whole) {
                    stream.write_all(MODEL).unwrap();
                } else {
                    // No body can arrive until the test has observed the error
                    // and drops the endpoint. This is a barrier, not a time check.
                    let state = worker_control.state.lock().unwrap();
                    let (state, timeout) = worker_control
                        .stopped
                        .wait_timeout_while(state, Duration::from_secs(30), |state| !state.stopped)
                        .unwrap();
                    assert!(
                        !timeout.timed_out(),
                        "client waited for a rejected response body"
                    );
                    if state.stopped {
                        break;
                    }
                }
            }
        }).unwrap();
        Self {
            address,
            control,
            worker: Some(worker),
        }
    }

    fn store(&self) -> Arc<S3Store> {
        Arc::new(
            S3Store::new(
                &S3Config {
                    bucket: "range-tests".into(),
                    prefix: String::new(),
                    region: "us-east-1".into(),
                    endpoint: format!("http://{}", self.address),
                    force_path_style: true,
                },
                ObjectLimits::default(),
                Some(S3Credentials {
                    access_key: "test".into(),
                    secret_key: "test".into(),
                    token: None,
                }),
            )
            .unwrap(),
        )
    }

    fn arm(&self, reply: Reply) {
        let mut state = self.control.state.lock().unwrap();
        state.reply = reply;
        state.requests.clear();
    }
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        self.control.state.lock().unwrap().stopped = true;
        self.control.stopped.notify_all();
        // Wake accept when the worker is between requests.
        drop(TcpStream::connect(&self.address));
        self.worker.take().unwrap().join().unwrap();
    }
}

async fn pin(store: &S3Store) -> ObjectIdentity {
    store
        .read(
            ReadTarget::Latest(ObjectKey::new(KEY).unwrap()),
            MODEL.len(),
        )
        .await
        .unwrap()
        .identity
}

#[tokio::test]
async fn b1_4_ignored_range_is_terminal_before_body() {
    for reply in [Reply::IgnoreRange, Reply::WrongRange] {
        let endpoint = Endpoint::new();
        let store = endpoint.store();
        let pin = pin(&store).await;
        let object = Arc::new(
            ObjectRef::new(
                pin.key.as_str().into(),
                pin.version.0.clone(),
                pin.length,
                pin.sha256,
                ObjectKind::Data,
            )
            .unwrap(),
        );
        endpoint.arm(reply);
        let reads = QueryReads {
            source: Arc::new(ObjectRangeSource::new(store.clone())),
            retry: Arc::new(ReadRetry::new(
                ReadRetryConfig {
                    attempts: 3,
                    total: Duration::from_secs(10),
                    backoff_base: Duration::from_millis(1),
                    backoff_max: Duration::from_millis(2),
                },
                Arc::new(RetryQuota::default()),
            )),
            registration: tests::registration(),
            concurrency: 1,
        };
        let result = reads
            .read(&object, ByteRange::new(3, 6, pin.length).unwrap())
            .await;
        match reply {
            Reply::IgnoreRange => assert!(matches!(result,
                Err(EngineError::Object(ObjectError::Unsupported(reason))) if reason == "S3 endpoint ignored Range")),
            Reply::WrongRange => assert!(matches!(
                result,
                Err(EngineError::Object(ObjectError::Unclassified {
                    writing: false,
                    ..
                }))
            )),
            Reply::Whole => unreachable!(),
        }
        let requests = endpoint.control.state.lock().unwrap().requests.clone();
        assert_eq!(
            requests.len(),
            1,
            "ReadRetry and transport must not retry terminal errors"
        );
        assert!(requests[0].contains("\r\nrange: bytes=3-8\r\n"));
        assert!(requests[0].contains("\r\nif-match: \"fixture\"\r\n"));
        let sample = store.transport_sample();
        assert_eq!(sample.get, 2);
        assert_eq!(sample.get_body_bytes, MODEL.len() as u64);
        assert_eq!(sample.sdk_transport_retries, 0);
        store.close().await;
    }
}

#[tokio::test]
async fn b1_4_whole_object_omits_range_and_accepts_200() {
    let endpoint = Endpoint::new();
    let store = endpoint.store();
    let pin = pin(&store).await;
    endpoint.arm(Reply::Whole);
    assert_eq!(
        store
            .read_range(&pin, 0, pin.length, MODEL.len())
            .await
            .unwrap()
            .as_ref(),
        MODEL
    );
    for (start, end) in [(0, 0), (8, 7), (0, 17), (u64::MAX, u64::MAX)] {
        assert!(matches!(
            store.read_range(&pin, start, end, MODEL.len()).await,
            Err(ObjectError::InvalidInput(_))
        ));
    }
    assert!(matches!(
        store.read_range(&pin, 0, pin.length, MODEL.len() - 1).await,
        Err(ObjectError::ResourceExhausted)
    ));
    let sample = store.transport_sample();
    assert_eq!(sample.get, 2);
    assert_eq!(sample.get_body_bytes, 2 * MODEL.len() as u64);
    assert_eq!(sample.body_errors, 0);
    let requests = endpoint.control.state.lock().unwrap().requests.clone();
    assert_eq!(requests.len(), 1);
    assert!(!requests[0].contains("\r\nrange:"));
    assert!(requests[0].contains("\r\nif-match: \"fixture\"\r\n"));
    store.close().await;
}
