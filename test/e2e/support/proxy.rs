//! Bounded HTTP/1 test proxy. It forwards signed requests to real S3, then
//! discards selected responses only after the backend has replied.
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    None,
    LoseNextPut,
    LoseNextDelete,
    HideCommittedPut,
    HoldNextPut,
    HoldBeforePut,
}
struct Window {
    prefix: String,
    exact: bool,
    suffix: Option<String>,
    methods: Vec<String>,
    status: Option<u16>,
    until: Instant,
}
struct State {
    window: Option<Window>,
    hits: usize,
    rejected_gets: usize,
    forwarded: usize,
    fault: Fault,
    table: bool,
    object: Option<String>,
    reached: bool,
    released: bool,
    hold_epoch: u64,
    released_epoch: u64,
}
pub struct Proxy {
    pub endpoint: String,
    state: Arc<(Mutex<State>, Condvar)>,
    stopped: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    puts: Arc<AtomicUsize>,
    paused: Arc<AtomicBool>,
    pause_ack: Arc<AtomicBool>,
}
impl Proxy {
    pub fn start(upstream: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let state = Arc::new((
            Mutex::new(State {
                window: None,
                hits: 0,
                rejected_gets: 0,
                forwarded: 0,
                fault: Fault::None,
                table: false,
                object: None,
                reached: false,
                released: false,
                hold_epoch: 0,
                released_epoch: 0,
            }),
            Condvar::new(),
        ));
        let stopped = Arc::new(AtomicBool::new(false));
        let puts = Arc::new(AtomicUsize::new(0));
        let control = state.clone();
        let stop = stopped.clone();
        let count = puts.clone();
        let paused = Arc::new(AtomicBool::new(false));
        let pause_ack = Arc::new(AtomicBool::new(false));
        let pause = paused.clone();
        let ack = pause_ack.clone();
        let thread = std::thread::spawn(move || {
            let mut listener = Some(listener);
            let mut workers: Vec<JoinHandle<()>> = Vec::new();
            while !stop.load(Ordering::Acquire) {
                let mut i = 0;
                while i < workers.len() {
                    if workers[i].is_finished() {
                        workers.swap_remove(i).join().unwrap();
                    } else {
                        i += 1;
                    }
                }
                if pause.load(Ordering::Acquire) {
                    listener.take();
                    ack.store(true, Ordering::Release);
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                }
                if listener.is_none() {
                    let l = TcpListener::bind(addr).unwrap();
                    l.set_nonblocking(true).unwrap();
                    listener = Some(l);
                }
                ack.store(false, Ordering::Release);
                match listener.as_ref().unwrap().accept() {
                    Ok((stream, _)) => {
                        if workers.len() >= 64 {
                            drop(stream);
                            continue;
                        }
                        let upstream = upstream.clone();
                        let control = control.clone();
                        let count = count.clone();
                        workers.push(std::thread::spawn(move || {
                            if let Err(error) = forward(stream, &upstream, control, count) {
                                eprintln!("proxy forwarding failed: {error}");
                            }
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(2))
                    }
                    Err(e) => panic!("proxy accept: {e}"),
                }
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
        Self {
            endpoint: format!("http://{addr}"),
            state,
            stopped,
            thread: Some(thread),
            puts,
            paused,
            pause_ack,
        }
    }

    pub fn arm(&self, fault: Fault) {
        let mut state = self.state.0.lock().unwrap();
        let (hold_epoch, released_epoch) = (state.hold_epoch, state.released_epoch);
        *state = State {
            window: None,
            hits: 0,
            rejected_gets: 0,
            forwarded: 0,
            fault,
            table: false,
            object: None,
            reached: false,
            released: false,
            hold_epoch,
            released_epoch,
        };
        self.puts.store(0, Ordering::Release);
    }

    pub fn arm_table(&self, fault: Fault) {
        self.arm(fault);
        self.state.0.lock().unwrap().table = true;
    }

    pub fn arm_object(&self, suffix: &str, fault: Fault) {
        self.arm(fault);
        self.state.0.lock().unwrap().object = Some(suffix.into());
    }

    pub fn window(
        &self,
        prefix: String,
        exact: bool,
        methods: &[&str],
        status: Option<u16>,
        duration: Duration,
    ) {
        let mut s = self.state.0.lock().unwrap();
        s.window = Some(Window {
            prefix,
            exact,
            suffix: None,
            methods: methods.iter().map(|m| (*m).into()).collect(),
            status,
            until: Instant::now() + duration,
        });
        s.hits = 0;
        s.rejected_gets = 0;
        s.forwarded = 0;
        s.reached = false;
        s.released = false;
    }

    /// Match a publication-independent prefix and one artifact role suffix.
    #[allow(dead_code)] // Shared fixture users select different fault scenarios.
    pub fn window_suffix(
        &self,
        prefix: String,
        suffix: &str,
        methods: &[&str],
        status: Option<u16>,
        duration: Duration,
    ) {
        self.window(prefix, false, methods, status, duration);
        self.state.0.lock().unwrap().window.as_mut().unwrap().suffix = Some(suffix.into());
    }

    pub fn counts(&self) -> (usize, usize, usize) {
        let s = self.state.0.lock().unwrap();
        (s.hits, s.rejected_gets, s.forwarded)
    }

    pub async fn pause_endpoint(&self, paused: bool) {
        self.paused.store(paused, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.pause_ack.load(Ordering::Acquire) != paused {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    pub fn writes(&self) -> usize {
        self.puts.load(Ordering::Acquire)
    }

    pub async fn reached(&self) {
        let state = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let lock = state.0.lock().unwrap();
            let (lock, result) = state
                .1
                .wait_timeout_while(lock, Duration::from_secs(10), |s| !s.reached)
                .unwrap();
            assert!(
                !result.timed_out() && lock.reached,
                "request did not reach proxy"
            );
        })
        .await
        .unwrap();
    }

    pub fn release_hold(&self) {
        let mut s = self.state.0.lock().unwrap();
        s.released = true;
        s.released_epoch = s.released_epoch.saturating_add(1).min(s.hold_epoch);
        drop(s);
        self.state.1.notify_all();
    }

    pub fn end_window(&self) {
        self.state.0.lock().unwrap().window = None;
    }

    pub fn release(&self) {
        self.end_window();
        self.release_hold();
    }
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.state.0.lock().unwrap().released_epoch = u64::MAX;
        self.release();
        self.state.0.lock().unwrap().released_epoch = u64::MAX;
        self.state.1.notify_all();
        self.stopped.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}
fn headers(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    while !out.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        out.push(byte[0]);
        if out.len() > 65536 {
            return Err(std::io::Error::other("header limit"));
        }
    }
    Ok(out)
}
fn length(header: &str) -> usize {
    header
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse().unwrap())
        })
        .unwrap_or(0)
}
fn body(stream: &mut TcpStream, header: &str) -> std::io::Result<Vec<u8>> {
    if header
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut out = Vec::new();
        loop {
            let mut line = Vec::new();
            while !line.ends_with(b"\r\n") {
                let mut b = [0];
                stream.read_exact(&mut b)?;
                line.push(b[0]);
            }
            let size =
                usize::from_str_radix(std::str::from_utf8(&line).unwrap().trim(), 16).unwrap();
            if size > 64 << 20 || out.len() + size > 64 << 20 {
                return Err(std::io::Error::other("body limit"));
            }
            out.extend_from_slice(&line);
            let mut chunk = vec![0; size + 2];
            stream.read_exact(&mut chunk)?;
            out.extend_from_slice(&chunk);
            if size == 0 {
                return Ok(out);
            }
        }
    }
    let size = length(header);
    if size > 64 << 20 {
        return Err(std::io::Error::other("body limit"));
    }
    let mut body = vec![0; size];
    stream.read_exact(&mut body)?;
    Ok(body)
}
fn forward(
    mut client: TcpStream,
    upstream: &str,
    state: Arc<(Mutex<State>, Condvar)>,
    count: Arc<AtomicUsize>,
) -> std::io::Result<()> {
    // Accepted sockets can inherit the nonblocking listener mode on Darwin.
    // Each connection has its own bounded blocking worker.
    client.set_nonblocking(false)?;
    client.set_read_timeout(Some(Duration::from_secs(10)))?;
    client.set_write_timeout(Some(Duration::from_secs(10)))?;
    let request = headers(&mut client)?;
    let text = std::str::from_utf8(&request).unwrap();
    let request_path = text.lines().next().unwrap();
    let target = state.0.lock().unwrap().object.clone();
    let current = if let Some(suffix) = target {
        request_path
            .split_whitespace()
            .nth(1)
            .is_some_and(|path| path.ends_with(&suffix))
    } else if state.0.lock().unwrap().table {
        request_path.contains("/rust-v1/tables/") && request_path.contains("/CURRENT.json")
    } else {
        request_path.contains("/rust-v1/catalog/CURRENT.json")
    };
    let parts: Vec<_> = request_path.split_whitespace().collect();
    {
        let mut lock = state.0.lock().unwrap();
        if let Some(window) = &lock.window {
            let matches = if window.exact {
                parts[1] == window.prefix
            } else {
                parts[1].starts_with(&window.prefix)
            };
            if matches
                && window
                    .suffix
                    .as_ref()
                    .is_none_or(|suffix| parts[1].ends_with(suffix))
                && window.methods.iter().any(|m| m == parts[0])
                && Instant::now() < window.until
            {
                let status = window.status;
                lock.hits += 1;
                lock.rejected_gets += usize::from(parts[0] == "GET");
                lock.reached = true;
                state.1.notify_all();
                drop(lock);
                if let Some(status) = status {
                    write!(
                        client,
                        "HTTP/1.1 {status} Injected\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )?;
                } else {
                    client.shutdown(Shutdown::Both)?;
                }
                return Ok(());
            }
        }
    }
    let put = text.starts_with("PUT ") && current;
    let get = text.starts_with("GET ") && current;
    if get && state.0.lock().unwrap().fault == Fault::HideCommittedPut {
        client.write_all(
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )?;
        return Ok(());
    }
    let request_body = body(&mut client, text)?;
    if put {
        let mut lock = state.0.lock().unwrap();
        if lock.fault == Fault::HoldBeforePut {
            lock.fault = Fault::None; // Only this original request is held; fence traffic passes.
            lock.reached = true;
            lock.hold_epoch += 1;
            let epoch = lock.hold_epoch;
            state.1.notify_all();
            let (_lock, timeout) = state
                .1
                .wait_timeout_while(lock, Duration::from_secs(10), |s| s.released_epoch < epoch)
                .unwrap();
            if timeout.timed_out() {
                return Err(std::io::Error::other("pre-dispatch hold expired"));
            }
        }
    }
    let mut server = TcpStream::connect(upstream)?;
    state.0.lock().unwrap().forwarded += 1;
    server.set_read_timeout(Some(Duration::from_secs(10)))?;
    server.write_all(&request)?;
    server.write_all(&request_body)?;
    let response = headers(&mut server)?;
    let response_text = std::str::from_utf8(&response).unwrap();
    if !response_text.starts_with("HTTP/1.1 2") {
        eprintln!(
            "proxy backend status: {}",
            response_text.lines().next().unwrap_or("missing")
        );
    }
    // HEAD describes the object's length but carries no response body.
    let response_body = if text.starts_with("HEAD ") {
        Vec::new()
    } else {
        body(&mut server, response_text)?
    };
    if text.starts_with("DELETE ") && current {
        let mut lock = state.0.lock().unwrap();
        if lock.fault == Fault::LoseNextDelete {
            assert!(response_text.starts_with("HTTP/1.1 2"));
            lock.fault = Fault::None;
            lock.reached = true;
            state.1.notify_all();
            client.shutdown(Shutdown::Both)?;
            return Ok(());
        }
    }
    if put {
        count.fetch_add(1, Ordering::AcqRel);
        let mut lock = state.0.lock().unwrap();
        match lock.fault {
            Fault::LoseNextPut => {
                assert!(response_text.starts_with("HTTP/1.1 200"));
                lock.fault = Fault::None;
                lock.reached = true;
                state.1.notify_all();
                client.shutdown(Shutdown::Both)?;
                return Ok(());
            }
            Fault::HideCommittedPut => {
                lock.reached = true;
                state.1.notify_all();
                client.shutdown(Shutdown::Both)?;
                return Ok(());
            }
            Fault::HoldNextPut => {
                assert!(response_text.starts_with("HTTP/1.1 200"));
                lock.reached = true;
                state.1.notify_all();
                let (mut lock, timeout) = state
                    .1
                    .wait_timeout_while(lock, Duration::from_secs(10), |s| !s.released)
                    .unwrap();
                assert!(!timeout.timed_out(), "held response not released");
                lock.fault = Fault::None;
            }
            Fault::None | Fault::HoldBeforePut | Fault::LoseNextDelete => {}
        }
    }
    let mut lines = response_text
        .split("\r\n")
        .filter(|line| !line.is_empty() && !line.to_ascii_lowercase().starts_with("connection:"))
        .collect::<Vec<_>>()
        .join("\r\n");
    lines.push_str("\r\nConnection: close\r\n\r\n");
    client.write_all(lines.as_bytes())?;
    client.write_all(&response_body)?;
    Ok(())
}

#[test]
fn fault_window_and_endpoint_pause_are_pre_forward() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let proxy = Proxy::start("127.0.0.1:1".into());
        proxy.window(
            "/selected".into(),
            true,
            &["PUT", "GET", "HEAD"],
            Some(429),
            Duration::from_secs(10),
        );
        let address = proxy.endpoint.trim_start_matches("http://").to_owned();
        let request_address = address.clone();
        tokio::task::spawn_blocking(move || {
            for method in ["PUT", "GET", "HEAD"] {
                let mut c = TcpStream::connect(&request_address).unwrap();
                write!(
                    c,
                    "{method} /selected HTTP/1.1\r\nHost: test\r\nContent-Length: 0\r\n\r\n"
                )
                .unwrap();
                assert!(
                    String::from_utf8(headers(&mut c).unwrap())
                        .unwrap()
                        .starts_with("HTTP/1.1 429")
                );
            }
        })
        .await
        .unwrap();
        assert_eq!(proxy.counts(), (3, 1, 0));
        proxy.pause_endpoint(true).await;
        assert_eq!(
            TcpStream::connect(&address).unwrap_err().kind(),
            std::io::ErrorKind::ConnectionRefused
        );
        proxy.pause_endpoint(false).await;
        assert!(TcpStream::connect(&address).is_ok());
    });
}
