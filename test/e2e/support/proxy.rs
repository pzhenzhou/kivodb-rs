//! Bounded HTTP/1 test proxy. It forwards signed requests to real S3, then
//! discards selected responses only after the backend has replied.
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    None,
    LoseNextPut,
    HideCommittedPut,
    HoldNextPut,
}
struct State {
    fault: Fault,
    table: bool,
    reached: bool,
    released: bool,
}
pub struct Proxy {
    pub endpoint: String,
    state: Arc<(Mutex<State>, Condvar)>,
    stopped: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    puts: Arc<AtomicUsize>,
}
impl Proxy {
    pub fn start(upstream: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let state = Arc::new((
            Mutex::new(State {
                fault: Fault::None,
                table: false,
                reached: false,
                released: false,
            }),
            Condvar::new(),
        ));
        let stopped = Arc::new(AtomicBool::new(false));
        let puts = Arc::new(AtomicUsize::new(0));
        let control = state.clone();
        let stop = stopped.clone();
        let count = puts.clone();
        let thread = std::thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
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
        }
    }

    pub fn arm(&self, fault: Fault) {
        *self.state.0.lock().unwrap() = State {
            fault,
            table: false,
            reached: false,
            released: false,
        };
        self.puts.store(0, Ordering::Release);
    }

    pub fn arm_table(&self, fault: Fault) {
        self.arm(fault);
        self.state.0.lock().unwrap().table = true;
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

    pub fn release(&self) {
        let mut state = self.state.0.lock().unwrap();
        state.released = true;
        self.state.1.notify_all();
    }
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.release();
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
    let current = if state.0.lock().unwrap().table {
        request_path.contains("/rust-v1/tables/") && request_path.contains("/CURRENT.json")
    } else {
        request_path.contains("/rust-v1/catalog/CURRENT.json")
    };
    let put = text.starts_with("PUT ") && current;
    let get = text.starts_with("GET ") && current;
    if get && state.0.lock().unwrap().fault == Fault::HideCommittedPut {
        client.write_all(
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )?;
        return Ok(());
    }
    let request_body = body(&mut client, text)?;
    let mut server = TcpStream::connect(upstream)?;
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
    let response_body = body(&mut server, response_text)?;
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
            Fault::None => {}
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
