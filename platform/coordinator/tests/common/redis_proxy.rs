//! Connection-scoped real Redis fault fixture. Later connections remain healthy.
use std::sync::{
    atomic::{AtomicBool, AtomicU8, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, UnixStream},
    sync::Notify,
    task::JoinHandle,
};
#[derive(Default)]
pub struct Gate {
    // 1 stalls responses after Redis has executed; 2 stalls outgoing commands.
    mode: AtomicU8,
    pub mutation_seen: AtomicBool,
    mutation_filter: Mutex<Option<&'static [u8]>>,
    // Hide an upstream close until the next command reaches the old socket.
    pub hold_disconnect: AtomicBool,
    pub commands: Mutex<Vec<Vec<u8>>>,
    pub reached: Notify,
}
pub struct Proxy {
    pub url: String,
    pub gate: Arc<Gate>,
    listener: JoinHandle<()>,
    pub tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}
async fn forward<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    mut reader: R,
    mut writer: W,
    gate: Arc<Gate>,
    direction: u8,
) {
    let mut buffer = [0; 8192];
    loop {
        let size = match reader.read(&mut buffer).await {
            Ok(0) | Err(_) => {
                while gate.hold_disconnect.load(Ordering::Acquire) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                break;
            }
            Ok(size) => size,
        };
        if gate.mode.load(Ordering::Acquire) == direction
            && gate.mutation_seen.load(Ordering::Acquire)
        {
            gate.reached.notify_one();
            while gate.mode.load(Ordering::Acquire) == direction {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        if writer.write_all(&buffer[..size]).await.is_err() {
            break;
        }
    }
}
async fn forward_commands<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    reader: R,
    mut writer: W,
    gate: Arc<Gate>,
) {
    let mut reader = BufReader::new(reader);
    loop {
        let mut header = String::new();
        if !matches!(reader.read_line(&mut header).await, Ok(n) if n > 0) {
            break;
        }
        let count: usize = header.strip_prefix('*').unwrap().trim().parse().unwrap();
        let mut frame = header.into_bytes();
        let mut eval = false;
        for index in 0..count {
            let mut header = String::new();
            if reader.read_line(&mut header).await.is_err() {
                return;
            }
            let size: usize = header.strip_prefix('$').unwrap().trim().parse().unwrap();
            assert!(size < 1024 * 1024);
            let mut bytes = vec![0; size + 2];
            if reader.read_exact(&mut bytes).await.is_err() {
                return;
            }
            if index == 0 {
                eval = &bytes[..size] == b"EVAL";
                gate.commands.lock().unwrap().push(bytes[..size].to_vec());
            }
            frame.extend_from_slice(header.as_bytes());
            frame.extend_from_slice(&bytes);
        }
        gate.hold_disconnect.store(false, Ordering::Release);
        if eval
            && gate.mode.load(Ordering::Acquire) != 0
            && gate
                .mutation_filter
                .lock()
                .unwrap()
                .is_none_or(|needle| frame.windows(needle.len()).any(|part| part == needle))
        {
            gate.mutation_seen.store(true, Ordering::Release);
            if gate.mode.load(Ordering::Acquire) == 2 {
                gate.reached.notify_one();
                while gate.mode.load(Ordering::Acquire) == 2 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
        if writer.write_all(&frame).await.is_err() {
            break;
        }
    }
}
impl Proxy {
    pub async fn new(upstream: &str) -> Self {
        let socket = upstream.strip_prefix("redis+unix://").unwrap().to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}/", listener.local_addr().unwrap());
        let gate = Arc::new(Gate::default());
        let first_gate = gate.clone();
        let tasks = Arc::new(Mutex::new(Vec::new()));
        let connections = tasks.clone();
        let listener = tokio::spawn(async move {
            let mut first = true;
            loop {
                let (client, _) = listener.accept().await.unwrap();
                let server = UnixStream::connect(&socket).await.unwrap();
                let gate = if first {
                    first_gate.clone()
                } else {
                    Arc::new(Gate::default())
                };
                first = false;
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                let mut tasks = connections.lock().unwrap();
                tasks.push(tokio::spawn(forward_commands(
                    client_read,
                    server_write,
                    gate.clone(),
                )));
                tasks.push(tokio::spawn(forward(server_read, client_write, gate, 1)));
            }
        });
        Self {
            url,
            gate,
            listener,
            tasks,
        }
    }
    pub fn stall(&self, direction: u8) {
        self.gate
            .mutation_seen
            .store(direction == 1, Ordering::Release);
        self.gate.mode.store(direction, Ordering::Release);
    }
    pub fn stall_mutation(&self, direction: u8) {
        self.gate.mutation_seen.store(false, Ordering::Release);
        self.gate.mode.store(direction, Ordering::Release);
    }
    /// Hold the reply to the first EVAL containing this argument fragment.
    pub fn hold_matching_response(&self, fragment: &'static [u8]) {
        assert!(!fragment.is_empty());
        *self.gate.mutation_filter.lock().unwrap() = Some(fragment);
        self.stall_mutation(1);
    }
    pub fn release(&self) {
        self.gate.hold_disconnect.store(false, Ordering::Release);
        self.gate.mode.store(0, Ordering::Release);
    }
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.release();
        self.listener.abort();
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
    }
}
