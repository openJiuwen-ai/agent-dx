//! Real Redis fault fixture; gates only the first connection unless opted in.
use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, UnixStream},
    sync::Notify,
    task::JoinHandle,
};

// Report each complete reply on a connection with one outstanding EVAL.
const NOTIFY_EVAL: u8 = 3;

#[derive(Default)]
pub struct Gate {
    // 1 stalls responses after Redis has executed; 2 stalls outgoing commands.
    mode: AtomicU8,
    pub mutation_seen: AtomicBool,
    mutation_filter: Mutex<Option<&'static [u8]>>,
    // Matching outgoing EVALs allowed through before the gate stalls.
    stall_skip: AtomicUsize,
    // Hide an upstream close until the next command reaches the old socket.
    pub hold_disconnect: AtomicBool,
    pub commands: Mutex<Vec<Vec<u8>>>,
    pub reached: Notify,
    pub mutations: Mutex<Vec<Vec<Vec<u8>>>>,
    pub response_bytes: AtomicU64,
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
        let mut size = match reader.read(&mut buffer).await {
            Ok(0) | Err(_) => {
                while gate.hold_disconnect.load(Ordering::Acquire) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                break;
            }
            Ok(size) => size,
        };
        let report = gate.mode.load(Ordering::Acquire) == NOTIFY_EVAL
            && gate.mutation_seen.swap(false, Ordering::AcqRel);
        if report {
            // A socket read can split a small lease reply across packets.
            while let Err(error) = redis::parse_redis_value(&buffer[..size]) {
                assert!(error.is_io_error(), "invalid Redis reply: {error}");
                let n = reader.read(&mut buffer[size..]).await.unwrap();
                assert_ne!(n, 0, "incomplete or oversized EVAL reply");
                size += n;
            }
        }
        if direction == 1 {
            gate.response_bytes
                .fetch_add(size as u64, Ordering::Relaxed);
        }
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
        if report {
            gate.reached.notify_one();
        }
    }
}
async fn forward_commands<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    reader: R,
    mut writer: W,
    gate: Arc<Gate>,
    argument_limit: usize,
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
        let mut arguments = Vec::with_capacity(count);
        for index in 0..count {
            let mut header = String::new();
            if reader.read_line(&mut header).await.is_err() {
                return;
            }
            let size: usize = header.strip_prefix('$').unwrap().trim().parse().unwrap();
            assert!(
                size <= argument_limit,
                "Redis fixture argument exceeds configured limit"
            );
            let mut bytes = vec![0; size + 2];
            if reader.read_exact(&mut bytes).await.is_err() {
                return;
            }
            if index == 0 {
                eval = &bytes[..size] == b"EVAL";
                gate.commands.lock().unwrap().push(bytes[..size].to_vec());
            }
            arguments.push(bytes[..size].to_vec());
            frame.extend_from_slice(header.as_bytes());
            frame.extend_from_slice(&bytes);
        }
        if eval {
            gate.mutations.lock().unwrap().push(arguments);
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
            let skip = gate.stall_skip.load(Ordering::Acquire);
            if skip > 0 {
                gate.stall_skip.store(skip - 1, Ordering::Release);
            } else {
                gate.mutation_seen.store(true, Ordering::Release);
                if gate.mode.load(Ordering::Acquire) == 2 {
                    gate.reached.notify_one();
                    while gate.mode.load(Ordering::Acquire) == 2 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
            }
        }
        if writer.write_all(&frame).await.is_err() {
            break;
        }
    }
}
impl Proxy {
    #[allow(dead_code)] // Individual test targets use different connection scopes.
    pub async fn new(upstream: &str) -> Self {
        Self::new_with_argument_limit(upstream, 1024 * 1024 - 1).await
    }
    #[allow(dead_code)] // Individual test targets use different argument limits.
    pub async fn new_with_argument_limit(upstream: &str, argument_limit: usize) -> Self {
        Self::connect(upstream, argument_limit, false).await
    }
    /// Process tests have separate lease, storage and monitoring connections.
    /// Share the selected-command gate across them without gating other commands.
    #[allow(dead_code)] // Only the process ST uses the shared connection scope.
    pub async fn all_connections(upstream: &str) -> Self {
        Self::connect(upstream, 1024 * 1024 - 1, true).await
    }
    async fn connect(upstream: &str, argument_limit: usize, all_connections: bool) -> Self {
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
                let gate = if first || all_connections {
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
                    argument_limit,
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
    #[allow(dead_code)] // Individual test targets use different fault modes.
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
    #[allow(dead_code)] // Only process takeover tests gate a specific outgoing EVAL.
    pub fn hold_matching_command(&self, fragment: &'static [u8]) {
        *self.gate.mutation_filter.lock().unwrap() = Some(fragment);
        self.gate.stall_skip.store(0, Ordering::Release);
        self.stall_mutation(2);
    }
    /// Hold the first matching outgoing EVAL after allowing `skip` matches to
    /// pass through.
    #[allow(dead_code)]
    pub fn hold_matching_command_after(&self, fragment: &'static [u8], skip: usize) {
        *self.gate.mutation_filter.lock().unwrap() = Some(fragment);
        self.gate.stall_skip.store(skip, Ordering::Release);
        self.stall_mutation(2);
    }
    /// Only for small, sequential EVALs on an established connection.
    #[allow(dead_code)] // Only standby tests count individual EVAL replies.
    pub fn notify_eval_replies(&self) {
        self.stall_mutation(NOTIFY_EVAL);
    }
    /// Hold the reply to the first EVAL containing this argument fragment.
    pub fn hold_matching_response(&self, fragment: &'static [u8]) {
        assert!(!fragment.is_empty());
        *self.gate.mutation_filter.lock().unwrap() = Some(fragment);
        self.gate.stall_skip.store(0, Ordering::Release);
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
