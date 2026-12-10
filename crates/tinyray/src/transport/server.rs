use super::*;

#[derive(Clone)]
pub struct ServerConfig {
    pub listen: String,
    pub identity: String,
    pub ownership: Option<Arc<AtomicBool>>,
    pub worker_threads: usize,
}

impl ServerConfig {
    pub fn new(listen: impl Into<String>, identity: impl Into<String>) -> Self {
        Self {
            listen: listen.into(),
            identity: identity.into(),
            ownership: None,
            worker_threads: 4,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ServerStats {
    pub calls: u64,
    pub failed: u64,
    pub in_flight: usize,
    pub peak_in_flight: usize,
    pub busy_ms: u64,
    pub connections: usize,
    pub frames_in_flight: usize,
    pub small_frame_bytes: usize,
    pub bulk_frame_bytes: usize,
}

pub struct Server {
    pid: u32,
    pub(super) runtime: Option<Arc<RuntimeOwner>>,
    listener: Option<Arc<TcpListener>>,
    state: Arc<ServerState>,
    endpoint: String,
}

tokio::task_local! {
    pub(crate) static SERVING: usize;
}

struct ServerState {
    identity: String,
    service: Arc<dyn Service>,
    ownership: Option<Arc<AtomicBool>>,
    counters: Arc<ServerCounters>,
    closed: AtomicBool,
    shutdown: Notify,
    listener_failure: Mutex<ListenerFailure>,
    finished: Arc<(Mutex<bool>, Condvar)>,
    drained: Notify,
    // Only the parent takes this gate, to exclude fd reuse during shutdown().
    fd_gate: Mutex<()>,
    inherited_connections: FdTable,
    abandoned: AtomicBool,
}

#[derive(Default)]
struct ServerCounters {
    small_frame_bytes: Arc<AtomicUsize>,
    bulk_frame_bytes: Arc<AtomicUsize>,
    calls: AtomicU64,
    connections: AtomicUsize,
    frames_in_flight: AtomicUsize,
    failed: AtomicU64,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    busy_ns: AtomicU64,
}

impl Server {
    pub fn start(config: ServerConfig, service: Arc<dyn Service>) -> Result<Self, CallError> {
        RpcRuntime::new(config.worker_threads)?.start_server(config, service)
    }

    pub fn start_on(
        handle: &tokio::runtime::Handle,
        config: ServerConfig,
        service: Arc<dyn Service>,
    ) -> Result<Self, CallError> {
        Self::start_inner(config, service, handle.clone(), None)
    }

    pub(super) fn start_inner(
        config: ServerConfig,
        service: Arc<dyn Service>,
        handle: tokio::runtime::Handle,
        runtime: Option<Arc<RuntimeOwner>>,
    ) -> Result<Self, CallError> {
        let std_listener = bind_tcp_listener(&config.listen)
            .map_err(|error| CallError::NotDelivered(error.to_string()))?;
        let endpoint = std_listener
            .local_addr()
            .map_err(|error| CallError::NotDelivered(error.to_string()))?
            .to_string();
        let listener = {
            let _entered = handle.enter();
            TcpListener::from_std(std_listener)
                .map_err(|error| CallError::NotDelivered(error.to_string()))?
        };
        let state = Arc::new(ServerState {
            identity: config.identity,
            service,
            ownership: config.ownership,
            counters: Arc::new(ServerCounters::default()),
            closed: AtomicBool::new(false),
            shutdown: Notify::new(),
            listener_failure: Mutex::default(),
            finished: Arc::new((Mutex::new(false), Condvar::new())),
            drained: Notify::new(),
            fd_gate: Mutex::new(()),
            inherited_connections: FdTable::new(),
            abandoned: AtomicBool::new(false),
        });
        let listener = Arc::new(listener);
        let accepting = accept_loop(state.clone(), listener.clone());
        // A handler may request shutdown without waiting for itself. Keep an
        // owned runtime alive until the accept loop has drained those handlers.
        let keep_alive = runtime.clone();
        handle.spawn(async move {
            accepting.await;
            drop(keep_alive);
        });
        Ok(Self {
            pid: std::process::id(),
            runtime,
            listener: Some(listener),
            state,
            endpoint,
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn methods(&self) -> &[String] {
        self.state.service.methods()
    }

    pub fn stats(&self) -> ServerStats {
        let counters = &self.state.counters;
        ServerStats {
            calls: counters.calls.load(Ordering::Relaxed),
            failed: counters.failed.load(Ordering::Relaxed),
            in_flight: counters.in_flight.load(Ordering::Relaxed),
            peak_in_flight: counters.peak_in_flight.load(Ordering::Relaxed),
            busy_ms: counters.busy_ns.load(Ordering::Relaxed) / 1_000_000,
            connections: counters.connections.load(Ordering::Relaxed),
            frames_in_flight: counters.frames_in_flight.load(Ordering::Relaxed),
            small_frame_bytes: counters.small_frame_bytes.load(Ordering::Relaxed),
            bulk_frame_bytes: counters.bulk_frame_bytes.load(Ordering::Relaxed),
        }
    }

    #[doc(hidden)]
    pub fn begin_close(&self) {
        if std::process::id() != self.pid {
            self.close_inherited_sockets();
        } else {
            self.state.begin_close(self.listener.as_deref());
        }
    }

    #[doc(hidden)]
    pub async fn wait_drained(&self) {
        let drained = self.state.drained.notified();
        if !*self.state.finished.0.lock().unwrap() {
            drained.await;
        }
    }

    #[doc(hidden)]
    pub fn drain(&self) {
        self.begin_close();
        if std::process::id() != self.pid {
            return;
        }
        self.drain_handle().wait();
    }

    /// Stop serving and drain active requests. In this server's own dispatch
    /// task, initiate shutdown instead: the accept loop drains after it returns.
    pub fn close(&mut self) {
        if std::process::id() != self.pid {
            self.abandon();
            return;
        }
        self.drain();
        self.listener.take();
        self.runtime.take();
    }

    #[doc(hidden)]
    pub fn close_inherited_sockets(&self) -> bool {
        if self.pid == std::process::id() || self.state.abandoned.swap(true, Ordering::AcqRel) {
            return false;
        }
        #[cfg(unix)]
        if let Some(listener) = &self.listener {
            unsafe { libc::close(listener.as_raw_fd()) };
        }
        self.state.inherited_connections.close_all();
        true
    }

    pub fn abandon(&mut self) {
        if self.pid == std::process::id() {
            return;
        }
        self.close_inherited_sockets();
        // Neither the reactor nor the listener may drop in the child: the
        // fd number was closed above and may already have been reused.
        if let Some(listener) = self.listener.take() {
            std::mem::forget(listener);
        }
        if let Some(runtime) = self.runtime.take() {
            std::mem::forget(runtime);
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.pid != std::process::id() {
            self.abandon();
        } else if self.runtime.is_some() {
            self.close();
        } else {
            // A borrowed runtime may be running on this very thread.
            self.begin_close();
        }
    }
}

mod listener;
pub(crate) use listener::ServerDrain;
use listener::{accept_loop, ListenerFailure};

struct Flight {
    counters: Arc<ServerCounters>,
    started: Instant,
    answered: bool,
}

impl Flight {
    fn new(counters: Arc<ServerCounters>) -> Self {
        let current = counters.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        counters
            .peak_in_flight
            .fetch_max(current, Ordering::Relaxed);
        Self {
            counters,
            started: Instant::now(),
            answered: false,
        }
    }

    fn answered(&mut self, failed: bool) {
        self.counters.calls.fetch_add(1, Ordering::Relaxed);
        if failed {
            self.counters.failed.fetch_add(1, Ordering::Relaxed);
        }
        self.answered = true;
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        if !self.answered {
            self.counters.calls.fetch_add(1, Ordering::Relaxed);
            self.counters.failed.fetch_add(1, Ordering::Relaxed);
        }
        self.counters.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.counters.busy_ns.fetch_add(
            self.started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }
}

struct ServerConnection {
    writer: AsyncMutex<Option<OwnedWriteHalf>>,
    closed: AtomicBool,
    shutdown: Notify,
    requests: Mutex<HashMap<String, CancellationToken>>,
}

impl ServerConnection {
    fn new(writer: OwnedWriteHalf) -> Self {
        Self {
            writer: AsyncMutex::new(Some(writer)),
            closed: AtomicBool::new(false),
            shutdown: Notify::new(),
            requests: Mutex::default(),
        }
    }

    async fn write(&self, reply: RpcReply) {
        let frame = encode_message(&reply, usize::MAX);
        drop(reply);
        self.write_prepared(frame, None).await;
    }

    async fn write_prepared(&self, frame: Result<Vec<u8>, FrameError>, active: Option<&str>) {
        let frame = match frame {
            Ok(frame) => frame,
            Err(error) => {
                eprintln!("tinyray RPC reply encoding failed: {error}");
                self.close();
                return;
            }
        };
        let mut slot = self.writer.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let Some(mut writer) = slot.take() else {
            return;
        };
        if let Some(id) = active {
            // Once this writer has the stream, a reused ID's reply cannot
            // overtake ours. Retire before the peer can observe our frame.
            self.requests.lock().unwrap().remove(id);
        }
        let shutdown = self.shutdown.notified();
        let written = !self.closed.load(Ordering::Acquire)
            && tokio::select! {
                _ = shutdown => false,
                result = write_frame_bytes(&mut writer, &frame, usize::MAX) => result.is_ok(),
            };
        if written {
            *slot = Some(writer);
        } else {
            // Never put a possibly partial frame's stream back into service.
            self.close();
        }
    }

    fn request_active(&self, id: &str) -> bool {
        self.requests.lock().unwrap().contains_key(id)
    }

    fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            let requests = self.requests.lock().unwrap();
            for token in requests.values() {
                token.cancel();
            }
            drop(requests);
            self.shutdown.notify_waiters();
        }
    }
}

enum ServerConnectionEvent {
    Ready(std::io::Result<()>),
    Joined(Option<Result<(), tokio::task::JoinError>>),
    Shutdown,
}

struct ServerReader {
    state: Arc<ServerState>,
    reader: OwnedReadHalf,
}

impl ServerReader {
    fn new(state: Arc<ServerState>, reader: OwnedReadHalf) -> Self {
        state.counters.connections.fetch_add(1, Ordering::Relaxed);
        #[cfg(unix)]
        state
            .inherited_connections
            .register(reader.as_ref().as_raw_fd());
        Self { state, reader }
    }
}

impl Drop for ServerReader {
    fn drop(&mut self) {
        self.state
            .counters
            .connections
            .fetch_sub(1, Ordering::Relaxed);
        #[cfg(unix)]
        {
            let _guard = self.state.fd_gate.lock().unwrap();
            self.state
                .inherited_connections
                .unregister(self.reader.as_ref().as_raw_fd());
        }
    }
}

async fn serve_connection(mut tracked: ServerReader, writer: OwnedWriteHalf) {
    let state = &tracked.state;
    let reader = &mut tracked.reader;
    let connection = Arc::new(ServerConnection::new(writer));
    let mut requests = JoinSet::new();
    loop {
        while let Some(joined) = requests.try_join_next() {
            if joined.is_err() {
                connection.close();
                break;
            }
        }
        let server_shutdown = state.shutdown.notified();
        let peer_shutdown = connection.shutdown.notified();
        tokio::pin!(server_shutdown, peer_shutdown);
        if state.closed.load(Ordering::Acquire) || connection.closed.load(Ordering::Acquire) {
            break;
        }
        let mut first = [0u8; 1];
        let event = tokio::select! {
            _ = &mut server_shutdown => ServerConnectionEvent::Shutdown,
            _ = &mut peer_shutdown => ServerConnectionEvent::Shutdown,
            joined = requests.join_next(), if !requests.is_empty() => ServerConnectionEvent::Joined(joined),
            ready = reader.readable() => ServerConnectionEvent::Ready(ready),
        };
        match event {
            ServerConnectionEvent::Shutdown => break,
            ServerConnectionEvent::Joined(Some(Ok(()))) => {
                continue;
            }
            ServerConnectionEvent::Joined(Some(Err(_))) => {
                connection.close();
                break;
            }
            ServerConnectionEvent::Joined(None) => continue,
            ServerConnectionEvent::Ready(Err(error)) => {
                connection
                    .write(RpcReply::error(
                        "",
                        RpcStatus::MalformedProtocol,
                        "ProtocolError",
                        error.to_string(),
                    ))
                    .await;
                break;
            }
            ServerConnectionEvent::Ready(Ok(())) => match reader.try_read(&mut first) {
                Ok(0) => break,
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(error) => {
                    connection
                        .write(RpcReply::error(
                            "",
                            RpcStatus::MalformedProtocol,
                            "ProtocolError",
                            error.to_string(),
                        ))
                        .await;
                    break;
                }
            },
        }
        let frame = tokio::select! {
            _ = server_shutdown => break,
            _ = peer_shutdown => break,
            frame = read_server_frame_after_first(
                reader,
                first[0],
                &state.counters,
            ) => frame,
        };
        let frame = match frame {
            Ok(frame) => frame,
            Err(error) => {
                connection
                    .write(RpcReply::error(
                        "",
                        RpcStatus::MalformedProtocol,
                        "ProtocolError",
                        error.to_string(),
                    ))
                    .await;
                break;
            }
        };
        let header: RpcRequestHeader = match decode_message(&frame.bytes) {
            Ok(header) => header,
            Err(error) => {
                connection
                    .write(RpcReply::error(
                        "",
                        RpcStatus::MalformedProtocol,
                        "ProtocolError",
                        error.to_string(),
                    ))
                    .await;
                break;
            }
        };
        let request = match decode_server_request(&frame.bytes) {
            Ok(request) => request,
            Err(error) => {
                connection
                    .write(RpcReply::error(
                        header.request_id,
                        RpcStatus::MalformedProtocol,
                        "ProtocolError",
                        error.to_string(),
                    ))
                    .await;
                break;
            }
        };
        drop(frame.bytes);
        let input_bytes = frame.accounting;
        if let Err(error) = validate_request(&request) {
            connection
                .write(RpcReply::error(
                    request.request_id,
                    RpcStatus::MalformedProtocol,
                    "ProtocolError",
                    error,
                ))
                .await;
            break;
        }
        if connection.request_active(&request.request_id) {
            connection
                .write(RpcReply::error(
                    request.request_id,
                    RpcStatus::MalformedProtocol,
                    "ProtocolError",
                    "request id is already in flight",
                ))
                .await;
            break;
        }
        if request.target != state.identity {
            connection
                .write(RpcReply::error(
                    request.request_id,
                    RpcStatus::Fenced,
                    "Fenced",
                    format!("{} is served here, not {}", state.identity, request.target),
                ))
                .await;
            continue;
        }
        if request.operation == RpcOperation::Call
            && request
                .method
                .as_ref()
                .is_none_or(|method| !state.service.methods().contains(method))
        {
            connection
                .write(RpcReply::error(
                    request.request_id,
                    RpcStatus::MethodNotFound,
                    "AttributeError",
                    "method is not advertised",
                ))
                .await;
            continue;
        }
        if state
            .ownership
            .as_ref()
            .is_some_and(|owned| !owned.load(Ordering::Acquire))
        {
            connection
                .write(RpcReply::error(
                    request.request_id,
                    RpcStatus::Fenced,
                    "Fenced",
                    "the member is held by a later tenure",
                ))
                .await;
            continue;
        }
        let token = CancellationToken::default();
        {
            let mut requests = connection.requests.lock().unwrap();
            if connection.closed.load(Ordering::Acquire) {
                break;
            }
            requests.insert(request.request_id.clone(), token.clone());
        }
        let state_for_request = state.clone();
        let connection_for_request = connection.clone();
        requests.spawn(async move {
            let request_id = request.request_id.clone();
            let mut flight = Flight::new(state_for_request.counters.clone());
            let context = CallContext {
                caller: Arc::from(request.caller),
                caller_seated: request.caller_seated,
                request_id: Arc::from(request_id.clone()),
                target: Arc::from(request.target),
                cancellation: token,
            };
            let request = ServiceRequest {
                context,
                operation: request.operation,
                method: request.method,
                batch_len: request.batch_len,
                payload: request.payload,
            };
            let response = SERVING
                .scope(Arc::as_ptr(&state_for_request) as usize, async {
                    let service = &state_for_request.service;
                    match &state_for_request.ownership {
                        Some(owned) => {
                            service
                                .dispatch_checked(request, &|| {
                                    crate::ServiceError::check_ownership(owned)
                                })
                                .await
                        }
                        None => service.dispatch(request).await,
                    }
                })
                .await;
            let mut reply = RpcReply {
                protocol: RPC_PROTOCOL,
                request_id: request_id.clone(),
                status: response.status,
                batch_index: response.batch_index,
                completed: response.completed,
                error: response.error,
                payload: response.payload,
            };
            let prepared = match encode_message(&reply, usize::MAX) {
                Ok(frame) => Ok(frame),
                Err(error) => {
                    reply = RpcReply::error(
                        &request_id,
                        RpcStatus::Internal,
                        "ReplyError",
                        error.to_string(),
                    );
                    encode_message(&reply, usize::MAX)
                }
            };
            flight.answered(prepared.is_err() || reply.status != RpcStatus::Success);
            drop(reply);
            drop(input_bytes);
            drop(flight);
            connection_for_request
                .write_prepared(prepared, Some(&request_id))
                .await;
        });
    }
    connection.close();
    connection.writer.lock().await.take();
    while requests.join_next().await.is_some() {}
}

struct InputFrame {
    bytes: Vec<u8>,
    accounting: InputFrameBytes,
}

struct InputFrameBytes {
    counter: Arc<AtomicUsize>,
    length: usize,
}

impl InputFrameBytes {
    fn track(counters: &ServerCounters, length: usize) -> Self {
        let counter = if length <= SMALL_FRAME_MAX_BYTES {
            &counters.small_frame_bytes
        } else {
            &counters.bulk_frame_bytes
        };
        counter.fetch_add(length, Ordering::Relaxed);
        Self {
            counter: counter.clone(),
            length,
        }
    }
}

impl Drop for InputFrameBytes {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.length, Ordering::Relaxed);
    }
}

struct ReceivingFrame(Arc<ServerCounters>);

impl Drop for ReceivingFrame {
    fn drop(&mut self) {
        self.0.frames_in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn read_server_frame_after_first<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    first: u8,
    counters: &Arc<ServerCounters>,
) -> Result<InputFrame, FrameError> {
    counters.frames_in_flight.fetch_add(1, Ordering::Relaxed);
    let _receiving = ReceivingFrame(counters.clone());
    let mut prefix = [0u8; 4];
    prefix[0] = first;
    let mut received = 1;
    while received < prefix.len() {
        let count = reader.read(&mut prefix[received..]).await?;
        if count == 0 {
            return Err(FrameError::TruncatedPrefix { received });
        }
        received += count;
    }
    let length = u32::from_be_bytes(prefix) as usize;
    if length == 0 {
        return Err(FrameError::EmptyFrame);
    }
    let accounting = InputFrameBytes::track(counters, length);
    let bytes = read_frame_body(reader, length).await?;
    Ok(InputFrame { bytes, accounting })
}

#[derive(Deserialize)]
struct BorrowedRpcRequest<'a> {
    #[serde(rename = "v")]
    protocol: u16,
    #[serde(rename = "id")]
    request_id: String,
    #[serde(rename = "from")]
    caller: String,
    #[serde(default)]
    caller_seated: Option<bool>,
    #[serde(rename = "to")]
    target: String,
    #[serde(rename = "op")]
    operation: RpcOperation,
    #[serde(default)]
    method: Option<String>,
    #[serde(rename = "batch", default)]
    batch_len: Option<usize>,
    #[serde(borrow, rename = "body", with = "serde_bytes")]
    payload: &'a [u8],
}

struct ServerRpcRequest {
    protocol: u16,
    request_id: String,
    caller: String,
    caller_seated: Option<bool>,
    target: String,
    operation: RpcOperation,
    method: Option<String>,
    batch_len: Option<usize>,
    payload: Arc<[u8]>,
}

fn decode_server_request(bytes: &[u8]) -> Result<ServerRpcRequest, FrameError> {
    let request: BorrowedRpcRequest<'_> =
        rmp_serde::from_slice(bytes).map_err(|error| FrameError::Decode(error.to_string()))?;
    Ok(ServerRpcRequest {
        protocol: request.protocol,
        request_id: request.request_id,
        caller: request.caller,
        caller_seated: request.caller_seated,
        target: request.target,
        operation: request.operation,
        method: request.method,
        batch_len: request.batch_len,
        payload: Arc::from(request.payload),
    })
}

fn validate_request(request: &ServerRpcRequest) -> Result<(), String> {
    if request.protocol != RPC_PROTOCOL {
        return Err(format!(
            "method RPC protocol {} is unsupported; this build speaks {}",
            request.protocol, RPC_PROTOCOL
        ));
    }
    if request.request_id.is_empty()
        || !request
            .request_id
            .bytes()
            .all(|byte| byte.is_ascii() && (b' '..=b'~').contains(&byte))
    {
        return Err("request id must be nonempty printable ASCII".into());
    }
    match request.operation {
        RpcOperation::Call => {
            let valid_method = request.method.as_deref().is_some_and(|method| {
                let mut bytes = method.bytes();
                matches!(bytes.next(), Some(first) if first.is_ascii_alphabetic())
                    && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            });
            if request.batch_len.is_some() || !valid_method {
                return Err(
                    "call metadata needs one public ASCII method and no batch length".into(),
                );
            }
        }
        RpcOperation::Batch => {
            if request.method.is_some() || request.batch_len.is_none() {
                return Err("batch metadata needs no method and a non-negative length".into());
            }
        }
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod fork_tests;

#[cfg(test)]
mod lifecycle_tests;
