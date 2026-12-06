use crate::fds::{FdTable, RawFd};
use crate::fork::{ProcessLocal, ProcessOwned};
use crate::service::{CallContext, CancellationToken, Service, ServiceRequest};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};
use tinyray_proto::rpc::{
    RpcError, RpcOperation, RpcReply, RpcRequest, RpcRequestHeader, RpcStatus, MAX_RPC_BATCH,
    MAX_RPC_FRAME_BYTES, MAX_RPC_REQUEST_ID_BYTES, RPC_PROTOCOL,
};
use tinyray_proto::wire::{
    bind_tcp_listener, decode_message, encode_message, read_frame, read_frame_body,
    write_frame_bytes, FrameError,
};
use tokio::io::AsyncReadExt;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{lookup_host, TcpListener, TcpSocket, TcpStream};
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant as TokioInstant;

#[cfg(unix)]
use std::os::fd::AsRawFd;

mod client;
mod server;

pub use client::{Client, ClientRequestCancellation, ReceivedRawReply, ReceivedRpcReply, Target};
pub use server::{Server, ServerConfig, ServerStats};
pub(crate) use server::{ServerDrain, SERVING};

const MAX_IDLE_CONNECTIONS: usize = 64;
const MAX_ENDPOINT_POOLS: usize = 256;
const MAX_CLIENT_CONNECTIONS: usize = 256;
const MAX_CONNECTIONS_PER_ENDPOINT: usize = 4;
const MAX_INFLIGHT_PER_CONNECTION: usize = 128;
const PREFERRED_INFLIGHT_PER_CONNECTION: usize = 2;
const MAX_INFLIGHT_PER_ENDPOINT: usize = 256;
const MAX_INFLIGHT_PROCESS: usize = 512;
const MAX_ABANDONED_PER_CONNECTION: usize = 256;
const CLIENT_IDLE_TIMEOUT: Duration = Duration::from_secs(10);
const SERVER_FRAME_TIMEOUT: Duration = Duration::from_secs(15);
const SERVER_WRITE_TIMEOUT: Duration = Duration::from_secs(15);
const GLOBAL_CONNECTION_LIMIT: usize = 2_048;
const SERVER_CONNECTION_LIMIT: usize = 512;
const GLOBAL_FRAME_LIMIT: usize = 512;
const SERVER_FRAME_LIMIT: usize = 128;
const SMALL_FRAME_MAX_BYTES: usize = 1 << 20;

static SERVER_GLOBAL_CONNECTIONS: ProcessLocal<Arc<Semaphore>> = ProcessLocal::new();
static SERVER_GLOBAL_FRAMES: ProcessLocal<Arc<Semaphore>> = ProcessLocal::new();

fn server_global_connections() -> Arc<Semaphore> {
    SERVER_GLOBAL_CONNECTIONS
        .get_or_init(|| Arc::new(Semaphore::new(GLOBAL_CONNECTION_LIMIT)))
        .clone()
}

fn server_global_frames() -> Arc<Semaphore> {
    SERVER_GLOBAL_FRAMES
        .get_or_init(|| Arc::new(Semaphore::new(GLOBAL_FRAME_LIMIT)))
        .clone()
}

struct RuntimeOwner {
    pid: u32,
    runtime: Option<tokio::runtime::Runtime>,
}

impl RuntimeOwner {
    fn new(worker_threads: usize, name: &'static str) -> Result<Self, CallError> {
        Ok(Self {
            pid: std::process::id(),
            runtime: Some(
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(worker_threads.max(1))
                    .enable_all()
                    .thread_name(name)
                    .build()
                    .map_err(|error| CallError::NotDelivered(error.to_string()))?,
            ),
        })
    }

    fn handle(&self) -> &tokio::runtime::Handle {
        self.runtime.as_ref().unwrap().handle()
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.handle().block_on(future)
    }
}

impl Drop for RuntimeOwner {
    fn drop(&mut self) {
        let Some(runtime) = self.runtime.take() else {
            return;
        };
        if self.pid != std::process::id() {
            std::mem::forget(runtime);
            return;
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            drop(std::thread::spawn(move || drop(runtime)));
        } else {
            drop(runtime);
        }
    }
}

type SlotPermits = (OwnedSemaphorePermit, OwnedSemaphorePermit);

fn try_admit_slots(global: &Arc<Semaphore>, local: &Arc<Semaphore>) -> Option<SlotPermits> {
    let global = global.clone().try_acquire_owned().ok()?;
    let local = local.clone().try_acquire_owned().ok()?;
    Some((global, local))
}

#[derive(Clone, Debug)]
pub struct RemoteFailure {
    pub status: RpcStatus,
    pub type_name: String,
    pub message: String,
    pub traceback: String,
    pub payload: Vec<u8>,
    pub batch_index: Option<u16>,
    pub completed: Option<u16>,
}

impl RemoteFailure {
    pub fn decode_payload<T: DeserializeOwned>(&self) -> Result<T, CallError> {
        decode_message(&self.payload).map_err(|error| {
            CallError::OutcomeUnknown(format!("error payload is malformed: {error}"))
        })
    }
}

#[derive(Clone, Debug)]
pub enum CallError {
    NotDelivered(String),
    OutcomeUnknown(String),
    MethodNotFound(Box<RemoteFailure>),
    Fenced(Box<RemoteFailure>),
    CallerFault(Box<RemoteFailure>),
    ConcurrencyRefused(Box<RemoteFailure>),
    Remote(Box<RemoteFailure>),
    Internal(Box<RemoteFailure>),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotDelivered(message) => write!(f, "not delivered: {message}"),
            Self::OutcomeUnknown(message) => write!(f, "outcome unknown: {message}"),
            Self::MethodNotFound(error)
            | Self::Fenced(error)
            | Self::CallerFault(error)
            | Self::ConcurrencyRefused(error)
            | Self::Remote(error)
            | Self::Internal(error) => {
                write!(f, "{}: {}", error.type_name, error.message)
            }
        }
    }
}

impl std::error::Error for CallError {}

#[derive(Clone, Debug)]
pub struct ClientConfig {
    pub worker_threads: usize,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self { worker_threads: 4 }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ClientStats {
    pub pools: usize,
    pub connections: usize,
    pub idle_connections: usize,
    pub in_flight: usize,
    pub tracked_connections: usize,
    pub connections_opened: u64,
    pub connection_limit: usize,
    pub endpoint_connection_limit: usize,
    pub connection_in_flight_limit: usize,
    pub endpoint_in_flight_limit: usize,
    pub process_in_flight_limit: usize,
}

/// An owned RPC runtime. Create a fresh runtime in a fork child rather than
/// using the parent's worker pool.
#[derive(Clone)]
pub struct RpcRuntime {
    owner: Arc<RuntimeOwner>,
}

impl RpcRuntime {
    pub fn new(worker_threads: usize) -> Result<Self, CallError> {
        Ok(Self {
            owner: Arc::new(RuntimeOwner::new(worker_threads, "tinyray-rpc")?),
        })
    }

    pub fn client(&self) -> Client {
        Client::from_runtime(self.owner.clone(), None)
    }

    pub(crate) fn member_client(&self, identity: &str, seated: bool) -> Client {
        Client::from_runtime(self.owner.clone(), Some((identity.to_owned(), seated)))
    }

    pub fn start_server(
        &self,
        config: ServerConfig,
        service: Arc<dyn Service>,
    ) -> Result<Server, CallError> {
        if self.owner.pid != std::process::id() {
            return Err(CallError::NotDelivered(
                "the Rust RPC runtime was created before fork; create a new runtime".into(),
            ));
        }
        Server::start_inner(
            config,
            service,
            self.owner.handle().clone(),
            Some(self.owner.clone()),
        )
    }
}
