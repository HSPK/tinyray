//! Embedded Rust SDK for tinyray membership and native method RPC.
//!
//! The crate has no Python or PyO3 dependency. Rust and Python services use
//! the same length-prefixed MessagePack registry and method protocols.

mod discovery;
mod fork;
mod member;
mod service;
mod transport;

mod fds {
    pub(crate) use tinyray_core::{FdTable, RawFd};
}

mod membership_core {
    pub(crate) use tinyray_membership::*;
}

pub use discovery::{DiscoveryPool, MemberRef, Snapshot};
pub use member::{Member, MemberBuilder, MemberError, MemberStats};
pub use service::{
    CallContext, CancellationToken, Router, Service, ServiceError, ServiceRequest, ServiceResponse,
};
pub use tinyray_proto::rpc::{RpcOperation, RpcStatus};
pub use tinyray_proto::wire::decode_message as decode_msgpack;
pub use tinyray_proto::Member as DiscoveredMember;
pub use transport::{
    CallError, Client, ClientConfig, ClientRequestCancellation, ClientStats, ReceivedRawReply,
    ReceivedRpcReply, RpcRuntime, Server, ServerConfig, ServerStats, Target,
};
