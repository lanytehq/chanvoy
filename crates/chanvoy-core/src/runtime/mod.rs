//! Native-account runtime authority foundations.
//!
//! These types carry filesystem and application claims, not kernel death or
//! operational-readiness proof. Lifecycle service activation is separate from
//! this foundation; existing legacy path helpers retain their explicit role.

pub mod control;

mod authority;
mod filesystem;
mod handoff;
mod identity;
mod launch_marker;
mod listener_table;
mod locality;
mod native_arguments;
mod native_inventory;
mod native_process;
mod orphan;
mod peer;
mod publisher;
mod record;
mod resolver;
mod socket_root;

pub use authority::{
    BootstrapSnapshot, LeaseObservation, LifetimeLease, OperationLock, RecordSnapshot,
    RuntimeAuthority,
};
pub use handoff::{RuntimeBootstrap, RuntimeReadiness};
pub use identity::{Namespace, NativeAccount, PathBytes};
pub use launch_marker::RuntimeLaunchMarker;
pub use listener_table::{observe_listener_table, ListenerTableObservation};
pub use native_inventory::{NativeCandidate, NativeCandidateKind, NativeInventory};
pub use orphan::quarantine_orphan;
pub use peer::native_peer_pid;
pub use publisher::{PublicationView, RecordPublisher};
pub use record::{
    child_socket_path, InodeIdentity, InstanceId, NativeBirth, NativePlatform, ProcessId,
    RuntimeBuildPin, RuntimePhase, RuntimeProcess, RuntimeRecord, RuntimeSocket,
};
pub use resolver::{
    DiscoveryInventory, LegacyInventory, MarkerInventory, ResolutionUncertainty, RuntimeBinding,
    RuntimeResolution, RuntimeResolver,
};
pub use socket_root::SocketRoot;

use thiserror::Error;

pub const RECORD_VERSION: u16 = 1;
pub const RECORD_MAX_BYTES: usize = 64 * 1024;

/// Refusals name a source or invariant and never include credentials/content.
#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("native runtime evidence unavailable: {0}")]
    Unavailable(&'static str),
    #[error("invalid runtime evidence: {0}")]
    Invalid(&'static str),
    #[error("runtime artifact changed: {0}")]
    Changed(&'static str),
    #[error("runtime namespace is already locked")]
    Locked,
    #[error("runtime record publication completion is uncertain")]
    PublicationUncertain,
    #[error("runtime filesystem operation failed: {0}")]
    Io(#[from] std::io::Error),
}
