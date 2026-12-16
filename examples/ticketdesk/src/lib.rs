#![forbid(unsafe_code)]

//! TicketDesk acceptance client and multi-node endurance campaign workload
//! generated from the canonical application manifests.

#[allow(dead_code, missing_docs, unreachable_pub)]
mod generated;

/// Generated Rust client for the TicketDesk multi-node campaign application (v1).
#[allow(
    dead_code,
    missing_docs,
    unreachable_pub,
    unused_imports,
    clippy::all,
    clippy::pedantic
)]
pub mod campaign_desk {
    include!("../campaign/generated/rust/client.rs");
}

/// Generated Rust client for the OrderDesk saga example application (v1).
#[allow(
    dead_code,
    missing_docs,
    unreachable_pub,
    unused_imports,
    clippy::all,
    clippy::pedantic
)]
pub mod campaign_orderdesk {
    include!("../../orderdesk/generated/rust/client.rs");
}

/// Generated Rust client for the over-bound `wide` projection application (v1).
#[allow(
    dead_code,
    missing_docs,
    unreachable_pub,
    unused_imports,
    clippy::all,
    clippy::pedantic
)]
pub mod campaign_wide {
    include!("../wide/generated/rust/client.rs");
}

pub mod campaign_workload;

pub use generated::*;
