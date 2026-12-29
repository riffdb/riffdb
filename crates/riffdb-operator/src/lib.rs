#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::unwrap_used
    )
)]

//! First-party Rust Kubernetes Operator for RiffDB (`ADR-0443`).
//!
//! Manages standalone multi-database pools (`1..=512` databases with online
//! `ConfigMap` reconciliation), HA Raft clusters (`Pod` + `PVC` pairs with
//! monotonic `tls_identity` allocation), S3-compatible off-cluster backups and
//! PITR restores, and per-database `EndpointSlice` routing.

pub mod client;
pub mod config_render;
pub mod crd;
pub mod ports;
pub mod reconcile;
pub mod tls;
pub mod validation;
pub mod yaml;

#[cfg(test)]
mod testing;
