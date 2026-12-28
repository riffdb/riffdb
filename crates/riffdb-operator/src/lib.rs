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

pub mod crd;
pub mod validation;
pub mod yaml;
