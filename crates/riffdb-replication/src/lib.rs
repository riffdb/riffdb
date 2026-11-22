#![forbid(unsafe_code)]

//! Control-plane consensus for RiffDB replication (ADR-0387).
//!
//! This crate is the only one that depends on OpenRaft. Raft here carries
//! leadership terms, membership and primary designation only; application
//! transactions, outcomes, events and changelog frames never enter its log
//! (REP-001).
//!
//! It has no production consumer and no public item yet. WP-980 adds the
//! pinned dependency and the probes in `tests/` that pin each library
//! behaviour ADR-0387 decisions 4, 6, 7 and 8 rely on.

// Admitted for the packages that build the binding; linked here so the pin
// and its feature set are compiled and audited from the start.
use openraft as _;
