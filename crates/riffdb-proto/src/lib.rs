#![forbid(unsafe_code)]

//! Versioned public and durable Protobuf boundaries for RiffDB.

extern crate self as riffdb_proto;

mod app_public_message;
mod application_error;
#[cfg(feature = "client")]
mod client_codec;
mod command;
mod control_rpc;
pub mod durable;
mod durable_wire;
pub mod envelope;
mod local_outbox_archive;
mod public_error;
mod public_message;
mod value;
mod wire;

/// Checked-in Prost messages for the `riffdb.v1` public package.
#[allow(missing_docs, clippy::large_enum_variant)]
pub mod v1 {
    include!("generated/riffdb.v1.rs");
}

/// Checked-in Prost messages for the `riffdb.app.v1` application package.
pub mod app {
    /// Symbolic application API v1.
    #[allow(missing_docs, clippy::large_enum_variant)]
    pub mod v1 {
        include!("generated/riffdb.app.v1.rs");
    }
}

/// Checked-in Prost messages for the node-local control store and the
/// control-plane RPCs (ADR-0387).
pub mod control {
    /// Checked-in Prost messages for the `riffdb.control.v1` package.
    #[allow(missing_docs)]
    pub mod v1 {
        include!("generated/riffdb.control.v1.rs");
    }

    pub use crate::control_rpc::*;
}

/// Checked-in Prost messages for RiffDB durable packages.
pub mod storage {
    /// Checked-in Prost messages for the `riffdb.storage.v1` package.
    #[allow(missing_docs)]
    pub mod v1 {
        include!("generated/riffdb.storage.v1.rs");
    }
}

pub use application_error::*;
#[cfg(feature = "client")]
#[doc(hidden)]
pub use client_codec::{
    CLIENT_WIRE_CARRIER_ID_BASE, ClientQueryWireCarrierScopeGuard,
    enter_client_query_wire_carrier_scope, lookup_client_query_wire_response,
    take_captured_client_query_wire_response,
};
#[cfg(all(feature = "client", feature = "test-fixtures"))]
#[doc(hidden)]
pub use client_codec::{
    clear_client_query_wire_caches_for_test, clear_local_client_query_wire_cache_for_test,
    install_client_query_wire_decode_hook_for_test,
};
pub use command::*;
pub use local_outbox_archive::*;
pub use public_error::*;
pub use public_message::*;
pub use value::*;

/// Exact ASCII metadata key selecting one database before authentication.
pub const DATABASE_METADATA_KEY: &str = "riffdb-database";

/// Generated client-only Tonic bindings for `riffdb.v1`.
#[cfg(feature = "client")]
#[allow(missing_docs, clippy::large_enum_variant)]
pub mod generated {
    include!(concat!(env!("OUT_DIR"), "/riffdb.v1.rs"));
}

/// Lifts one replication open into the bidirectional `StreamChangelog`
/// request, with no acknowledgement after it (ADR-0413): a tail reader's
/// request half closes once the open is sent, and its frames still flow.
#[cfg(feature = "client")]
pub fn replication_open_only(
    request: tonic::Request<v1::StreamChangelogRequest>,
) -> tonic::Request<
    impl tonic::codegen::tokio_stream::Stream<Item = v1::ReplicationStreamRequest> + Send + 'static,
> {
    request.map(|open| {
        tonic::codegen::tokio_stream::once(v1::ReplicationStreamRequest {
            request: Some(v1::replication_stream_request::Request::Open(open)),
        })
    })
}

/// Generated client-only Tonic bindings for `riffdb.app.v1`.
#[cfg(feature = "client")]
#[allow(missing_docs, clippy::large_enum_variant)]
pub mod generated_app {
    include!(concat!(env!("OUT_DIR"), "/riffdb.app.v1.rs"));
}

/// Source-info-stripped, path-sorted descriptors for all current production schemas.
pub const PRODUCTION_FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/descriptors/riffdb-v1-descriptor-set.bin"
));

/// Source-info-stripped descriptors for the nine durable v1 schema sources.
pub const STORAGE_FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/descriptors/riffdb-storage-v1-descriptor-set.bin"
));
