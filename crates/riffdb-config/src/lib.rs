#![forbid(unsafe_code)]

//! Closed, non-secret deployment configuration shared by RiffDB transports.
//!
//! This crate owns configuration identity only. TLS parsing, handshakes,
//! protected-file loading, and authorization remain in their first-party
//! runtime owners.

mod remote;
mod trace_parent;
pub use trace_parent::{TraceParentError, W3cTraceParent};
mod x509;

pub use remote::{
    ApplicationListenerConfig, AutoIssueTlsConfig, CanonicalHttpsEndpoint, ClientTlsIdentity,
    ClientTrustRootConfig, DirectTlsListenerConfig, ListenerBounds, LocalSocketAccess,
    LocalSocketListenerConfig, LoopbackCleartextListener, MAX_CLIENT_POOL_CONNECTIONS,
    MAX_DNS_NAME_BYTES, MAX_HTTP2_STREAMS, MAX_HTTPS_ENDPOINT_BYTES, MAX_LISTENER_CONNECTIONS,
    MAX_LOCAL_SOCKET_PATH_BYTES, MAX_PROTECTED_PATH_BYTES, ProtectedFilePath, RemoteConfigError,
    ServerTlsFiles, TlsClientConfig, TlsServerIdentity,
};
/// ring's operating-system random source. Every issuing function takes one
/// from its caller; this crate never constructs it and reads no entropy
/// itself (ADR-0393 decision 11).
pub use ring::rand::SystemRandom;
pub use x509::{
    IssuedTlsBundle, IssuedTlsIdentityPem, MAX_MEMBER_LEAF_VALIDITY_SECONDS,
    MAX_TLS_SUBJECT_ALT_NAMES, MemberLeafName, MemberLeafShape, certificate_signed_parts,
    certificate_validity_window_unix, issue_member_ca, issue_member_leaf,
    issue_member_leaf_from_ca_pem, issue_tls_bundle, issue_tls_bundle_at,
    issue_tls_bundle_for_identities, issue_tls_bundle_for_identities_at,
    reissue_leaf_bundle_for_identities_from_ca_pem_at, reissue_leaf_bundle_from_ca_pem,
    write_protected_pem_file,
};
#[cfg(feature = "test-fixtures")]
pub use x509::{issue_member_test_crl, issue_member_test_leaf};
