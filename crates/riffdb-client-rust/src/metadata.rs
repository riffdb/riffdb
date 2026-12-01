//! Narrow outbound metadata owned by the public client.

use std::error::Error;
use std::fmt;
use std::str::FromStr;
use std::time::Instant;

use tonic::Request;
use tonic::metadata::{Ascii, Binary, MetadataValue};
use zeroize::Zeroizing;

use riffdb_proto::DATABASE_METADATA_KEY;
use riffdb_types::{DatabaseAlias, TenantId};

const CAPABILITY_TOKEN_BYTES: usize = 43;
const BOOTSTRAP_TOKEN_METADATA_KEY: &str = "riffdb-bootstrap-token-bin";

/// A safe local metadata-construction failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetadataError {
    /// The capability token is not valid bounded v1 presentation text.
    InvalidCapabilityToken,
    /// Trace propagation metadata is empty, oversized, or not valid ASCII metadata.
    InvalidTraceParent,
    /// The tenant identifier is empty or exceeds the bounded tenant-scope limit.
    InvalidTenant,
}

impl fmt::Display for MetadataError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidCapabilityToken => "capability credential is invalid",
            Self::InvalidTraceParent => "trace propagation metadata is invalid",
            Self::InvalidTenant => "tenant identifier is invalid",
        })
    }
}

impl Error for MetadataError {}

/// One bounded POC capability bearer credential.
///
/// Formatting is always redacted. This transport wrapper validates only the
/// exact length and alphabet needed for safe metadata presentation. The
/// auth-owned server decoder remains the sole authority for canonical token
/// decoding and authentication.
#[derive(Clone)]
pub struct BearerCredential {
    authorization: MetadataValue<Ascii>,
}

impl BearerCredential {
    /// Constructs a bearer credential from bounded v1 presentation text.
    pub fn new(token: &str) -> Result<Self, MetadataError> {
        if !valid_token_presentation(token.as_bytes()) {
            return Err(MetadataError::InvalidCapabilityToken);
        }
        let mut presentation = Zeroizing::new(String::with_capacity("Bearer ".len() + token.len()));
        presentation.push_str("Bearer ");
        presentation.push_str(token);
        let authorization = MetadataValue::from_str(presentation.as_str())
            .map_err(|_| MetadataError::InvalidCapabilityToken)?;
        Ok(Self { authorization })
    }

    /// Reports whether two checked credentials have the same presentation.
    ///
    /// This is a non-exposing equality check for delivery verification, not a
    /// constant-time authentication primitive.
    #[must_use]
    pub fn has_same_presentation(&self, other: &Self) -> bool {
        self.authorization == other.authorization
    }
}

/// One bounded credential for the loopback-only bootstrap call.
///
/// This type cannot be placed in ordinary [`CallMetadata`]. Canonical token
/// decoding remains owned by the server's auth boundary.
pub struct BootstrapCredential {
    value: MetadataValue<Binary>,
}

impl BootstrapCredential {
    /// Constructs the dedicated binary metadata value from bounded token text.
    pub fn new(token: &str) -> Result<Self, MetadataError> {
        if !valid_token_presentation(token.as_bytes()) {
            return Err(MetadataError::InvalidCapabilityToken);
        }
        Ok(Self {
            value: MetadataValue::from_bytes(token.as_bytes()),
        })
    }
}

impl fmt::Debug for BootstrapCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BootstrapCredential([REDACTED])")
    }
}

impl fmt::Debug for BearerCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BearerCredential([REDACTED])")
    }
}

/// One bounded outbound `traceparent` metadata value.
#[derive(Clone)]
pub struct TraceParent {
    value: MetadataValue<Ascii>,
}

impl TraceParent {
    /// Validates W3C version-00 trace propagation as exact bounded ASCII gRPC metadata.
    pub fn new(value: &str) -> Result<Self, MetadataError> {
        let checked = riffdb_config::W3cTraceParent::parse(value)
            .map_err(|_| MetadataError::InvalidTraceParent)?;
        let value = MetadataValue::from_str(checked.as_str())
            .map_err(|_| MetadataError::InvalidTraceParent)?;
        Ok(Self { value })
    }
}

impl fmt::Debug for TraceParent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("TraceParent([REDACTED])")
    }
}

/// Checked metadata applied consistently to one SDK call.
#[derive(Clone, Debug, Default)]
pub struct CallMetadata {
    credential: Option<BearerCredential>,
    trace_parent: Option<TraceParent>,
    database: Option<DatabaseAlias>,
    tenant: Option<TenantId>,
    request_deadline: Option<Instant>,
}

impl CallMetadata {
    /// Constructs metadata for an authenticated call.
    #[must_use]
    pub fn authenticated(credential: BearerCredential) -> Self {
        Self {
            credential: Some(credential),
            trace_parent: None,
            database: None,
            tenant: std::env::var("RIFFDB_TENANT")
                .ok()
                .filter(|value| !value.is_empty())
                .and_then(|value| TenantId::new(value).ok()),
            request_deadline: None,
        }
    }

    /// Bounds the calls made with this metadata by one absolute deadline,
    /// sent to the server as the standard gRPC deadline (`grpc-timeout`).
    ///
    /// A deadline can only shorten: a later value than one already set is
    /// ignored. First-party adapters (the driver host) use it to carry their
    /// own invocation deadline into routed application queries.
    #[doc(hidden)]
    #[must_use]
    pub fn with_request_deadline(mut self, deadline: Instant) -> Self {
        self.request_deadline = Some(
            self.request_deadline
                .map_or(deadline, |current| current.min(deadline)),
        );
        self
    }

    /// The absolute deadline carried by this metadata, if any.
    pub(crate) const fn request_deadline(&self) -> Option<Instant> {
        self.request_deadline
    }

    /// The database this metadata binds its calls to, if any.
    pub(crate) const fn database(&self) -> Option<&DatabaseAlias> {
        self.database.as_ref()
    }

    /// Adds bounded trace propagation to this call.
    #[must_use]
    pub fn with_trace_parent(mut self, trace_parent: TraceParent) -> Self {
        self.trace_parent = Some(trace_parent);
        self
    }

    /// Binds every request using this metadata to one canonical database.
    #[must_use]
    pub fn with_database(mut self, database: DatabaseAlias) -> Self {
        self.database = Some(database);
        self
    }

    /// Binds the local client metadata to one explicit tenant identifier so
    /// application code can pass it into tenant-keyed command and query inputs
    /// without duplicating the string literal.
    #[must_use]
    pub fn with_tenant(mut self, tenant: TenantId) -> Self {
        self.tenant = Some(tenant);
        self
    }

    /// Resolves `RIFFDB_TENANT` from the process environment when present and
    /// non-empty, failing closed if the value violates [`TenantId`] bounds.
    pub fn with_tenant_from_env(mut self) -> Result<Self, MetadataError> {
        match std::env::var("RIFFDB_TENANT") {
            Ok(raw) if !raw.is_empty() => {
                let tenant = TenantId::new(raw).map_err(|_| MetadataError::InvalidTenant)?;
                self.tenant = Some(tenant);
                Ok(self)
            }
            Ok(_) | Err(std::env::VarError::NotPresent) => Ok(self),
            Err(std::env::VarError::NotUnicode(_)) => Err(MetadataError::InvalidTenant),
        }
    }

    /// Returns the bound tenant identifier when this session is tenant-scoped.
    #[must_use]
    pub const fn tenant(&self) -> Option<&TenantId> {
        self.tenant.as_ref()
    }

    pub(crate) fn apply<T>(&self, request: &mut Request<T>) {
        if let Some(credential) = &self.credential {
            request
                .metadata_mut()
                .insert("authorization", credential.authorization.clone());
        }
        if let Some(trace_parent) = &self.trace_parent {
            request
                .metadata_mut()
                .insert("traceparent", trace_parent.value.clone());
        }
        if let Some(database) = &self.database {
            let value = MetadataValue::from_str(database.as_str())
                .expect("DatabaseAlias is valid ASCII metadata");
            request.metadata_mut().insert(DATABASE_METADATA_KEY, value);
        }
        if let Some(value) = self.request_deadline.and_then(grpc_timeout_value) {
            request
                .metadata_mut()
                .insert(GRPC_TIMEOUT_METADATA_KEY, value);
        }
    }

    /// Reports whether two metadata instances carry the same credential, trace,
    /// database, and tenant scope.
    #[must_use]
    pub fn has_same_session_scope(&self, other: &Self) -> bool {
        let credentials_match = match (&self.credential, &other.credential) {
            (Some(left), Some(right)) => left.has_same_presentation(right),
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        };
        let traces_match = match (&self.trace_parent, &other.trace_parent) {
            (Some(left), Some(right)) => left.value == right.value,
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        };
        credentials_match
            && traces_match
            && self.database == other.database
            && self.tenant == other.tenant
    }
}

const GRPC_TIMEOUT_METADATA_KEY: &str = "grpc-timeout";
/// The gRPC wire allows at most eight digits per timeout value.
const MAX_GRPC_TIMEOUT_DIGITS_VALUE: u128 = 99_999_999;

/// Encodes the time remaining until `deadline` as a gRPC `grpc-timeout`
/// value, rounded up to whole milliseconds and never zero, so an already
/// elapsed deadline still reaches the server as the shortest bound.
fn grpc_timeout_value(deadline: Instant) -> Option<MetadataValue<Ascii>> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    let millis = remaining.as_nanos().div_ceil(1_000_000).max(1);
    let text = if millis <= MAX_GRPC_TIMEOUT_DIGITS_VALUE {
        format!("{millis}m")
    } else {
        format!("{}S", remaining.as_secs().min(99_999_999))
    };
    MetadataValue::from_str(&text).ok()
}

/// Checked metadata available only to loopback bootstrap capability creation.
pub struct BootstrapCallMetadata {
    credential: BootstrapCredential,
    trace_parent: Option<TraceParent>,
    database: Option<DatabaseAlias>,
}

impl BootstrapCallMetadata {
    /// Constructs metadata carrying exactly one bootstrap credential.
    #[must_use]
    pub const fn new(credential: BootstrapCredential) -> Self {
        Self {
            credential,
            trace_parent: None,
            database: None,
        }
    }

    /// Adds bounded trace propagation to the bootstrap call.
    #[must_use]
    pub fn with_trace_parent(mut self, trace_parent: TraceParent) -> Self {
        self.trace_parent = Some(trace_parent);
        self
    }

    /// Binds the loopback bootstrap request to one canonical database.
    #[must_use]
    pub fn with_database(mut self, database: DatabaseAlias) -> Self {
        self.database = Some(database);
        self
    }

    pub(crate) fn apply<T>(&self, request: &mut Request<T>) {
        request
            .metadata_mut()
            .insert_bin(BOOTSTRAP_TOKEN_METADATA_KEY, self.credential.value.clone());
        if let Some(trace_parent) = &self.trace_parent {
            request
                .metadata_mut()
                .insert("traceparent", trace_parent.value.clone());
        }
        if let Some(database) = &self.database {
            let value = MetadataValue::from_str(database.as_str())
                .expect("DatabaseAlias is valid ASCII metadata");
            request.metadata_mut().insert(DATABASE_METADATA_KEY, value);
        }
    }
}

impl fmt::Debug for BootstrapCallMetadata {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BootstrapCallMetadata([REDACTED])")
    }
}

fn valid_token_presentation(token: &[u8]) -> bool {
    token.len() == CAPABILITY_TOKEN_BYTES
        && token
            .iter()
            .copied()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";

    #[test]
    fn request_deadline_only_shortens_and_is_sent_as_grpc_timeout() {
        let now = Instant::now();
        let near = now + std::time::Duration::from_millis(1_500);
        let far = now + std::time::Duration::from_secs(60);
        let metadata = CallMetadata::default()
            .with_request_deadline(near)
            .with_request_deadline(far);
        assert_eq!(metadata.request_deadline(), Some(near));
        let mut request = Request::new(());
        metadata.apply(&mut request);
        let sent = request
            .metadata()
            .get(GRPC_TIMEOUT_METADATA_KEY)
            .expect("grpc-timeout")
            .to_str()
            .expect("ascii");
        let millis: u64 = sent
            .strip_suffix('m')
            .expect("milliseconds")
            .parse()
            .expect("digits");
        assert!((1..=1_500).contains(&millis), "{sent}");
        let mut plain = Request::new(());
        CallMetadata::default().apply(&mut plain);
        assert!(plain.metadata().get(GRPC_TIMEOUT_METADATA_KEY).is_none());
    }

    #[test]
    fn elapsed_and_distant_deadlines_stay_within_the_wire_format() {
        let elapsed = grpc_timeout_value(Instant::now()).expect("value");
        assert_eq!(elapsed.to_str().expect("ascii"), "1m");
        let distant = Instant::now() + std::time::Duration::from_secs(200_000);
        let sent = grpc_timeout_value(distant).expect("value");
        let text = sent.to_str().expect("ascii");
        assert!(text.ends_with('S') && text.len() <= 9, "{text}");
    }

    #[test]
    fn credential_has_bounded_presentation_and_is_always_redacted() {
        let credential = BearerCredential::new(TOKEN).expect("bounded token text");
        assert_eq!(format!("{credential:?}"), "BearerCredential([REDACTED])");
        assert!(!format!("{credential:?}").contains(TOKEN));
        assert!(matches!(
            BearerCredential::new("not-a-token"),
            Err(MetadataError::InvalidCapabilityToken)
        ));
    }

    #[test]
    fn call_metadata_uses_only_reviewed_headers() {
        let metadata = CallMetadata::authenticated(BearerCredential::new(TOKEN).expect("token"))
            .with_trace_parent(
                TraceParent::new("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01")
                    .expect("ASCII metadata"),
            )
            .with_database(DatabaseAlias::new("ea_local").expect("database"));
        let mut request = Request::new(());
        metadata.apply(&mut request);
        assert_eq!(
            request
                .metadata()
                .get("authorization")
                .expect("authorization")
                .to_str()
                .expect("ASCII"),
            format!("Bearer {TOKEN}")
        );
        assert_eq!(
            request.metadata().get("traceparent").expect("traceparent"),
            "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"
        );
        assert_eq!(
            request
                .metadata()
                .get(DATABASE_METADATA_KEY)
                .expect("database"),
            "ea_local"
        );
        assert_eq!(request.metadata().len(), 3);
    }

    // req: DRV-005, DRV-007, DRV-008, DX-004, DX-046
    #[test]
    fn call_metadata_resolves_bound_tenant_and_validates_bounds() {
        let tenant = TenantId::new("tenant-acme").expect("bounded tenant");
        let metadata = CallMetadata::authenticated(BearerCredential::new(TOKEN).expect("token"))
            .with_tenant(tenant.clone());
        assert_eq!(metadata.tenant().map(TenantId::as_str), Some("tenant-acme"));
        let other = CallMetadata::authenticated(BearerCredential::new(TOKEN).expect("token"))
            .with_tenant(TenantId::new("tenant-other").expect("other tenant"));
        assert!(!metadata.has_same_session_scope(&other));
        assert!(
            metadata.has_same_session_scope(
                &CallMetadata::authenticated(BearerCredential::new(TOKEN).expect("token"))
                    .with_tenant(tenant)
            )
        );
    }

    #[test]
    fn bootstrap_metadata_is_binary_and_disjoint_from_authorization() {
        let metadata = BootstrapCallMetadata::new(
            BootstrapCredential::new(TOKEN).expect("bounded token text"),
        )
        .with_database(DatabaseAlias::new("bootstrap_db").expect("database"));
        let mut request = Request::new(());
        metadata.apply(&mut request);

        assert!(request.metadata().get("authorization").is_none());
        assert_eq!(
            request
                .metadata()
                .get_bin(BOOTSTRAP_TOKEN_METADATA_KEY)
                .expect("bootstrap credential")
                .to_bytes()
                .expect("valid binary metadata")
                .as_ref(),
            TOKEN.as_bytes()
        );
        assert_eq!(
            request
                .metadata()
                .get(DATABASE_METADATA_KEY)
                .expect("database"),
            "bootstrap_db"
        );
        assert_eq!(request.metadata().len(), 2);
        assert!(!format!("{metadata:?}").contains(TOKEN));
    }
}
