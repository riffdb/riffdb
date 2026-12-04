//! One owned durable-local or HTTP/HTTPS webhook outbox dispatcher, outside command acknowledgement.

use std::io::Write as _;
use std::net::{TcpStream, ToSocketAddrs};
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use riffdb_outbox::{
    ConnectorDeclaration, ConnectorDestinationKind, ConnectorDisposition, ConnectorIdempotency,
    DeliveryAttempt, DeliveryPolicy, DurableLocalArchive, DurableLocalConnector, LocalArchiveError,
    NoOutboxFailpoints, NoOutboxTelemetry, OutboxConnector, OutboxDispatcher, OutboxRecoveryResult,
    RecoveringOutbox,
};
use riffdb_storage_api::{OutboxDestinationIdV1, OutboxPageLimit, OutboxSafeErrorV1};
use riffdb_types::{CanonicalValue, DatabaseId, encode_canonical_record};
use rustls_pki_types::ServerName;
use tokio_rustls::rustls::{ClientConnection, StreamOwned};

use crate::clocks::ServerOutboxClock;
use crate::config::{ConfiguredOutbox, ConfiguredWebhookOutbox, TelemetryPushEndpoint};
use crate::daemon::TransportFileIdentity;
use crate::outbox_adapter::{NoDestinationOutboxHealth, OutboxWorkerWake};
use crate::storage::SharedRedbOperationalPorts;
use crate::telemetry_exporter::{
    build_tls_client_config, load_bearer_token, tls_trust_root_identity,
};

const MAX_WEBHOOK_RESPONSE_BYTES: u64 = 65_536;
/// How long an idle kept-alive webhook connection may be reused. A peer that
/// closed it sooner is found by the liveness probe before reuse.
const WEBHOOK_POOL_IDLE: Duration = Duration::from_secs(30);
/// The longest a webhook connection is reused, measured from its handshake,
/// however often it carries a request. With the trust-root identity check at
/// each checkout, this bounds how long a connection verified under an earlier
/// trust root, or resolved to an earlier address, keeps delivering.
const WEBHOOK_CONNECTION_MAX_AGE: Duration = Duration::from_secs(60);
const WEBHOOK_JSON_CONTENT_TYPE: &str = "application/json";

#[cfg(test)]
type WebhookResolverHook = Arc<dyn Fn(&str, u16) -> Option<std::net::SocketAddr> + Send + Sync>;

struct ResolverInFlightGuard(Arc<std::sync::atomic::AtomicBool>);

impl Drop for ResolverInFlightGuard {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// First-party verified HTTPS and loopback HTTP webhook/broker push connector (`ADR-0332`).
pub(crate) struct VerifiedWebhookConnector {
    config: ConfiguredWebhookOutbox,
    last_failed: bool,
    /// The destination's connection pool. A connector serves one destination
    /// and delivers serially, so its pool is bounded at one idle connection.
    idle: Option<PooledWebhookConnection>,
    resolver_in_flight: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    timeout_override: Option<Duration>,
    #[cfg(test)]
    resolver_hook: Option<WebhookResolverHook>,
    #[cfg(test)]
    max_age_override: Option<Duration>,
}

impl VerifiedWebhookConnector {
    pub(crate) fn new(config: ConfiguredWebhookOutbox) -> Self {
        Self {
            config,
            last_failed: false,
            idle: None,
            resolver_in_flight: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            timeout_override: None,
            #[cfg(test)]
            resolver_hook: None,
            #[cfg(test)]
            max_age_override: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_timeout_override(
        config: ConfiguredWebhookOutbox,
        timeout: Duration,
    ) -> Self {
        Self {
            config,
            last_failed: false,
            idle: None,
            resolver_in_flight: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            timeout_override: Some(timeout),
            resolver_hook: None,
            max_age_override: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_test_hooks(
        config: ConfiguredWebhookOutbox,
        timeout: Duration,
        resolver_hook: WebhookResolverHook,
    ) -> Self {
        Self {
            config,
            last_failed: false,
            idle: None,
            resolver_in_flight: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            timeout_override: Some(timeout),
            resolver_hook: Some(resolver_hook),
            max_age_override: None,
        }
    }

    pub(crate) const fn last_failed(&self) -> bool {
        self.last_failed
    }

    /// Replaces [`WEBHOOK_CONNECTION_MAX_AGE`] for this connector's tests.
    #[cfg(test)]
    pub(crate) fn with_max_age(mut self, max_age: Duration) -> Self {
        self.max_age_override = Some(max_age);
        self
    }

    fn max_age(&self) -> Duration {
        #[cfg(test)]
        if let Some(max_age) = self.max_age_override {
            return max_age;
        }
        WEBHOOK_CONNECTION_MAX_AGE
    }

    /// The identity of the trust root a new TLS connection would load now,
    /// or `None` for loopback cleartext.
    fn current_trust_root(&self) -> Option<Option<TransportFileIdentity>> {
        match self.config.endpoint() {
            TelemetryPushEndpoint::LoopbackHttp { .. } => None,
            TelemetryPushEndpoint::Https {
                ca_certificate_path,
                ..
            } => Some(tls_trust_root_identity(
                ca_certificate_path
                    .as_ref()
                    .map(riffdb_config::ProtectedFilePath::as_path),
            )),
        }
    }

    /// The pooled connection, if it may carry another request: younger than
    /// the maximum age, idle within its bound, verified under the trust root
    /// configured now, and with nothing left to read.
    fn checkout(&mut self) -> Option<WebhookConnection> {
        let mut pooled = self.idle.take()?;
        let max_age = self.max_age();
        let trust_root = self.current_trust_root();
        (pooled.connection.opened_at.elapsed() < max_age
            && pooled.connection.trust_root == trust_root
            && pooled.is_live())
        .then_some(pooled.connection)
    }

    /// Connects to the destination: loopback cleartext, or TLS verified
    /// against the configured trust root, whose identity the connection
    /// keeps so a later change of it retires the connection.
    fn open_stream(&self, deadline: std::time::Instant) -> Result<WebhookConnection, &'static str> {
        match self.config.endpoint() {
            TelemetryPushEndpoint::LoopbackHttp { address, .. } => Ok(WebhookConnection {
                stream: WebhookStream::Plain(DeadlineTcpStream::connect(address, deadline)?),
                opened_at: std::time::Instant::now(),
                trust_root: None,
            }),
            TelemetryPushEndpoint::Https {
                host,
                port,
                ca_certificate_path,
                ..
            } => {
                let ca_certificate_path = ca_certificate_path
                    .as_ref()
                    .map(riffdb_config::ProtectedFilePath::as_path);
                // Taken before the trust root is loaded, so a change racing
                // the load leaves an older identity and retires the
                // connection at its next checkout.
                let trust_root = tls_trust_root_identity(ca_certificate_path);
                let client_config = build_tls_client_config(ca_certificate_path)
                    .map_err(|()| "webhook TLS trust root unavailable")?;
                let server_name = ServerName::try_from(host.clone())
                    .map_err(|_| "webhook TLS server name invalid")?;
                let addr = self.resolve_https_addr(host.as_str(), *port, deadline)?;
                let tcp = DeadlineTcpStream::connect(&addr, deadline)?;
                let conn = ClientConnection::new(client_config, server_name)
                    .map_err(|_| "webhook TLS connection init failed")?;
                Ok(WebhookConnection {
                    stream: WebhookStream::Tls(Box::new(StreamOwned::new(conn, tcp))),
                    opened_at: std::time::Instant::now(),
                    trust_root: Some(trust_root),
                })
            }
        }
    }

    /// Sends `request` on `connection` and reads its response, pooling the
    /// connection when the response leaves it reusable. The response comes
    /// with whether any byte of it arrived; a failure reports the same.
    fn exchange(
        &mut self,
        mut connection: WebhookConnection,
        request: &[u8],
    ) -> Result<(Vec<u8>, bool), ExchangeFailure> {
        let (write_failed, flush_failed, read_failed) = connection.stream.failures();
        let before_response = |reason| ExchangeFailure {
            reason,
            responded: false,
        };
        connection
            .stream
            .write_all(request)
            .map_err(|_| before_response(write_failed))?;
        connection
            .stream
            .flush()
            .map_err(|_| before_response(flush_failed))?;
        let mut counted = CountingReader {
            inner: &mut connection.stream,
            read: 0,
        };
        let response = read_webhook_response(&mut counted, read_failed);
        let responded = counted.read > 0;
        let (head, reusable) = response.map_err(|reason| ExchangeFailure { reason, responded })?;
        if reusable {
            self.idle = Some(PooledWebhookConnection {
                connection,
                idle_since: std::time::Instant::now(),
            });
        }
        Ok((head, responded))
    }

    fn resolve_https_addr(
        &self,
        host: &str,
        port: u16,
        deadline: std::time::Instant,
    ) -> Result<std::net::SocketAddr, &'static str> {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err("webhook DNS or socket resolution failed");
        }
        #[cfg(test)]
        if self.resolver_hook.is_none()
            && let Ok(ip) = host.parse::<std::net::IpAddr>()
        {
            return Ok(std::net::SocketAddr::new(ip, port));
        }
        #[cfg(not(test))]
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            return Ok(std::net::SocketAddr::new(ip, port));
        }
        if self
            .resolver_in_flight
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_err()
        {
            return Err("webhook DNS or socket resolution failed");
        }
        let guard = ResolverInFlightGuard(Arc::clone(&self.resolver_in_flight));
        let host_owned = host.to_owned();
        #[cfg(test)]
        let hook = self.resolver_hook.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let spawn_res = thread::Builder::new()
            .name("riffdb-webhook-dns".to_owned())
            .spawn(move || {
                let _guard = guard;
                #[cfg(test)]
                if let Some(hook) = hook {
                    let _ = tx.send(hook(&host_owned, port));
                    return;
                }
                let resolved = (host_owned.as_str(), port)
                    .to_socket_addrs()
                    .ok()
                    .and_then(|mut iter| iter.next());
                let _ = tx.send(resolved);
            });
        if spawn_res.is_err() {
            return Err("webhook DNS or socket resolution failed");
        }
        match rx.recv_timeout(remaining) {
            Ok(Some(addr)) => Ok(addr),
            Ok(None) | Err(_) => Err("webhook DNS or socket resolution failed"),
        }
    }
}

struct DeadlineTcpStream {
    stream: TcpStream,
    deadline: std::time::Instant,
}

/// One webhook connection, cleartext loopback or verified TLS.
enum WebhookStream {
    Plain(DeadlineTcpStream),
    Tls(Box<StreamOwned<ClientConnection, DeadlineTcpStream>>),
}

impl WebhookStream {
    fn tcp(&mut self) -> &mut DeadlineTcpStream {
        match self {
            Self::Plain(tcp) => tcp,
            Self::Tls(tls) => &mut tls.sock,
        }
    }

    /// The safe errors for a failed write, flush and read on this stream.
    const fn failures(&self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Plain(_) => (
                "webhook HTTP write failed",
                "webhook HTTP flush failed",
                "webhook HTTP read failed",
            ),
            Self::Tls(_) => (
                "webhook HTTPS write failed",
                "webhook HTTPS flush failed",
                "webhook HTTPS read failed",
            ),
        }
    }
}

impl std::io::Read for WebhookStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(tcp) => tcp.read(buf),
            Self::Tls(tls) => tls.read(buf),
        }
    }
}

impl std::io::Write for WebhookStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(tcp) => tcp.write(buf),
            Self::Tls(tls) => tls.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(tcp) => tcp.flush(),
            Self::Tls(tls) => tls.flush(),
        }
    }
}

/// One open webhook connection: its stream, when its handshake began, and
/// the identity of the trust root it was verified under (`None` for
/// loopback cleartext).
struct WebhookConnection {
    stream: WebhookStream,
    opened_at: std::time::Instant,
    trust_root: Option<Option<TransportFileIdentity>>,
}

/// Why one request's exchange failed, and whether any response byte had
/// arrived before it did.
struct ExchangeFailure {
    reason: &'static str,
    responded: bool,
}

/// Counts the bytes read through it.
struct CountingReader<'a, S> {
    inner: &'a mut S,
    read: usize,
}

impl<S: std::io::Read> std::io::Read for CountingReader<'_, S> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buf)?;
        self.read = self.read.saturating_add(read);
        Ok(read)
    }
}

/// A kept-alive connection whose last response was read to its framed end.
struct PooledWebhookConnection {
    connection: WebhookConnection,
    idle_since: std::time::Instant,
}

impl PooledWebhookConnection {
    /// Whether the connection may carry another request: idle within
    /// [`WEBHOOK_POOL_IDLE`], and with nothing to read, neither on the
    /// socket nor decrypted and buffered by TLS, since a peer that closed it
    /// or sent anything unsolicited makes it unusable.
    fn is_live(&mut self) -> bool {
        if self.idle_since.elapsed() >= WEBHOOK_POOL_IDLE {
            return false;
        }
        if let WebhookStream::Tls(tls) = &mut self.connection.stream {
            match tls.conn.process_new_packets() {
                Ok(state) if state.plaintext_bytes_to_read() == 0 && !state.peer_has_closed() => {}
                Ok(_) | Err(_) => return false,
            }
        }
        let tcp = &self.connection.stream.tcp().stream;
        if tcp.set_nonblocking(true).is_err() {
            return false;
        }
        let mut probe = [0_u8; 1];
        let quiet = matches!(
            tcp.peek(&mut probe),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
        );
        tcp.set_nonblocking(false).is_ok() && quiet
    }
}

/// Reads one response within [`MAX_WEBHOOK_RESPONSE_BYTES`].
struct ResponseReader<'a, S> {
    stream: &'a mut S,
    buf: Vec<u8>,
    pos: usize,
    failure: &'static str,
}

impl<S: std::io::Read> ResponseReader<'_, S> {
    /// Reads more bytes; false at end of stream or at the byte bound.
    fn fill(&mut self) -> Result<bool, &'static str> {
        let bound = usize::try_from(MAX_WEBHOOK_RESPONSE_BYTES).unwrap_or(usize::MAX);
        let room = bound.saturating_sub(self.buf.len());
        if room == 0 {
            return Ok(false);
        }
        let mut chunk = [0_u8; 4096];
        let read = self
            .stream
            .read(&mut chunk[..room.min(4096)])
            .map_err(|_| self.failure)?;
        self.buf.extend_from_slice(&chunk[..read]);
        Ok(read != 0)
    }

    /// The next CRLF-terminated line, consumed; `None` if it never ends.
    fn line(&mut self) -> Result<Option<std::ops::Range<usize>>, &'static str> {
        let mut searched = self.pos;
        loop {
            if let Some(offset) = self.buf[searched..]
                .windows(2)
                .position(|pair| pair == b"\r\n")
            {
                let line = self.pos..searched + offset;
                self.pos = searched + offset + 2;
                return Ok(Some(line));
            }
            searched = self.buf.len().saturating_sub(1).max(self.pos);
            if !self.fill()? {
                return Ok(None);
            }
        }
    }

    /// Consumes `count` bytes; false if the stream ends first.
    fn skip(&mut self, mut count: usize) -> Result<bool, &'static str> {
        loop {
            let available = self.buf.len() - self.pos;
            if available >= count {
                self.pos += count;
                return Ok(true);
            }
            count -= available;
            self.pos = self.buf.len();
            if !self.fill()? {
                return Ok(false);
            }
        }
    }

    /// Consumes a chunked body and its trailers; false if it is not one.
    fn chunked(&mut self) -> Result<bool, &'static str> {
        loop {
            let Some(line) = self.line()? else {
                return Ok(false);
            };
            let size = std::str::from_utf8(&self.buf[line])
                .ok()
                .and_then(|text| text.split(';').next())
                .and_then(|size| usize::from_str_radix(size.trim(), 16).ok());
            match size {
                None => return Ok(false),
                Some(0) => loop {
                    match self.line()? {
                        None => return Ok(false),
                        Some(trailer) if trailer.is_empty() => return Ok(true),
                        Some(_) => {}
                    }
                },
                Some(size) => {
                    if !self.skip(size)? {
                        return Ok(false);
                    }
                    match self.line()? {
                        Some(end) if end.is_empty() => {}
                        _ => return Ok(false),
                    }
                }
            }
        }
    }
}

/// Reads one HTTP/1.1 response, skipping interim 1xx responses, and returns
/// its head and whether the connection may be reused: HTTP/1.1, no
/// `Connection: close`, and a body framed by its length, by chunked coding or
/// by its status, read to its end with nothing after it. A response delimited
/// by the peer closing is read to the end of the stream as before, and every
/// read stays within [`MAX_WEBHOOK_RESPONSE_BYTES`] in all.
fn read_webhook_response<S: std::io::Read>(
    stream: &mut S,
    failure: &'static str,
) -> Result<(Vec<u8>, bool), &'static str> {
    let mut reader = ResponseReader {
        stream,
        buf: Vec::new(),
        pos: 0,
        failure,
    };
    loop {
        let head_start = reader.pos;
        let mut lines = Vec::new();
        loop {
            let Some(line) = reader.line()? else {
                return Ok((reader.buf[head_start..].to_vec(), false));
            };
            if line.is_empty() {
                break;
            }
            lines.push(line);
        }
        let head = reader.buf[head_start..reader.pos].to_vec();
        let text = |range: &std::ops::Range<usize>| {
            String::from_utf8_lossy(&reader.buf[range.clone()]).to_ascii_lowercase()
        };
        let Some(status_line) = lines.first().map(text) else {
            return Ok((head, false));
        };
        let mut words = status_line.split_whitespace();
        let version = words.next().unwrap_or_default().to_owned();
        let code = words.next().and_then(|code| code.parse::<u16>().ok());
        if code.is_some_and(|code| (100..200).contains(&code) && code != 101) {
            continue;
        }
        let mut keep = version == "http/1.1";
        let mut length = None;
        let mut chunked = false;
        for header in lines.iter().skip(1).map(text) {
            let Some((name, value)) = header.split_once(':') else {
                keep = false;
                continue;
            };
            let value = value.trim();
            match name.trim() {
                "connection" if value.split(',').any(|token| token.trim() == "close") => {
                    keep = false;
                }
                "content-length" => match value.parse::<usize>() {
                    Ok(parsed) if length.is_none_or(|length| length == parsed) => {
                        length = Some(parsed);
                    }
                    _ => keep = false,
                },
                "transfer-encoding" => {
                    chunked = value.rsplit(',').next().map(str::trim) == Some("chunked");
                    keep &= chunked;
                }
                _ => {}
            }
        }
        let framed = if matches!(code, Some(204 | 304)) {
            true
        } else if chunked {
            keep &= length.is_none();
            reader.chunked()?
        } else if let Some(length) = length {
            reader.skip(length)?
        } else {
            while reader.fill()? {}
            false
        };
        let reusable = keep && framed && reader.pos == reader.buf.len();
        return Ok((head, reusable));
    }
}

impl DeadlineTcpStream {
    fn connect(
        address: &std::net::SocketAddr,
        deadline: std::time::Instant,
    ) -> Result<Self, &'static str> {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err("webhook TCP connect failed");
        }
        let stream = TcpStream::connect_timeout(address, remaining)
            .map_err(|_| "webhook TCP connect failed")?;
        Ok(Self { stream, deadline })
    }

    fn set_deadline(&mut self, deadline: std::time::Instant) {
        self.deadline = deadline;
    }

    fn remaining(&self) -> std::io::Result<Duration> {
        let remaining = self
            .deadline
            .saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "webhook operation deadline exceeded",
            ))
        } else {
            Ok(remaining)
        }
    }
}

impl std::io::Read for DeadlineTcpStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let remaining = self.remaining()?;
            self.stream.set_read_timeout(Some(remaining))?;
            match self.stream.read(buf) {
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }
}

impl std::io::Write for DeadlineTcpStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        loop {
            let remaining = self.remaining()?;
            self.stream.set_write_timeout(Some(remaining))?;
            match self.stream.write(buf) {
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                other => return other,
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let remaining = self.remaining()?;
        self.stream.set_write_timeout(Some(remaining))?;
        self.stream.flush()
    }
}

impl std::fmt::Debug for VerifiedWebhookConnector {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("VerifiedWebhookConnector([REDACTED])")
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn canonical_value_to_json(val: &CanonicalValue) -> serde_json::Value {
    match val {
        CanonicalValue::Null => serde_json::Value::Null,
        CanonicalValue::Bool(b) => serde_json::Value::Bool(*b),
        CanonicalValue::U64(n) => serde_json::Value::Number((*n).into()),
        CanonicalValue::I64(n) => serde_json::Value::Number((*n).into()),
        CanonicalValue::Decimal(d) => serde_json::json!({
            "coefficient": d.coefficient().to_string(),
            "precision": d.spec().precision(),
            "scale": d.spec().scale(),
        }),
        CanonicalValue::Money(m) => serde_json::json!({
            "currency": m.currency().to_string(),
            "coefficient": m.amount().coefficient().to_string(),
            "precision": m.amount().spec().precision(),
            "scale": m.amount().spec().scale(),
        }),
        CanonicalValue::String(s) => serde_json::Value::String(s.as_str().to_owned()),
        CanonicalValue::Bytes(b) => serde_json::Value::String(hex_encode(b.as_bytes())),
        CanonicalValue::Timestamp(ts) => serde_json::json!({
            "seconds": ts.seconds(),
            "nanos": ts.nanos(),
        }),
        CanonicalValue::Date(d) => serde_json::json!({
            "days_since_unix_epoch": d.days_since_unix_epoch(),
        }),
        CanonicalValue::Uuid(u) => serde_json::Value::String(hex_encode(u)),
        CanonicalValue::Vector(v) => serde_json::Value::Array(
            v.components()
                .iter()
                .filter_map(|elem| serde_json::Number::from_f64(f64::from(*elem)))
                .map(serde_json::Value::Number)
                .collect(),
        ),
        CanonicalValue::Enum {
            type_id,
            variant_id,
        } => serde_json::json!({
            "type_id": type_id.get(),
            "variant_id": variant_id.get(),
        }),
        CanonicalValue::List(list) => {
            serde_json::Value::Array(list.values().iter().map(canonical_value_to_json).collect())
        }
        CanonicalValue::Record(rec) => serde_json::Value::Array(
            rec.fields()
                .iter()
                .map(|(fid, fval)| {
                    serde_json::json!({
                        "field_id": fid.get(),
                        "value": canonical_value_to_json(fval),
                    })
                })
                .collect(),
        ),
    }
}

impl OutboxConnector for VerifiedWebhookConnector {
    fn declaration(&self) -> ConnectorDeclaration {
        ConnectorDeclaration::new(
            ConnectorDestinationKind::HttpWebhook,
            ConnectorIdempotency::EventId,
        )
    }

    fn deliver(&mut self, attempt: DeliveryAttempt<'_>) -> ConnectorDisposition {
        let payload_bytes = match encode_canonical_record(attempt.event().payload()) {
            Ok(bytes) => bytes,
            Err(_) => {
                self.last_failed = true;
                return ConnectorDisposition::PermanentFailure {
                    safe_error: OutboxSafeErrorV1::new("webhook event payload encoding failed")
                        .ok(),
                };
            }
        };

        let idempotency_key_hex = hex_encode(&attempt.idempotency_key());
        let event_hash_hex = hex_encode(attempt.event().event_hash().as_bytes());
        let event_type_id = attempt.event().event_type_id().get();
        let commit_sequence = attempt.event_id().commit_sequence().get();
        let event_ordinal = attempt.event_id().event_ordinal();
        let attempt_num = attempt.attempt().get();
        let destination_id = attempt.destination_id().as_str();

        let fields_json: Vec<serde_json::Value> = attempt
            .event()
            .payload()
            .fields()
            .iter()
            .map(|(field_id, val)| {
                serde_json::json!({
                    "field_id": field_id.get(),
                    "value": canonical_value_to_json(val),
                })
            })
            .collect();

        let body_json = serde_json::json!({
            "schema": "riffdb.outbox.webhook.v1",
            "event_id": idempotency_key_hex,
            "commit_sequence": commit_sequence,
            "event_ordinal": event_ordinal,
            "event_type_id": event_type_id,
            "event_hash": event_hash_hex,
            "destination_id": destination_id,
            "attempt": attempt_num,
            "payload_canonical_hex": hex_encode(&payload_bytes),
            "fields": fields_json,
        });
        let body = body_json.to_string();

        let bearer_token = match self.config.bearer_token_path() {
            Some(path) => match load_bearer_token(path.as_path()) {
                Ok(token) => Some(token),
                Err(()) => {
                    self.last_failed = true;
                    return ConnectorDisposition::Retryable {
                        safe_error: OutboxSafeErrorV1::new("webhook bearer token unavailable").ok(),
                    };
                }
            },
            None => None,
        };

        let (authority, path) = match self.config.endpoint() {
            TelemetryPushEndpoint::LoopbackHttp {
                authority, path, ..
            }
            | TelemetryPushEndpoint::Https {
                authority, path, ..
            } => (authority.as_str(), path.as_str()),
        };

        let mut request = format!(
            "POST {path} HTTP/1.1\r\n\
             Host: {authority}\r\n\
             Content-Type: {WEBHOOK_JSON_CONTENT_TYPE}\r\n\
             Idempotency-Key: {idempotency_key_hex}\r\n\
             X-RiffDB-Event-Id: {idempotency_key_hex}\r\n\
             X-RiffDB-Event-Type-Id: {event_type_id}\r\n\
             X-RiffDB-Event-Hash: {event_hash_hex}\r\n\
             X-RiffDB-Delivery-Attempt: {attempt_num}\r\n\
             X-RiffDB-Destination-Id: {destination_id}\r\n\
             Content-Length: {}\r\n",
            body.len()
        );
        if let Some(token) = bearer_token.as_ref() {
            request.push_str("Authorization: Bearer ");
            request.push_str(token.as_str());
            request.push_str("\r\n");
        }
        request.push_str("\r\n");
        request.push_str(&body);

        #[cfg(test)]
        let timeout = self
            .timeout_override
            .unwrap_or_else(|| Duration::from_secs(u64::from(attempt.timeout_seconds().get())));
        #[cfg(not(test))]
        let timeout = Duration::from_secs(u64::from(attempt.timeout_seconds().get()));
        let deadline = std::time::Instant::now() + timeout;
        // A reused connection the peer closed while the request was in
        // flight fails before any response byte; the request is sent once
        // more on a fresh connection, within the same attempt and deadline,
        // as mainstream HTTP clients resend a request carrying an
        // idempotency key. Any other failure ends the attempt, and the
        // outbox retries it under the same event id.
        let fresh = |connector: &mut Self| {
            connector.open_stream(deadline).and_then(|connection| {
                connector
                    .exchange(connection, request.as_bytes())
                    .map(|(head, _)| head)
                    .map_err(|failure| failure.reason)
            })
        };
        let response_result = match self.checkout() {
            Some(mut connection) => {
                connection.stream.tcp().set_deadline(deadline);
                match self.exchange(connection, request.as_bytes()) {
                    Ok((head, true)) => Ok(head),
                    Ok((_, false))
                    | Err(ExchangeFailure {
                        responded: false, ..
                    }) => fresh(self),
                    Err(failure) => Err(failure.reason),
                }
            }
            None => fresh(self),
        };

        let response_bytes = match response_result {
            Ok(bytes) => bytes,
            Err(reason) => {
                self.last_failed = true;
                return ConnectorDisposition::Retryable {
                    safe_error: OutboxSafeErrorV1::new(reason).ok(),
                };
            }
        };

        let head_end = response_bytes
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .unwrap_or(response_bytes.len());
        let status_code = std::str::from_utf8(&response_bytes[..head_end])
            .ok()
            .and_then(|head| head.lines().next())
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok());

        match status_code {
            Some(200..=299) => {
                self.last_failed = false;
                ConnectorDisposition::Accepted
            }
            Some(code @ (401 | 403 | 408 | 429 | 500..=599)) => {
                self.last_failed = true;
                ConnectorDisposition::Retryable {
                    safe_error: OutboxSafeErrorV1::new(format!("webhook HTTP {code}")).ok(),
                }
            }
            Some(code @ 400..=499) => {
                self.last_failed = false;
                ConnectorDisposition::PermanentFailure {
                    safe_error: OutboxSafeErrorV1::new(format!("webhook permanent HTTP {code}"))
                        .ok(),
                }
            }
            _ => {
                self.last_failed = true;
                ConnectorDisposition::Retryable {
                    safe_error: OutboxSafeErrorV1::new("webhook malformed HTTP response").ok(),
                }
            }
        }
    }
}

static RETAINED_MAINTENANCE_ARCHIVE: Mutex<
    Option<(PathBuf, DatabaseId, NonZeroU64, DurableLocalArchive)>,
> = Mutex::new(None);

struct InitialPassSignal(Arc<(Mutex<bool>, Condvar)>);
impl InitialPassSignal {
    fn notify(&self) {
        let (lock, condvar) = &*self.0;
        let mut complete = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !*complete {
            *complete = true;
            condvar.notify_all();
        }
    }
}
impl Drop for InitialPassSignal {
    fn drop(&mut self) {
        self.notify();
    }
}

/// The condition variable makes idle waits cancellable; ownership joins I/O
/// before the primary writer drains. There is exactly one dispatcher per graph.
pub(crate) struct RunningLocalOutbox {
    stop: Arc<OutboxWorkerWake>,
    task: Option<JoinHandle<Option<(PathBuf, DurableLocalArchive)>>>,
    hold: Arc<crate::writer_hold::WriterHold>,
}

impl RunningLocalOutbox {
    pub(crate) fn start(
        config: ConfiguredOutbox,
        storage: SharedRedbOperationalPorts,
        clock: ServerOutboxClock,
        binding: DatabaseId,
        incarnation: NonZeroU64,
        health: NoDestinationOutboxHealth,
        control: Option<Arc<riffdb_commit::ControlAdmission>>,
    ) -> Self {
        let config = match config {
            ConfiguredOutbox::DurableLocal { directory, quota } if !directory.is_absolute() => {
                let directory = std::env::current_dir()
                    .map(|cwd| cwd.join(&directory))
                    .unwrap_or(directory);
                ConfiguredOutbox::DurableLocal { directory, quota }
            }
            other => other,
        };
        health.destination_ready(false);
        let retained = RETAINED_MAINTENANCE_ARCHIVE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .and_then(|(directory, retained_binding, retained_quota, archive)| {
                (Some(directory.as_path()) == config.directory()
                    && retained_binding == binding
                    && Some(retained_quota) == config.quota()
                    && archive.validated())
                .then_some(archive)
            });
        let has_retained = retained.is_some();
        let initial_pass = Arc::new((Mutex::new(false), Condvar::new()));
        let worker_initial_pass = InitialPassSignal(Arc::clone(&initial_pass));
        let stop = Arc::new((Mutex::new((false, false)), Condvar::new()));
        health.attach_worker_wake(Arc::clone(&stop));
        let worker_stop = Arc::clone(&stop);
        let hold = crate::writer_hold::WriterHold::new();
        let worker_hold = Arc::clone(&hold);
        // Spawn failure leaves the destination explicitly degraded, with every
        // authoritative intent retained. It cannot acknowledge any delivery.
        let task = match thread::Builder::new()
            .name("riffdb-local-outbox".into())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || {
                let guard = DestinationHealth(health);
                run(
                    config,
                    retained,
                    storage,
                    clock,
                    binding,
                    incarnation,
                    &guard.0,
                    &worker_stop,
                    &worker_initial_pass,
                    control,
                    &worker_hold,
                )
            }) {
            Ok(handle) => Some(handle),
            Err(error) => {
                tracing::warn!(%error, "failed to spawn outbox worker thread");
                None
            }
        };
        if task.is_some() {
            let wait_bound = if has_retained {
                Duration::from_secs(10)
            } else {
                Duration::from_millis(50)
            };
            let (lock, condvar) = &*initial_pass;
            let guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let _ = condvar
                .wait_timeout_while(guard, wait_bound, |complete| !*complete)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        Self { stop, task, hold }
    }

    /// The worker's hold point outside the cutover gate (`ADR-0380`
    /// decision 4): a held outbox finishes its dispatch or recovery pass and
    /// starts no other until resumed.
    pub(crate) fn writer_hold(&self) -> Arc<crate::writer_hold::WriterHold> {
        Arc::clone(&self.hold)
    }

    pub(crate) fn has_retained_maintenance_archive() -> bool {
        RETAINED_MAINTENANCE_ARCHIVE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some()
    }

    #[cfg(feature = "test-fixtures")]
    pub(crate) fn is_joined(&self) -> bool {
        self.task.is_none()
    }

    pub(crate) fn shutdown(&mut self) {
        if self.task.is_some() {
            let _ = self.join_worker();
            *RETAINED_MAINTENANCE_ARCHIVE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        }
    }

    pub(crate) fn shutdown_for_maintenance(&mut self) {
        if self.task.is_none() {
            return;
        }
        let retained = self.join_worker().and_then(|(directory, archive)| {
            archive
                .validated()
                .then(|| (directory, archive.binding(), archive.quota(), archive))
        });
        *RETAINED_MAINTENANCE_ARCHIVE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = retained;
    }

    fn join_worker(&mut self) -> Option<(PathBuf, DurableLocalArchive)> {
        let (lock, wake) = &*self.stop;
        lock.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .0 = true;
        wake.notify_all();
        self.hold.close();
        self.task.take().and_then(|task| task.join().ok().flatten())
    }
}

impl Drop for RunningLocalOutbox {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct DestinationHealth(NoDestinationOutboxHealth);
impl Drop for DestinationHealth {
    fn drop(&mut self) {
        self.0.destination_ready(false);
    }
}

type Stop = OutboxWorkerWake;
fn stopping(stop: &Stop) -> bool {
    stop.0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .0
}
fn wait(stop: &Stop, milliseconds: u64) -> bool {
    let guard = stop
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (guard, _) = stop
        .1
        .wait_timeout_while(
            guard,
            Duration::from_millis(milliseconds),
            |(stopped, _)| !*stopped,
        )
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.0
}
fn wait_or_woken(stop: &Stop, milliseconds: u64) -> bool {
    let mut guard = stop
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if guard.0 {
        return true;
    }
    if guard.1 {
        guard.1 = false;
        return false;
    }
    let (mut guard, _) = stop
        .1
        .wait_timeout_while(
            guard,
            Duration::from_millis(milliseconds),
            |(stopped, woken)| !*stopped && !*woken,
        )
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.1 = false;
    guard.0
}
fn refused(error: LocalArchiveError) -> bool {
    matches!(
        error,
        LocalArchiveError::Binding
            | LocalArchiveError::Integrity
            | LocalArchiveError::UnsupportedPlatform
    )
}

#[cfg(unix)]
fn ensure_auto_outbox_directory(directory: &std::path::Path) {
    use std::os::unix::fs::DirBuilderExt;
    if !directory.exists() {
        if let Some(parent) = directory.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::DirBuilder::new().mode(0o700).create(directory);
    }
}

#[cfg(not(unix))]
fn ensure_auto_outbox_directory(_directory: &std::path::Path) {}

#[allow(clippy::too_many_arguments)]
fn run(
    config: ConfiguredOutbox,
    mut retained: Option<DurableLocalArchive>,
    storage: SharedRedbOperationalPorts,
    mut clock: ServerOutboxClock,
    binding: DatabaseId,
    incarnation: NonZeroU64,
    health: &NoDestinationOutboxHealth,
    stop: &Stop,
    initial_pass: &InitialPassSignal,
    control: Option<Arc<riffdb_commit::ControlAdmission>>,
    hold: &Arc<crate::writer_hold::WriterHold>,
) -> Option<(PathBuf, DurableLocalArchive)> {
    let (directory, quota) = match config {
        ConfiguredOutbox::DurableLocal { directory, quota } => (directory, quota),
        ConfiguredOutbox::HttpWebhook(webhook_config) => {
            run_webhook(
                webhook_config,
                storage,
                clock,
                health,
                stop,
                initial_pass,
                control,
                hold,
            );
            return None;
        }
    };
    let mut diagnostics = NativeStageDiagnostics::new(storage.shared_read_ports());
    let mut logged_open_error = None;
    let archive = loop {
        if let Some(archive) = retained.take() {
            break archive;
        }
        if stopping(stop) {
            return None;
        }
        ensure_auto_outbox_directory(&directory);
        match DurableLocalArchive::open(&directory, binding, quota) {
            Ok(archive) => break archive,
            Err(error) if refused(error) => {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::OutboxArchiveUnavailable {
                        error,
                    },
                );
                return None;
            }
            Err(error) => {
                if logged_open_error != Some(error) {
                    crate::operational_logging::emit(
                        crate::operational_logging::OperationalEvent::OutboxArchiveUnavailable {
                            error,
                        },
                    );
                    logged_open_error = Some(error);
                }
                initial_pass.notify();
                if wait(stop, 1000) {
                    return None;
                }
            }
        }
    };
    diagnostics.archive = Some(archive.native_census_v1());
    let mut connector = DurableLocalConnector::new(archive, incarnation);
    let mut logged_validate_error = None;
    loop {
        if stopping(stop) {
            return Some((directory, connector.into_archive()));
        }
        match connector.validate_next_page() {
            Ok(true) => break,
            Ok(false) => {}
            Err(error) if refused(error) => {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::OutboxArchiveUnavailable {
                        error,
                    },
                );
                return None;
            }
            Err(error) => {
                if logged_validate_error != Some(error) {
                    crate::operational_logging::emit(
                        crate::operational_logging::OperationalEvent::OutboxArchiveUnavailable {
                            error,
                        },
                    );
                    logged_validate_error = Some(error);
                }
                initial_pass.notify();
                if wait(stop, 1000) {
                    return Some((directory, connector.into_archive()));
                }
            }
        }
    }
    let policy = delivery_policy();
    // Uncertain source completion returns through the same recovery type state,
    // preserving the already committed archive and its deduplication identity.
    let mut recovery_retry = RecoveryRetry::default();
    loop {
        if stopping(stop) {
            return Some((directory, connector.into_archive()));
        }
        if control
            .as_deref()
            .is_some_and(|control| control.admit().is_err())
        {
            health.destination_ready(false);
            initial_pass.notify();
            if wait(stop, 250) {
                return Some((directory, connector.into_archive()));
            }
            continue;
        }
        let Some(turn) = hold.begin_turn_blocking() else {
            return Some((directory, connector.into_archive()));
        };
        let recovery = RecoveringOutbox::after_authoritative_readiness(storage.clone())
            .recover_with_page_admission(
                &policy,
                &mut clock,
                &mut NoOutboxFailpoints,
                &mut NoOutboxTelemetry,
                || !stopping(stop),
            );
        drop(turn);
        let recovered = match recovery {
            OutboxRecoveryResult::Ready { recovered, .. } => recovered,
            OutboxRecoveryResult::Degraded { error, .. } => {
                health.destination_ready(false);
                let retry = recovery_retry.after(&error);
                if retry.warn {
                    tracing::warn!(error = ?error, "local outbox recovery degraded");
                    initial_pass.notify();
                }
                if wait(stop, retry.delay_ms) {
                    return Some((directory, connector.into_archive()));
                }
                continue;
            }
        };
        recovery_retry = RecoveryRetry::default();
        let mut dispatcher = OutboxDispatcher::new(
            recovered,
            connector,
            clock,
            NoOutboxFailpoints,
            NoOutboxTelemetry,
            policy.clone(),
        );
        loop {
            if stopping(stop) {
                return Some((directory, dispatcher.into_parts().1.into_archive()));
            }
            if control
                .as_deref()
                .is_some_and(|control| control.admit().is_err())
            {
                health.destination_ready(false);
                initial_pass.notify();
                if wait(stop, 250) {
                    return Some((directory, dispatcher.into_parts().1.into_archive()));
                }
                continue;
            }
            let Some(turn) = hold.begin_turn_blocking() else {
                return Some((directory, dispatcher.into_parts().1.into_archive()));
            };
            let dispatched = dispatcher.dispatch_once();
            drop(turn);
            match dispatched {
                Ok(report) => {
                    diagnostics.emit_if_due();
                    let error = dispatcher.connector().last_error();
                    health.destination_ready(error.is_none());
                    if error.is_none() && report.next_after().is_some() {
                        continue;
                    }
                    if error.is_none()
                        && report.next_after().is_none()
                        && report.deferred() == 0
                        && report.retries_scheduled() == 0
                        && report.dead_lettered() == 0
                        && report.state_changes() == 0
                    {
                        health.set_known(false);
                    } else {
                        health.refresh(&storage);
                    }
                    initial_pass.notify();
                    if let Some(error) = error
                        && refused(error)
                    {
                        crate::operational_logging::emit(
                            crate::operational_logging::OperationalEvent::OutboxArchiveUnavailable {
                                error,
                            },
                        );
                        return None;
                    }
                    if error.is_some() {
                        if wait(stop, 1000) {
                            return Some((directory, dispatcher.into_parts().1.into_archive()));
                        }
                    } else if wait_or_woken(stop, 25) {
                        return Some((directory, dispatcher.into_parts().1.into_archive()));
                    }
                }
                Err(error) => {
                    tracing::warn!(error = ?error, "local outbox dispatch pass failed");
                    diagnostics.emit_if_due();
                    health.destination_ready(false);
                    initial_pass.notify();
                    let (_, saved_connector, saved_clock, _, _, _) = dispatcher.into_parts();
                    connector = saved_connector;
                    clock = saved_clock;
                    if wait(stop, 1000) {
                        return Some((directory, connector.into_archive()));
                    }
                    break;
                }
            }
        }
    }
}

#[expect(
    clippy::expect_used,
    reason = "fixed dispatcher policy values satisfy their checked constructors"
)]
fn delivery_policy() -> DeliveryPolicy {
    DeliveryPolicy::new(
        OutboxDestinationIdV1::new("server/durable-local").expect("static destination"),
        NonZeroU32::new(5).expect("static timeout"),
        NonZeroU32::new(10).expect("static lease"),
        NonZeroU32::new(32).expect("static attempts"),
        vec![NonZeroU32::MIN; 31],
        OutboxPageLimit::new(NonZeroU16::new(64).expect("static page bound"))
            .expect("bounded page"),
    )
    .expect("valid static delivery policy")
}

#[expect(
    clippy::expect_used,
    reason = "validated webhook configuration satisfies DeliveryPolicy bounds"
)]
fn webhook_delivery_policy(config: &ConfiguredWebhookOutbox) -> DeliveryPolicy {
    let timeout = config.timeout_seconds();
    let lease_seconds =
        NonZeroU32::new(timeout.get().saturating_mul(2).max(10)).expect("nonzero lease seconds");
    let max_attempts = config.max_attempts();
    let retry_delays = (0..max_attempts.get() - 1)
        .map(|attempt| {
            let seconds = (1_u32 << attempt.min(9)).min(300);
            NonZeroU32::new(seconds).expect("nonzero retry delay")
        })
        .collect();
    DeliveryPolicy::new(
        config.destination_id().clone(),
        timeout,
        lease_seconds,
        max_attempts,
        retry_delays,
        OutboxPageLimit::new(NonZeroU16::new(64).expect("static page bound"))
            .expect("bounded page"),
    )
    .expect("valid webhook delivery policy")
}

#[expect(
    clippy::too_many_arguments,
    reason = "the webhook lane owns its config, storage, clock, health, stop, first-pass signal, primary lease and cutover hold"
)]
fn run_webhook(
    config: ConfiguredWebhookOutbox,
    storage: SharedRedbOperationalPorts,
    mut clock: ServerOutboxClock,
    health: &NoDestinationOutboxHealth,
    stop: &Stop,
    initial_pass: &InitialPassSignal,
    control: Option<Arc<riffdb_commit::ControlAdmission>>,
    hold: &Arc<crate::writer_hold::WriterHold>,
) {
    let mut diagnostics = NativeStageDiagnostics::new(storage.shared_read_ports());
    let policy = webhook_delivery_policy(&config);
    let mut connector = VerifiedWebhookConnector::new(config);
    let mut recovery_retry = RecoveryRetry::default();
    loop {
        if stopping(stop) {
            return;
        }
        if control
            .as_deref()
            .is_some_and(|control| control.admit().is_err())
        {
            health.destination_ready(false);
            initial_pass.notify();
            if wait(stop, 250) {
                return;
            }
            continue;
        }
        let Some(turn) = hold.begin_turn_blocking() else {
            return;
        };
        let recovery = RecoveringOutbox::after_authoritative_readiness(storage.clone())
            .recover_with_page_admission(
                &policy,
                &mut clock,
                &mut NoOutboxFailpoints,
                &mut NoOutboxTelemetry,
                || !stopping(stop),
            );
        drop(turn);
        let recovered = match recovery {
            OutboxRecoveryResult::Ready { recovered, .. } => recovered,
            OutboxRecoveryResult::Degraded { error, .. } => {
                health.destination_ready(false);
                let retry = recovery_retry.after(&error);
                if retry.warn {
                    tracing::warn!(error = ?error, "webhook outbox recovery degraded");
                    initial_pass.notify();
                }
                if wait(stop, retry.delay_ms) {
                    return;
                }
                continue;
            }
        };
        recovery_retry = RecoveryRetry::default();
        let mut dispatcher = OutboxDispatcher::new(
            recovered,
            connector,
            clock,
            NoOutboxFailpoints,
            NoOutboxTelemetry,
            policy.clone(),
        );
        loop {
            if stopping(stop) {
                return;
            }
            if control
                .as_deref()
                .is_some_and(|control| control.admit().is_err())
            {
                health.destination_ready(false);
                initial_pass.notify();
                if wait(stop, 250) {
                    return;
                }
                continue;
            }
            let Some(turn) = hold.begin_turn_blocking() else {
                return;
            };
            let dispatched = dispatcher.dispatch_once();
            drop(turn);
            match dispatched {
                Ok(report) => {
                    diagnostics.emit_if_due();
                    let failed = dispatcher.connector().last_failed();
                    health.destination_ready(!failed);
                    if !failed && report.next_after().is_some() {
                        continue;
                    }
                    if !failed
                        && report.next_after().is_none()
                        && report.deferred() == 0
                        && report.retries_scheduled() == 0
                        && report.dead_lettered() == 0
                        && report.state_changes() == 0
                    {
                        health.set_known(false);
                    } else {
                        health.refresh(&storage);
                    }
                    initial_pass.notify();
                    if failed {
                        if wait(stop, 250) {
                            return;
                        }
                    } else if wait_or_woken(stop, 25) {
                        return;
                    }
                }
                Err(error) => {
                    tracing::warn!(error = ?error, "local outbox dispatch pass failed");
                    diagnostics.emit_if_due();
                    health.destination_ready(false);
                    initial_pass.notify();
                    let (_, saved_connector, saved_clock, _, _, _) = dispatcher.into_parts();
                    connector = saved_connector;
                    clock = saved_clock;
                    if wait(stop, 1000) {
                        return;
                    }
                    break;
                }
            }
        }
    }
}

struct NativeStageDiagnostics {
    source: riffdb_storage_redb::RedbSharedPorts,
    archive: Option<riffdb_outbox::LocalArchiveNativeCensus>,
    began: std::time::Instant,
    next: Option<Duration>,
}
impl NativeStageDiagnostics {
    fn new(source: riffdb_storage_redb::RedbSharedPorts) -> Self {
        Self {
            source,
            archive: None,
            began: std::time::Instant::now(),
            next: Some(Duration::ZERO),
        }
    }
    fn emit(&self) {
        // Optional diagnostic I/O happens after native operations released their
        // writer leases. It never changes the delivery result or readiness.
        emit_native_censuses(
            self.source.outbox_stage_census_v1(),
            self.archive.as_ref().map(|archive| archive.snapshot()),
        );
    }
    fn emit_if_due(&mut self) {
        let elapsed = self.began.elapsed();
        if self.next.is_some_and(|next| elapsed >= next) {
            self.emit();
            self.next = elapsed.checked_add(Duration::from_secs(60));
        }
    }
}
impl Drop for NativeStageDiagnostics {
    fn drop(&mut self) {
        self.emit();
    }
}
pub(crate) fn emit_native_censuses(
    native: [[u64; 3]; riffdb_storage_redb::OUTBOX_NATIVE_STAGES_V1],
    archive: Option<[[u64; 3]; 3]>,
) {
    use crate::operational_logging::diagnostics::{Diagnostic, emit};
    emit(Diagnostic::OutboxNative(native));
    emit(Diagnostic::OutboxFrames(
        riffdb_storage_redb::outbox_frame_census_v1(),
    ));
    if let Some(archive) = archive {
        emit(Diagnostic::OutboxArchive(archive));
    }
}

pub(crate) fn format_native_stages(
    values: [[u64; 3]; riffdb_storage_redb::OUTBOX_NATIVE_STAGES_V1],
) -> String {
    use std::fmt::Write as _;
    let mut line = String::from("riffdb-outbox-native-stages-v1");
    for (label, [count, sum, maximum]) in riffdb_storage_redb::OUTBOX_NATIVE_STAGE_LABELS_V1
        .into_iter()
        .zip(values)
    {
        let _ = write!(line, "\t{label}={count},{sum},{maximum}");
    }
    line
}

/// The journaled outbox transition frame census (`ADR-0418` decisions 2 and
/// 3): frames by kind, their transitions, and their writer-lease and wait
/// microseconds.
pub(crate) fn format_outbox_frames(
    values: [u64; riffdb_storage_redb::OUTBOX_FRAME_CENSUS_FIELDS_V1],
) -> String {
    use std::fmt::Write as _;
    let mut line = String::from("riffdb-outbox-transition-frames-v1");
    for (label, value) in riffdb_storage_redb::OUTBOX_FRAME_CENSUS_LABELS_V1
        .into_iter()
        .zip(values)
    {
        let _ = write!(line, "\t{label}={value}");
    }
    line
}

pub(crate) fn format_archive_stages(values: [[u64; 3]; 3]) -> String {
    use std::fmt::Write as _;
    let mut line = String::from("riffdb-outbox-archive-stages-v1");
    for (label, [count, sum, maximum]) in riffdb_outbox::LOCAL_ARCHIVE_NATIVE_STAGE_LABELS_V1
        .into_iter()
        .zip(values)
    {
        let _ = write!(line, "\t{label}={count},{sum},{maximum}");
    }
    line
}

/// How many consecutive warm-up retries (10 ms apart, about five seconds) a
/// degraded outbox recovery takes before it is treated as degraded: a store
/// fenced without a capacity cause never warms, so the worker warns and backs
/// off instead of retrying every 10 ms forever (`ADR-0420` decision 8).
const RECOVERY_WARMING_ATTEMPTS: u32 = 500;

/// The next retry of a degraded outbox recovery.
#[derive(Debug, Eq, PartialEq)]
struct RecoveryRetryStep {
    warn: bool,
    delay_ms: u64,
}

/// Consecutive degraded recoveries since the last ready one.
#[derive(Debug, Default)]
struct RecoveryRetry {
    warming_attempts: u32,
}

impl RecoveryRetry {
    /// A warm-up is retried in 10 ms without a warning for a bounded number
    /// of attempts; anything else, and a warm-up past that bound, is warned
    /// about and retried after a second.
    fn after(&mut self, error: &riffdb_outbox::OutboxWorkerError) -> RecoveryRetryStep {
        if recovery_is_warming(error) && self.warming_attempts < RECOVERY_WARMING_ATTEMPTS {
            self.warming_attempts += 1;
            return RecoveryRetryStep {
                warn: false,
                delay_ms: 10,
            };
        }
        RecoveryRetryStep {
            warn: true,
            delay_ms: 1000,
        }
    }
}

/// Whether a degraded outbox recovery is waiting for storage to warm, and is
/// retried at once without a warning. A refusal for storage capacity is not:
/// it is warned about and retried with the ordinary backoff (`ADR-0420`
/// decision 8).
fn recovery_is_warming(error: &riffdb_outbox::OutboxWorkerError) -> bool {
    matches!(
        error,
        riffdb_outbox::OutboxWorkerError::Storage(storage)
            if storage.kind() == riffdb_storage_api::StorageErrorKind::Unavailable
                && storage.capacity_refusal().is_none()
    )
}

#[cfg(test)]
mod recovery_warming_tests {
    use riffdb_storage_api::{StorageCapacityRefusal, StorageError, StorageErrorKind};

    /// Storage refusing a recovery for capacity is no warm-up: the worker
    /// warns and backs off rather than retrying every 10 ms (`ADR-0420`
    /// decision 8).
    // req: TXN-042
    #[test]
    fn a_capacity_refusal_is_not_a_storage_warm_up() {
        let warming = riffdb_outbox::OutboxWorkerError::Storage(StorageError::new(
            StorageErrorKind::Unavailable,
            None,
        ));
        assert!(super::recovery_is_warming(&warming));
        for reason in [
            StorageCapacityRefusal::OverlayCeiling,
            StorageCapacityRefusal::StorageExhausted,
        ] {
            let refused =
                riffdb_outbox::OutboxWorkerError::Storage(StorageError::capacity_refused(reason));
            assert!(!super::recovery_is_warming(&refused));
        }
    }

    /// A store fenced without a capacity cause reads as warming forever: the
    /// worker retries it quietly only for a bounded number of attempts, then
    /// warns and backs off as for a capacity refusal.
    // req: TXN-042
    #[test]
    fn a_warm_up_that_never_ends_is_warned_about_and_backed_off() {
        let warming = riffdb_outbox::OutboxWorkerError::Storage(StorageError::new(
            StorageErrorKind::Unavailable,
            None,
        ));
        let mut retry = super::RecoveryRetry::default();
        for _ in 0..super::RECOVERY_WARMING_ATTEMPTS {
            assert_eq!(
                retry.after(&warming),
                super::RecoveryRetryStep {
                    warn: false,
                    delay_ms: 10
                }
            );
        }
        for _ in 0..3 {
            assert_eq!(
                retry.after(&warming),
                super::RecoveryRetryStep {
                    warn: true,
                    delay_ms: 1000
                }
            );
        }
        let refused = riffdb_outbox::OutboxWorkerError::Storage(StorageError::capacity_refused(
            StorageCapacityRefusal::StorageExhausted,
        ));
        assert!(super::RecoveryRetry::default().after(&refused).warn);
    }
}

#[cfg(test)]
mod native_stage_diagnostic_tests {
    // req: EFF-002, STO-020, END-008
    #[test]
    fn archive_stage_diagnostic_is_closed_bounded_numeric_and_distinct_from_primary_timings() {
        let line = super::format_archive_stages([[u64::MAX; 3]; 3]);
        assert!(line.len() <= 384);
        let fields: Vec<_> = line.split('\t').collect();
        assert_eq!(fields[0], "riffdb-outbox-archive-stages-v1");
        assert_eq!(fields.len(), 4);
        for (field, expected) in fields[1..]
            .iter()
            .zip(riffdb_outbox::LOCAL_ARCHIVE_NATIVE_STAGE_LABELS_V1)
        {
            let (label, values) = field.split_once('=').unwrap();
            assert_eq!(label, expected);
            assert_eq!(
                values
                    .split(',')
                    .map(|value| value.parse::<u64>().unwrap())
                    .collect::<Vec<_>>(),
                vec![u64::MAX; 3]
            );
        }
    }
    // req: STO-030, STO-031, END-008
    #[test]
    fn outbox_native_stage_diagnostic_is_closed_bounded_and_numeric() {
        let line = super::format_native_stages(
            [[u64::MAX; 3]; riffdb_storage_redb::OUTBOX_NATIVE_STAGES_V1],
        );
        assert!(line.len() <= 1024);
        let fields: Vec<_> = line.split('\t').skip(1).collect();
        assert_eq!(fields.len(), riffdb_storage_redb::OUTBOX_NATIVE_STAGES_V1);
        for (field, expected) in fields
            .into_iter()
            .zip(riffdb_storage_redb::OUTBOX_NATIVE_STAGE_LABELS_V1)
        {
            let (label, values) = field.split_once('=').unwrap();
            assert_eq!(label, expected);
            assert_eq!(
                values
                    .split(',')
                    .map(|value| value.parse::<u64>().unwrap())
                    .collect::<Vec<_>>(),
                vec![u64::MAX; 3]
            );
        }
    }

    // req: EFF-001, EFF-002, EFF-003, NET-002, NET-003
    #[tokio::test]
    async fn webhook_outbox_connector_delivers_idempotent_events_and_classifies_retry_and_dead_letter()
     {
        use std::collections::VecDeque;
        use std::fs;
        use std::num::NonZeroU32;
        #[cfg(unix)]
        use std::os::unix::fs::PermissionsExt;
        use std::sync::{Arc, Mutex};

        use riffdb_config::{
            CanonicalHttpsEndpoint, DirectTlsListenerConfig, ListenerBounds, ProtectedFilePath,
            ServerTlsFiles, issue_tls_bundle, write_protected_pem_file,
        };
        use riffdb_outbox::{
            ConnectorDestinationKind, ConnectorDisposition, ConnectorIdempotency, DeliveryAttempt,
            OutboxConnector,
        };
        use riffdb_storage_api::{
            OutboxDestinationIdV1, StoredDurableEventV1, derive_event_hash_v1,
        };
        use riffdb_types::{
            CanonicalRecord, CanonicalValue, CommitSequence, EventId, EventTypeId, FieldId,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        use crate::config::{ConfiguredOutbox, ServerConfig};
        use crate::daemon::load_http1_tls_acceptor;

        let temp = tempfile::TempDir::with_prefix("riffdb-webhook-outbox-").expect("temp dir");
        #[cfg(unix)]
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700))
            .expect("chmod 0700 temp dir");

        // 1. Remote cleartext http:// webhook destination fails closed at config parse time (NET-002)
        let bad_config_path = temp.path().join("bad-outbox.toml");
        fs::write(
            &bad_config_path,
            format!(
                "[server]\ndatabase = '{0}/db.redb'\ncapability_keys = '{0}/cap.keys'\nidempotency_keys = '{0}/idem.keys'\n\
                 [maintenance]\nbackup_root = '{0}/backups'\nprojections_root = '{0}/projections'\n\
                 [maintenance.outbox]\nkind = 'http_webhook'\nendpoint = 'http://198.51.100.20:8080/events'\n",
                temp.path().display()
            ),
        )
        .expect("write bad outbox config");
        assert!(
            ServerConfig::parse_config_file(&bad_config_path, temp.path()).is_err(),
            "remote cleartext HTTP outbox webhook must fail closed"
        );

        // 2. Provision verified TLS materials and mode-0600 bearer token for the HTTPS webhook receiver
        let token_path = temp.path().join("webhook-token.secret");
        fs::write(&token_path, b"broker-webhook-secret-token\n").expect("write webhook token");
        #[cfg(unix)]
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600))
            .expect("chmod 0600 webhook token");

        let ca_cert_path = temp.path().join("ca.pem");
        let server_cert_path = temp.path().join("server.pem");
        let server_key_path = temp.path().join("server.key");
        let endpoint = CanonicalHttpsEndpoint::parse("https://127.0.0.1:8443")
            .expect("parse canonical endpoint");
        let bundle = issue_tls_bundle(&riffdb_config::SystemRandom::new(), &endpoint, 30, false)
            .expect("issue tls bundle");
        write_protected_pem_file(&ca_cert_path, bundle.ca().certificate_pem(), false)
            .expect("write ca.pem");
        write_protected_pem_file(&server_cert_path, bundle.server().certificate_pem(), false)
            .expect("write server.pem");
        write_protected_pem_file(&server_key_path, bundle.server().private_key_pem(), true)
            .expect("write server.key");

        let std_listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("bind mock webhook server");
        std_listener
            .set_nonblocking(true)
            .expect("nonblocking webhook listener");
        let webhook_addr = std_listener.local_addr().expect("webhook local addr");

        let tls_files = ServerTlsFiles::new(
            ProtectedFilePath::new(&server_cert_path).expect("server cert"),
            ProtectedFilePath::new(&server_key_path).expect("server key"),
        )
        .expect("server tls files");
        let listener_cfg = DirectTlsListenerConfig::new(
            webhook_addr,
            CanonicalHttpsEndpoint::parse(&format!("https://{webhook_addr}"))
                .expect("webhook https endpoint"),
            tls_files,
            ListenerBounds::alpha_default(),
        )
        .expect("direct tls listener config");
        let tls_acceptor = load_http1_tls_acceptor(&listener_cfg).expect("load tls acceptor");

        // Scripted responses: 1st -> 200 OK, 2nd -> 429 Too Many Requests, 3rd -> 422 Unprocessable Entity
        let scripted_statuses = Arc::new(Mutex::new(VecDeque::from([
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
            "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
            "HTTP/1.1 422 Unprocessable Entity\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        ])));
        let (received_tx, mut received_rx) =
            tokio::sync::mpsc::unbounded_channel::<(String, serde_json::Value)>();

        let statuses_for_task = Arc::clone(&scripted_statuses);
        let server_task = tokio::spawn(async move {
            let listener =
                tokio::net::TcpListener::from_std(std_listener).expect("tokio webhook listener");
            while let Ok((tcp, _)) = listener.accept().await {
                let acceptor = tls_acceptor.clone();
                let tx = received_tx.clone();
                let response_line = statuses_for_task
                    .lock()
                    .expect("lock statuses")
                    .pop_front()
                    .unwrap_or(
                        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    );
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let mut buf = Vec::new();
                    let mut chunk = [0_u8; 4096];
                    loop {
                        let Ok(n) = tls.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(sep_idx) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let body_start = sep_idx + 4;
                            let head_str = String::from_utf8_lossy(&buf[..sep_idx]);
                            let content_len = head_str
                                .lines()
                                .find_map(|line| {
                                    let (k, v) = line.split_once(':')?;
                                    if k.trim().eq_ignore_ascii_case("content-length") {
                                        v.trim().parse::<usize>().ok()
                                    } else {
                                        None
                                    }
                                })
                                .unwrap_or(0);
                            if buf.len() >= body_start + content_len {
                                let head = head_str.into_owned();
                                let body_slice = &buf[body_start..body_start + content_len];
                                if let Ok(json) =
                                    serde_json::from_slice::<serde_json::Value>(body_slice)
                                {
                                    let _ = tx.send((head, json));
                                }
                                let _ = tls.write_all(response_line.as_bytes()).await;
                                let _ = tls.shutdown().await;
                                break;
                            }
                        }
                    }
                });
            }
        });

        // 3. Parse valid `[maintenance.outbox]` with `kind = "http_webhook"`
        let valid_config_path = temp.path().join("valid-outbox.toml");
        fs::write(
            &valid_config_path,
            format!(
                "[server]\ndatabase = '{0}/db.redb'\ncapability_keys = '{0}/cap.keys'\nidempotency_keys = '{0}/idem.keys'\n\
                 [maintenance]\nbackup_root = '{0}/backups'\nprojections_root = '{0}/projections'\n\
                 [maintenance.outbox]\nkind = 'http_webhook'\ndestination_id = 'broker/orders'\nendpoint = 'https://{webhook_addr}/v1/events'\nca_certificate_path = '{1}'\nbearer_token_path = '{2}'\ntimeout_seconds = 5\nmax_attempts = 8\n",
                temp.path().display(),
                ca_cert_path.display(),
                token_path.display(),
            ),
        )
        .expect("write valid outbox config");
        let parsed_config =
            ServerConfig::parse_config_file(&valid_config_path, temp.path()).expect("parse config");
        let Some(ConfiguredOutbox::HttpWebhook(webhook_cfg)) =
            parsed_config.databases()[0].outbox().cloned()
        else {
            panic!("expected ConfiguredOutbox::HttpWebhook");
        };

        let connector = super::VerifiedWebhookConnector::new(webhook_cfg.clone());
        assert_eq!(
            connector.declaration().destination_kind(),
            ConnectorDestinationKind::HttpWebhook
        );
        assert_eq!(
            connector.declaration().idempotency(),
            ConnectorIdempotency::EventId
        );

        let event_id = EventId::new(CommitSequence::first(), 0);
        let event_type = EventTypeId::try_from(7).expect("event type");
        let payload = CanonicalRecord::new(vec![(
            FieldId::try_from(1).expect("field id"),
            CanonicalValue::string("order-created-42").expect("string value"),
        )])
        .expect("canonical payload");
        let event_hash = derive_event_hash_v1(event_id, event_type, &payload).expect("event hash");
        let stored_event =
            StoredDurableEventV1::new(event_id, event_type, payload, event_hash).expect("event");
        let destination_id = OutboxDestinationIdV1::new("broker/orders").expect("dest id");

        // Attempt 1: 200 OK -> Accepted
        let disp1 = tokio::task::spawn_blocking({
            let stored_event = stored_event.clone();
            let destination_id = destination_id.clone();
            let webhook_cfg = webhook_cfg.clone();
            move || {
                let mut conn = super::VerifiedWebhookConnector::new(webhook_cfg);
                let attempt = DeliveryAttempt::new(
                    &stored_event,
                    NonZeroU32::new(1).expect("attempt 1"),
                    &destination_id,
                    NonZeroU32::new(5).expect("timeout"),
                );
                conn.deliver(attempt)
            }
        })
        .await
        .expect("join attempt 1");
        assert_eq!(disp1, ConnectorDisposition::Accepted);

        let (head1, json1) = received_rx.recv().await.expect("received webhook 1");
        let expected_event_id_hex = super::hex_encode(&event_id.to_be_bytes());
        assert!(head1.starts_with("POST /v1/events HTTP/1.1"));
        assert!(
            head1
                .to_ascii_lowercase()
                .contains(&format!("idempotency-key: {expected_event_id_hex}"))
        );
        assert!(
            head1
                .to_ascii_lowercase()
                .contains("authorization: bearer broker-webhook-secret-token")
        );
        assert_eq!(json1["schema"], "riffdb.outbox.webhook.v1");
        assert_eq!(json1["event_id"], expected_event_id_hex);
        assert_eq!(json1["event_type_id"], 7);
        assert_eq!(json1["destination_id"], "broker/orders");
        assert_eq!(json1["attempt"], 1);
        assert_eq!(json1["fields"][0]["value"], "order-created-42");

        // Attempt 2: 429 Too Many Requests -> Retryable
        let disp2 = tokio::task::spawn_blocking({
            let stored_event = stored_event.clone();
            let destination_id = destination_id.clone();
            let webhook_cfg = webhook_cfg.clone();
            move || {
                let mut conn = super::VerifiedWebhookConnector::new(webhook_cfg);
                let attempt = DeliveryAttempt::new(
                    &stored_event,
                    NonZeroU32::new(2).expect("attempt 2"),
                    &destination_id,
                    NonZeroU32::new(5).expect("timeout"),
                );
                conn.deliver(attempt)
            }
        })
        .await
        .expect("join attempt 2");
        assert!(matches!(disp2, ConnectorDisposition::Retryable { .. }));

        // Attempt 3: 422 Unprocessable Entity -> PermanentFailure (DeadLetter)
        let disp3 = tokio::task::spawn_blocking({
            let stored_event = stored_event.clone();
            let destination_id = destination_id.clone();
            move || {
                let mut conn = super::VerifiedWebhookConnector::new(webhook_cfg);
                let attempt = DeliveryAttempt::new(
                    &stored_event,
                    NonZeroU32::new(3).expect("attempt 3"),
                    &destination_id,
                    NonZeroU32::new(5).expect("timeout"),
                );
                conn.deliver(attempt)
            }
        })
        .await
        .expect("join attempt 3");
        assert!(matches!(
            disp3,
            ConnectorDisposition::PermanentFailure { .. }
        ));

        // Attempt 4: Slow trickle receiver sending 1 byte every 70ms (each interval shorter
        // than the 250ms overall deadline, but total trickle > 1,000ms) must be cut off
        // by the overall operation deadline rather than resetting the timeout per read.
        let trickle_listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("bind trickle webhook server");
        trickle_listener
            .set_nonblocking(true)
            .expect("nonblocking trickle listener");
        let trickle_addr = trickle_listener.local_addr().expect("trickle local addr");
        let trickle_task = tokio::spawn(async move {
            let listener = tokio::net::TcpListener::from_std(trickle_listener)
                .expect("tokio trickle listener");
            if let Ok((mut tcp, _)) = listener.accept().await {
                let mut sink = [0_u8; 4096];
                let _ = tcp.read(&mut sink).await;
                for &byte in b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}" {
                    if tcp.write_all(&[byte]).await.is_err() {
                        break;
                    }
                    let _ = tcp.flush().await;
                    tokio::time::sleep(std::time::Duration::from_millis(70)).await;
                }
            }
        });

        let trickle_config_path = temp.path().join("trickle-outbox.toml");
        fs::write(
            &trickle_config_path,
            format!(
                "[server]\ndatabase = '{0}/db.redb'\ncapability_keys = '{0}/cap.keys'\nidempotency_keys = '{0}/idem.keys'\n\
                 [maintenance]\nbackup_root = '{0}/backups'\nprojections_root = '{0}/projections'\n\
                 [maintenance.outbox]\nkind = 'http_webhook'\ndestination_id = 'broker/orders'\nendpoint = 'http://{trickle_addr}/v1/events'\ntimeout_seconds = 1\nmax_attempts = 8\n",
                temp.path().display(),
            ),
        )
        .expect("write trickle outbox config");
        let trickle_parsed = ServerConfig::parse_config_file(&trickle_config_path, temp.path())
            .expect("parse trickle config");
        let Some(ConfiguredOutbox::HttpWebhook(trickle_webhook_cfg)) =
            trickle_parsed.databases()[0].outbox().cloned()
        else {
            panic!("expected ConfiguredOutbox::HttpWebhook");
        };

        let trickle_start = std::time::Instant::now();
        let disp4 = tokio::task::spawn_blocking({
            let stored_event = stored_event.clone();
            let destination_id = destination_id.clone();
            move || {
                let mut conn = super::VerifiedWebhookConnector::with_timeout_override(
                    trickle_webhook_cfg,
                    std::time::Duration::from_millis(250),
                );
                let attempt = DeliveryAttempt::new(
                    &stored_event,
                    NonZeroU32::new(4).expect("attempt 4"),
                    &destination_id,
                    NonZeroU32::new(1).expect("timeout"),
                );
                conn.deliver(attempt)
            }
        })
        .await
        .expect("join attempt 4");
        let trickle_elapsed = trickle_start.elapsed();
        assert!(
            matches!(disp4, ConnectorDisposition::Retryable { .. }),
            "slow trickle response exceeding overall deadline must fail as retryable, got {disp4:?}"
        );
        assert!(
            trickle_elapsed < std::time::Duration::from_millis(900),
            "overall deadline must bound total delivery duration even when bytes arrive every 70ms (elapsed: {trickle_elapsed:?})"
        );

        // Attempt 5: Stalled DNS resolution on HTTPS webhook is bounded by the overall
        // delivery deadline and does not spawn unbounded resolver threads while stalled.
        let dns_config_path = temp.path().join("dns-outbox.toml");
        fs::write(
            &dns_config_path,
            format!(
                "[server]\ndatabase = '{0}/db.redb'\ncapability_keys = '{0}/cap.keys'\nidempotency_keys = '{0}/idem.keys'\n\
                 [maintenance]\nbackup_root = '{0}/backups'\nprojections_root = '{0}/projections'\n\
                 [maintenance.outbox]\nkind = 'http_webhook'\ndestination_id = 'broker/orders'\nendpoint = 'https://webhook.example.com:8443/v1/events'\nca_certificate_path = '{1}'\nbearer_token_path = '{2}'\ntimeout_seconds = 1\nmax_attempts = 8\n",
                temp.path().display(),
                ca_cert_path.display(),
                token_path.display(),
            ),
        )
        .expect("write dns outbox config");
        let dns_parsed = ServerConfig::parse_config_file(&dns_config_path, temp.path())
            .expect("parse dns config");
        let Some(ConfiguredOutbox::HttpWebhook(dns_webhook_cfg)) =
            dns_parsed.databases()[0].outbox().cloned()
        else {
            panic!("expected ConfiguredOutbox::HttpWebhook");
        };

        let resolver_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (release_dns_tx, release_dns_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let release_dns_rx = Arc::new(Mutex::new(release_dns_rx));
        let resolver_calls_for_hook = Arc::clone(&resolver_calls);
        let release_for_hook = Arc::clone(&release_dns_rx);
        let stalled_hook: super::WebhookResolverHook = Arc::new(move |_host, _port| {
            resolver_calls_for_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _ = release_for_hook
                .lock()
                .expect("lock release_dns_rx")
                .recv_timeout(std::time::Duration::from_secs(5));
            None
        });

        let dns_start = std::time::Instant::now();
        let (disp5_first, disp5_second) = tokio::task::spawn_blocking({
            let stored_event = stored_event.clone();
            let destination_id = destination_id.clone();
            move || {
                let mut conn = super::VerifiedWebhookConnector::with_test_hooks(
                    dns_webhook_cfg,
                    std::time::Duration::from_millis(200),
                    stalled_hook,
                );
                let attempt_a = DeliveryAttempt::new(
                    &stored_event,
                    NonZeroU32::new(5).expect("attempt 5"),
                    &destination_id,
                    NonZeroU32::new(1).expect("timeout"),
                );
                let first = conn.deliver(attempt_a);
                let attempt_b = DeliveryAttempt::new(
                    &stored_event,
                    NonZeroU32::new(6).expect("attempt 6"),
                    &destination_id,
                    NonZeroU32::new(1).expect("timeout"),
                );
                let second = conn.deliver(attempt_b);
                (first, second)
            }
        })
        .await
        .expect("join attempt 5");
        let dns_elapsed = dns_start.elapsed();
        let _ = release_dns_tx.send(());
        assert!(matches!(
            disp5_first,
            ConnectorDisposition::Retryable { .. }
        ));
        assert!(matches!(
            disp5_second,
            ConnectorDisposition::Retryable { .. }
        ));
        assert_eq!(
            resolver_calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "stalled DNS resolver must not spawn additional concurrent resolver threads"
        );
        assert!(
            dns_elapsed < std::time::Duration::from_millis(800),
            "stalled DNS resolution must be cut off by the delivery deadline (elapsed: {dns_elapsed:?})"
        );

        trickle_task.abort();
        server_task.abort();
    }
}

/// The webhook connector keeps its destination's connection alive between
/// deliveries, as HTTP/1.1 clients do, and reuses it only when the last
/// response was read to its framed end, the peer has not closed it, it is
/// younger than its maximum age and its trust root is unchanged.
#[cfg(test)]
mod webhook_keep_alive_tests {
    use std::io::{BufRead as _, BufReader, Read, Write};
    use std::num::NonZeroU32;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    use riffdb_outbox::{ConnectorDisposition, DeliveryAttempt, OutboxConnector as _};
    use riffdb_storage_api::{OutboxDestinationIdV1, StoredDurableEventV1, derive_event_hash_v1};
    use riffdb_types::{
        CanonicalRecord, CanonicalValue, CommitSequence, EventId, EventTypeId, FieldId,
    };
    use tokio_rustls::rustls::{ServerConfig as TlsServerConfig, ServerConnection, StreamOwned};

    use crate::config::{ConfiguredOutbox, ConfiguredWebhookOutbox, ServerConfig};

    /// What the test server does with the request it numbers `n` from zero.
    enum Reply {
        /// Writes these bytes and keeps the connection.
        Keep(Vec<u8>),
        /// Writes these bytes, closes the connection, and signals it closed.
        ThenClose(Vec<u8>),
        /// Closes the connection without answering.
        Drop,
    }

    /// One accepted server connection, cleartext or TLS.
    trait Duplex: Read + Write + Send {
        /// Closes the connection, TLS first when it has a session.
        fn close(&mut self);
    }

    impl Duplex for std::net::TcpStream {
        fn close(&mut self) {
            let _ = self.shutdown(std::net::Shutdown::Both);
        }
    }

    impl Duplex for StreamOwned<ServerConnection, std::net::TcpStream> {
        fn close(&mut self) {
            self.conn.send_close_notify();
            let _ = self.flush();
            let _ = self.sock.shutdown(std::net::Shutdown::Both);
        }
    }

    type Accept = Arc<dyn Fn(std::net::TcpStream) -> Option<Box<dyn Duplex>> + Send + Sync>;

    struct Server {
        address: std::net::SocketAddr,
        connections: Arc<AtomicUsize>,
        requests: Arc<AtomicUsize>,
        closed: mpsc::Receiver<()>,
    }

    /// A loopback webhook server answering request `n` with `reply(n)`.
    fn serve(reply: fn(usize) -> Reply) -> Server {
        serve_with(
            reply,
            Arc::new(|tcp| Some(Box::new(tcp) as Box<dyn Duplex>)),
        )
    }

    /// As [`serve`], over TLS with `config`.
    fn serve_tls(reply: fn(usize) -> Reply, config: Arc<TlsServerConfig>) -> Server {
        serve_with(
            reply,
            Arc::new(move |tcp| {
                let connection = ServerConnection::new(Arc::clone(&config)).ok()?;
                Some(Box::new(StreamOwned::new(connection, tcp)) as Box<dyn Duplex>)
            }),
        )
    }

    fn serve_with(reply: fn(usize) -> Reply, accept: Accept) -> Server {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let connections = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let (closed_tx, closed) = mpsc::channel();
        let (accepted, served) = (Arc::clone(&connections), Arc::clone(&requests));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                accepted.fetch_add(1, Ordering::SeqCst);
                let Some(stream) = accept(stream) else {
                    continue;
                };
                let mut reader = BufReader::new(stream);
                loop {
                    let mut length = 0;
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    loop {
                        line.clear();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                        let lower = line.to_ascii_lowercase();
                        if let Some(value) = lower.strip_prefix("content-length:") {
                            length = value.trim().parse().expect("length");
                        }
                    }
                    let mut body = vec![0_u8; length];
                    if reader.read_exact(&mut body).is_err() {
                        break;
                    }
                    let writer = reader.get_mut();
                    match reply(served.fetch_add(1, Ordering::SeqCst)) {
                        Reply::Keep(bytes) => {
                            writer.write_all(&bytes).expect("reply");
                            writer.flush().expect("flush");
                        }
                        Reply::ThenClose(bytes) => {
                            writer.write_all(&bytes).expect("reply");
                            writer.close();
                            let _ = closed_tx.send(());
                            break;
                        }
                        Reply::Drop => {
                            writer.close();
                            let _ = closed_tx.send(());
                            break;
                        }
                    }
                }
            }
        });
        Server {
            address,
            connections,
            requests,
            closed,
        }
    }

    fn config(address: std::net::SocketAddr) -> (tempfile::TempDir, ConfiguredWebhookOutbox) {
        let temp = tempfile::TempDir::with_prefix("riffdb-webhook-keep-alive-").expect("temp");
        let path = temp.path().join("outbox.toml");
        std::fs::write(
            &path,
            format!(
                "[server]\ndatabase = '{0}/db.redb'\ncapability_keys = '{0}/cap.keys'\nidempotency_keys = '{0}/idem.keys'\n\
                 [maintenance]\nbackup_root = '{0}/backups'\nprojections_root = '{0}/projections'\n\
                 [maintenance.outbox]\nkind = 'http_webhook'\ndestination_id = 'broker/orders'\nendpoint = 'http://{address}/v1/events'\ntimeout_seconds = 5\nmax_attempts = 8\n",
                temp.path().display(),
            ),
        )
        .expect("config");
        let parsed = ServerConfig::parse_config_file(&path, temp.path()).expect("parse");
        let Some(ConfiguredOutbox::HttpWebhook(webhook)) = parsed.databases()[0].outbox().cloned()
        else {
            panic!("expected a webhook outbox");
        };
        (temp, webhook)
    }

    /// A verified HTTPS destination on loopback: its server's TLS
    /// configuration, the trust root's path, and a connector configuration
    /// that trusts it.
    struct TlsDestination {
        temp: tempfile::TempDir,
        ca: std::path::PathBuf,
        server: Arc<TlsServerConfig>,
    }

    fn tls_destination() -> TlsDestination {
        use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
        #[cfg(unix)]
        use std::os::unix::fs::PermissionsExt as _;
        let temp = tempfile::TempDir::with_prefix("riffdb-webhook-tls-keep-alive-").expect("temp");
        #[cfg(unix)]
        std::fs::set_permissions(temp.path(), std::fs::Permissions::from_mode(0o700))
            .expect("chmod");
        let endpoint = riffdb_config::CanonicalHttpsEndpoint::parse("https://127.0.0.1:8443")
            .expect("endpoint");
        let bundle = riffdb_config::issue_tls_bundle(
            &riffdb_config::SystemRandom::new(),
            &endpoint,
            30,
            false,
        )
        .expect("bundle");
        let ca = temp.path().join("ca.pem");
        riffdb_config::write_protected_pem_file(&ca, bundle.ca().certificate_pem(), false)
            .expect("ca");
        let chain = CertificateDer::pem_slice_iter(bundle.server().certificate_pem().as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .expect("chain");
        let key = PrivateKeyDer::from_pem_slice(bundle.server().private_key_pem().as_bytes())
            .expect("key");
        let server = TlsServerConfig::builder_with_provider(Arc::new(
            tokio_rustls::rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .expect("server config");
        TlsDestination {
            temp,
            ca,
            server: Arc::new(server),
        }
    }

    impl TlsDestination {
        fn connector(&self, address: std::net::SocketAddr) -> super::VerifiedWebhookConnector {
            let path = self.temp.path().join("outbox.toml");
            std::fs::write(
                &path,
                format!(
                    "[server]\ndatabase = '{0}/db.redb'\ncapability_keys = '{0}/cap.keys'\nidempotency_keys = '{0}/idem.keys'\n\
                     [maintenance]\nbackup_root = '{0}/backups'\nprojections_root = '{0}/projections'\n\
                     [maintenance.outbox]\nkind = 'http_webhook'\ndestination_id = 'broker/orders'\nendpoint = 'https://{address}/v1/events'\nca_certificate_path = '{1}'\ntimeout_seconds = 5\nmax_attempts = 8\n",
                    self.temp.path().display(),
                    self.ca.display(),
                ),
            )
            .expect("config");
            let parsed = ServerConfig::parse_config_file(&path, self.temp.path()).expect("parse");
            let Some(ConfiguredOutbox::HttpWebhook(webhook)) =
                parsed.databases()[0].outbox().cloned()
            else {
                panic!("expected a webhook outbox");
            };
            super::VerifiedWebhookConnector::new(webhook)
        }

        /// Replaces the trust root with another authority's certificate, by
        /// renaming a new file over it as an operator's rotation does. The
        /// destination's certificate does not chain to it.
        fn rotate_trust_root(&self) {
            let endpoint = riffdb_config::CanonicalHttpsEndpoint::parse("https://127.0.0.1:8443")
                .expect("endpoint");
            let other = riffdb_config::issue_tls_bundle(
                &riffdb_config::SystemRandom::new(),
                &endpoint,
                30,
                false,
            )
            .expect("bundle");
            let staged = self.temp.path().join("ca.pem.next");
            riffdb_config::write_protected_pem_file(&staged, other.ca().certificate_pem(), false)
                .expect("staged ca");
            std::fs::rename(&staged, &self.ca).expect("rotate ca");
        }
    }

    fn deliver(
        connector: &mut super::VerifiedWebhookConnector,
        sequence: u64,
    ) -> ConnectorDisposition {
        let event_id = EventId::new(CommitSequence::new(sequence).expect("sequence"), 0);
        let event_type = EventTypeId::try_from(7).expect("event type");
        let payload = CanonicalRecord::new(vec![(
            FieldId::try_from(1).expect("field"),
            CanonicalValue::U64(sequence),
        )])
        .expect("payload");
        let hash = derive_event_hash_v1(event_id, event_type, &payload).expect("hash");
        let event = StoredDurableEventV1::new(event_id, event_type, payload, hash).expect("event");
        let destination = OutboxDestinationIdV1::new("broker/orders").expect("destination");
        connector.deliver(DeliveryAttempt::new(
            &event,
            NonZeroU32::MIN,
            &destination,
            NonZeroU32::new(5).expect("timeout"),
        ))
    }

    fn no_content() -> Vec<u8> {
        b"HTTP/1.1 204 No Content\r\n\r\n".to_vec()
    }

    // req: EFF-001, NET-003
    #[test]
    fn serial_deliveries_share_one_kept_alive_connection() {
        let server = serve(|_| Reply::Keep(no_content()));
        let (_temp, webhook) = config(server.address);
        let mut connector = super::VerifiedWebhookConnector::new(webhook);
        for sequence in 1..=8 {
            assert_eq!(
                deliver(&mut connector, sequence),
                ConnectorDisposition::Accepted
            );
        }
        assert_eq!(server.requests.load(Ordering::SeqCst), 8);
        assert_eq!(
            server.connections.load(Ordering::SeqCst),
            1,
            "eight deliveries opened more than one connection"
        );
    }

    /// Chunked and length-framed bodies keep the connection; a response that
    /// says `Connection: close`, or a peer that closed while idle, makes the
    /// next delivery connect afresh without failing.
    // req: EFF-001, NET-003
    #[test]
    fn a_closed_or_closing_connection_is_replaced_without_a_failure() {
        let server = serve(|request| match request {
            0 => Reply::Keep(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n"
                    .to_vec(),
            ),
            1 => Reply::Keep(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}".to_vec(),
            ),
            2 => Reply::ThenClose(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}".to_vec()),
            _ => Reply::Keep(no_content()),
        });
        let (_temp, webhook) = config(server.address);
        let mut connector = super::VerifiedWebhookConnector::new(webhook);
        for sequence in 1..=3 {
            assert_eq!(
                deliver(&mut connector, sequence),
                ConnectorDisposition::Accepted
            );
        }
        // The third response kept the connection, then the peer closed it.
        server
            .closed
            .recv()
            .expect("the server closed the connection");
        assert_eq!(deliver(&mut connector, 4), ConnectorDisposition::Accepted);
        assert_eq!(server.requests.load(Ordering::SeqCst), 4);
        assert_eq!(server.connections.load(Ordering::SeqCst), 3);
    }

    /// A kept-alive connection the peer closes while the request is in
    /// flight, before any response byte, is a stale pooled connection: the
    /// connector sends the request once more on a fresh connection within
    /// the same attempt, as mainstream HTTP clients do for a request with an
    /// idempotency key, and the destination deduplicates by event id.
    // req: EFF-001, EFF-002, EFF-003
    #[test]
    fn a_reused_connection_closed_before_any_response_byte_is_resent_once_on_a_fresh_one() {
        let server = serve(|request| match request {
            0 => Reply::Keep(no_content()),
            1 => Reply::Drop,
            _ => Reply::Keep(no_content()),
        });
        let (_temp, webhook) = config(server.address);
        let mut connector = super::VerifiedWebhookConnector::new(webhook);
        assert_eq!(deliver(&mut connector, 1), ConnectorDisposition::Accepted);
        assert_eq!(deliver(&mut connector, 2), ConnectorDisposition::Accepted);
        server
            .closed
            .recv()
            .expect("the server dropped the connection");
        assert_eq!(
            server.requests.load(Ordering::SeqCst),
            3,
            "the dropped request was sent once more"
        );
        assert_eq!(server.connections.load(Ordering::SeqCst), 2);
        assert!(!connector.last_failed());
    }

    /// The resend is for a stale pooled connection only: a fresh connection
    /// closed without a response, and a reused one that failed after a
    /// response byte arrived, end the attempt retryable without a resend;
    /// the outbox retries under the same event id.
    // req: EFF-001, EFF-002
    #[test]
    fn a_fresh_or_partly_answered_connection_failing_is_retryable_and_not_resent() {
        let server = serve(|request| match request {
            0 => Reply::Drop,
            1 => Reply::Keep(no_content()),
            2 => Reply::ThenClose(b"HTTP/1.1 2".to_vec()),
            _ => Reply::Keep(no_content()),
        });
        let (_temp, webhook) = config(server.address);
        let mut connector = super::VerifiedWebhookConnector::new(webhook);
        assert!(matches!(
            deliver(&mut connector, 1),
            ConnectorDisposition::Retryable { .. }
        ));
        server.closed.recv().expect("the server dropped it");
        assert_eq!(
            server.requests.load(Ordering::SeqCst),
            1,
            "a fresh one resent"
        );
        assert_eq!(deliver(&mut connector, 1), ConnectorDisposition::Accepted);
        assert!(matches!(
            deliver(&mut connector, 2),
            ConnectorDisposition::Retryable { .. }
        ));
        server.closed.recv().expect("the server closed it");
        assert_eq!(
            server.requests.load(Ordering::SeqCst),
            3,
            "a partly answered request was resent"
        );
        assert_eq!(server.connections.load(Ordering::SeqCst), 2);
    }

    /// Verified TLS connections are reused like cleartext ones.
    // req: EFF-001, NET-002, NET-003
    #[test]
    fn a_tls_connection_is_reused_within_its_maximum_age() {
        let destination = tls_destination();
        let server = serve_tls(
            |_| Reply::Keep(no_content()),
            Arc::clone(&destination.server),
        );
        let mut connector = destination.connector(server.address);
        for sequence in 1..=4 {
            assert_eq!(
                deliver(&mut connector, sequence),
                ConnectorDisposition::Accepted
            );
        }
        assert_eq!(server.requests.load(Ordering::SeqCst), 4);
        assert_eq!(server.connections.load(Ordering::SeqCst), 1);
    }

    /// A connection at its maximum age, measured from its handshake, is not
    /// reused however recently it carried a request: here the age is zero,
    /// so every delivery verifies a new handshake.
    // req: EFF-001, NET-002, NET-003
    #[test]
    fn a_tls_connection_past_its_maximum_age_is_not_reused() {
        let destination = tls_destination();
        let server = serve_tls(
            |_| Reply::Keep(no_content()),
            Arc::clone(&destination.server),
        );
        let mut connector = destination
            .connector(server.address)
            .with_max_age(Duration::ZERO);
        for sequence in 1..=3 {
            assert_eq!(
                deliver(&mut connector, sequence),
                ConnectorDisposition::Accepted
            );
        }
        assert_eq!(server.requests.load(Ordering::SeqCst), 3);
        assert_eq!(server.connections.load(Ordering::SeqCst), 3);
    }

    /// Rotating the configured trust root retires the pooled connection
    /// verified under the old one: the next delivery handshakes again under
    /// the new root, which the destination's certificate does not chain to,
    /// so it is refused rather than carried by the old session.
    // req: EFF-001, NET-002, NET-003
    #[test]
    fn a_tls_connection_is_not_reused_after_the_trust_root_changes() {
        let destination = tls_destination();
        let server = serve_tls(
            |_| Reply::Keep(no_content()),
            Arc::clone(&destination.server),
        );
        let mut connector = destination.connector(server.address);
        assert_eq!(deliver(&mut connector, 1), ConnectorDisposition::Accepted);
        destination.rotate_trust_root();
        assert!(matches!(
            deliver(&mut connector, 2),
            ConnectorDisposition::Retryable { .. }
        ));
        assert_eq!(server.requests.load(Ordering::SeqCst), 1);
        assert_eq!(server.connections.load(Ordering::SeqCst), 2);
    }

    /// Bytes TLS has decrypted and buffered past the end of a response make
    /// the connection unusable, as unread bytes on the socket do: a response
    /// whose framed end falls exactly at the reader's 4 KiB read boundary,
    /// sent with one stray byte in the same record, leaves that byte in the
    /// TLS session's plaintext buffer, not on the socket.
    // req: EFF-001, NET-003
    #[test]
    fn plaintext_buffered_by_tls_past_a_response_retires_the_connection() {
        fn trailing_byte(request: usize) -> Reply {
            if request > 0 {
                return Reply::Keep(no_content());
            }
            let mut head = b"HTTP/1.1 200 OK\r\nContent-Length: 0000\r\n\r\n".to_vec();
            let body = 8_192 - head.len();
            let length = format!("{body:04}");
            let at = head.len() - 8;
            head[at..at + 4].copy_from_slice(length.as_bytes());
            head.resize(8_192, b'x');
            head.push(b'!');
            Reply::Keep(head)
        }
        let destination = tls_destination();
        let server = serve_tls(trailing_byte, Arc::clone(&destination.server));
        let mut connector = destination.connector(server.address);
        assert_eq!(deliver(&mut connector, 1), ConnectorDisposition::Accepted);
        assert_eq!(deliver(&mut connector, 2), ConnectorDisposition::Accepted);
        assert_eq!(server.requests.load(Ordering::SeqCst), 2);
        assert_eq!(
            server.connections.load(Ordering::SeqCst),
            2,
            "a connection with buffered plaintext was reused"
        );
    }
}
