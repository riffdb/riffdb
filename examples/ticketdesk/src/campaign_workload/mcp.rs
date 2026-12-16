//! Hosted MCP HTTP session driver (`ADR-0385` decision 7).
//!
//! Opens concurrent hosted MCP sessions over HTTP `/mcp` across multiple
//! capabilities, calls generated MCP tools (`tools/list`, `tools/call`),
//! reconnects when a session approaches its lifetime (900 s in campaign), and
//! cleanly deletes sessions on close.

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

/// Protocol version spoken by `riffdbd`'s hosted MCP listener.
pub const MCP_PROTOCOL_VERSION: &str = "2025-11-25";

/// One HTTP response from the hosted MCP endpoint.
#[derive(Clone, Debug)]
pub struct McpHttpResponse {
    /// HTTP status code.
    pub status: u16,
    /// Lowercased response headers.
    pub headers: BTreeMap<String, String>,
    /// Response body bytes.
    pub body: Vec<u8>,
}

/// One live hosted MCP session bound to a capability and database alias.
#[derive(Clone, Debug)]
pub struct HostedMcpSession {
    address: SocketAddr,
    database: String,
    bearer_token: String,
    session_id: String,
    created_at: Instant,
    next_id: u64,
}

impl HostedMcpSession {
    /// Opens a hosted MCP session (`initialize` + `notifications/initialized`).
    ///
    /// # Errors
    ///
    /// Returns an I/O error on transport failure or non-2xx initialization.
    pub async fn connect(
        address: SocketAddr,
        database: impl Into<String>,
        bearer_token: impl Into<String>,
    ) -> io::Result<Self> {
        let database = database.into();
        let bearer_token = bearer_token.into();
        let init_body = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": { "name": "riffdb-campaign-mcp", "version": "0.3.0" }
            }
        }))
        .map_err(io::Error::other)?;
        let resp = mcp_http_request(
            address,
            "POST",
            &database,
            &bearer_token,
            None,
            Some(&init_body),
        )
        .await?;
        if resp.status != 200 {
            return Err(io::Error::other(format!(
                "hosted MCP initialize returned HTTP {}",
                resp.status
            )));
        }
        let session_id = resp
            .headers
            .get("mcp-session-id")
            .cloned()
            .ok_or_else(|| io::Error::other("hosted MCP initialize omitted mcp-session-id"))?;
        let notify = br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
        let notify_resp = mcp_http_request(
            address,
            "POST",
            &database,
            &bearer_token,
            Some(&session_id),
            Some(notify),
        )
        .await?;
        if !(200..300).contains(&notify_resp.status) {
            return Err(io::Error::other(format!(
                "hosted MCP notifications/initialized returned HTTP {}",
                notify_resp.status
            )));
        }
        Ok(Self {
            address,
            database,
            bearer_token,
            session_id,
            created_at: Instant::now(),
            next_id: 2,
        })
    }

    /// Session identifier assigned by the server.
    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// Age of this session since initialization.
    #[must_use]
    pub fn age(&self) -> Duration {
        self.created_at.elapsed()
    }

    /// Calls `tools/list` on this session.
    ///
    /// # Errors
    ///
    /// Returns an I/O error on transport failure.
    pub async fn list_tools(&mut self) -> io::Result<McpHttpResponse> {
        let id = self.next_id;
        self.next_id += 1;
        let body = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/list",
            "params": {}
        }))
        .map_err(io::Error::other)?;
        mcp_http_request(
            self.address,
            "POST",
            &self.database,
            &self.bearer_token,
            Some(&self.session_id),
            Some(&body),
        )
        .await
    }

    /// Calls one named MCP tool with `arguments`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error on transport failure.
    pub async fn call_tool(&mut self, name: &str, arguments: Value) -> io::Result<McpHttpResponse> {
        let id = self.next_id;
        self.next_id += 1;
        let body = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": arguments
            }
        }))
        .map_err(io::Error::other)?;
        mcp_http_request(
            self.address,
            "POST",
            &self.database,
            &self.bearer_token,
            Some(&self.session_id),
            Some(&body),
        )
        .await
    }

    /// Explicitly terminates the session (`DELETE /mcp`).
    ///
    /// # Errors
    ///
    /// Returns an I/O error on transport failure.
    pub async fn delete(self) -> io::Result<u16> {
        let resp = mcp_http_request(
            self.address,
            "DELETE",
            &self.database,
            &self.bearer_token,
            Some(&self.session_id),
            None,
        )
        .await?;
        Ok(resp.status)
    }

    /// Reconnects this session if its age exceeds `renew_after`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if reconnect fails.
    pub async fn renew_if_due(&mut self, renew_after: Duration) -> io::Result<bool> {
        if self.age() < renew_after {
            return Ok(false);
        }
        let fresh = Self::connect(
            self.address,
            self.database.clone(),
            self.bearer_token.clone(),
        )
        .await?;
        let old = std::mem::replace(self, fresh);
        let _ = old.delete().await;
        Ok(true)
    }
}

/// Sends one HTTP/1.1 request to `/mcp` with `Connection: close`.
///
/// # Errors
///
/// Returns an I/O error if connecting, writing, or parsing HTTP fails.
pub async fn mcp_http_request(
    address: SocketAddr,
    method: &str,
    database: &str,
    bearer_token: &str,
    session_id: Option<&str>,
    body: Option<&[u8]>,
) -> io::Result<McpHttpResponse> {
    let mut stream = TcpStream::connect(address).await?;
    let payload = body.unwrap_or(&[]);
    let mut req = format!(
        "{method} /mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nAuthorization: Bearer {bearer_token}\r\nriffdb-database: {database}\r\nAccept: application/json, text/event-stream\r\nMcp-Protocol-Version: {MCP_PROTOCOL_VERSION}\r\nConnection: close\r\n",
        address.port()
    );
    if let Some(sid) = session_id {
        req.push_str(&format!("mcp-session-id: {sid}\r\n"));
    }
    if body.is_some() {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await?;
    if !payload.is_empty() {
        stream.write_all(payload).await?;
    }
    stream.flush().await?;

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    parse_http_response(&raw)
}

fn parse_http_response(raw: &[u8]) -> io::Result<McpHttpResponse> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| io::Error::other("malformed HTTP response from hosted MCP"))?;
    let head = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| io::Error::other("non-UTF-8 HTTP headers from hosted MCP"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| io::Error::other("empty HTTP status line"))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| io::Error::other("invalid HTTP status code"))?;
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    let body_raw = &raw[header_end + 4..];
    let body = if headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"))
    {
        decode_chunked(body_raw)?
    } else {
        body_raw.to_vec()
    };
    Ok(McpHttpResponse {
        status,
        headers,
        body,
    })
}

fn decode_chunked(mut input: &[u8]) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(crlf) = input.windows(2).position(|w| w == b"\r\n") {
        let len_str = std::str::from_utf8(&input[..crlf])
            .map_err(|_| io::Error::other("invalid chunk length"))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let len = usize::from_str_radix(len_str, 16)
            .map_err(|_| io::Error::other("invalid hex chunk length"))?;
        input = &input[crlf + 2..];
        if len == 0 {
            break;
        }
        if input.len() < len + 2 {
            return Err(io::Error::other("truncated chunked HTTP body"));
        }
        out.extend_from_slice(&input[..len]);
        input = &input[len + 2..];
    }
    Ok(out)
}
