// req: DRV-019
#![cfg(feature = "streamable-http")]
#![forbid(unsafe_code)]

//! Public-boundary test proving `HostedMcpHttpRegistration::set_suspended` returns
//! HTTP `503 Service Unavailable` with JSON-RPC `storage_unavailable` during transient
//! generation cutover while preserving `401` on missing credentials and keeping active
//! `Mcp-Session-Id` sessions intact once resumed.

#[allow(dead_code)]
#[path = "../examples/conformance_support/auth.rs"]
mod auth;
#[allow(dead_code)]
#[path = "../examples/conformance_support/backend.rs"]
mod backend;
#[allow(dead_code)]
#[path = "../examples/conformance_support/hosted.rs"]
mod hosted;

use backend::{CAPABILITY_TOKEN, ConformanceBackend};
use bytes::Bytes;
use hosted::hosted_registration;
use http::Request;
use http_body_util::{BodyExt, Full};
use riffdb_api_mcp::{MCP_PROTOCOL_VERSION, MCP_ROUTE};
use serde_json::{Value, json};
use tower_service::Service;

#[tokio::test]
async fn suspended_hosted_mcp_returns_503_storage_unavailable_and_preserves_session() {
    let authority = "127.0.0.1:17980";
    let (registration, _auth) = hosted_registration(
        authority.parse().expect("socket"),
        ConformanceBackend::default(),
    );
    let mut connection = registration
        .service_for_peer("127.0.0.1:54321".parse().expect("peer"))
        .expect("loopback peer");

    let init_payload = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": { "name": "hosted-suspension-test", "version": "1.0" }
        }
    }))
    .expect("json");
    let init_req = Request::builder()
        .method("POST")
        .uri(MCP_ROUTE)
        .header("host", authority)
        .header("origin", "http://127.0.0.1:3000")
        .header("authorization", format!("Bearer {CAPABILITY_TOKEN}"))
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", MCP_PROTOCOL_VERSION)
        .header("content-length", init_payload.len().to_string())
        .body(Full::new(Bytes::from(init_payload)))
        .expect("request");
    let init_resp = connection.call(init_req).await.expect("infallible");
    assert_eq!(init_resp.status().as_u16(), 200);
    let session_id = init_resp
        .headers()
        .get("mcp-session-id")
        .expect("mcp-session-id header")
        .to_str()
        .expect("ascii session id")
        .to_owned();

    let notify_payload = br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#.to_vec();
    let notify_req = Request::builder()
        .method("POST")
        .uri(MCP_ROUTE)
        .header("host", authority)
        .header("origin", "http://127.0.0.1:3000")
        .header("authorization", format!("Bearer {CAPABILITY_TOKEN}"))
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", MCP_PROTOCOL_VERSION)
        .header("mcp-session-id", &session_id)
        .header("content-length", notify_payload.len().to_string())
        .body(Full::new(Bytes::from(notify_payload)))
        .expect("request");
    let notify_resp = connection.call(notify_req).await.expect("infallible");
    assert!(notify_resp.status().is_success());

    // Suspend: missing bearer header MUST still return 401; authenticated request MUST return
    // 503 with JSON-RPC `storage_unavailable` (`code: -32000`, `retryable: true`, matching `id`).
    registration.set_suspended(true);

    let unauth_req = Request::builder()
        .method("POST")
        .uri(MCP_ROUTE)
        .header("host", authority)
        .header("origin", "http://127.0.0.1:3000")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-session-id", &session_id)
        .header("content-length", "2")
        .body(Full::new(Bytes::from_static(b"{}")))
        .expect("request");
    let unauth_resp = connection.call(unauth_req).await.expect("infallible");
    assert_eq!(unauth_resp.status().as_u16(), 401);

    // F-81: An invalid dummy bearer token while suspended MUST return 401
    // (before any body buffering or JSON parsing), never 503.
    let dummy_bearer_req = Request::builder()
        .method("POST")
        .uri(MCP_ROUTE)
        .header("host", authority)
        .header("origin", "http://127.0.0.1:3000")
        .header("authorization", "Bearer invalid-dummy-token-0000000000")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-session-id", &session_id)
        .header("content-length", "2")
        .body(Full::new(Bytes::from_static(b"{}")))
        .expect("request");
    let dummy_bearer_resp = connection.call(dummy_bearer_req).await.expect("infallible");
    assert_eq!(dummy_bearer_resp.status().as_u16(), 401);

    let tools_list = br#"{"jsonrpc":"2.0","id":42,"method":"tools/list"}"#.to_vec();
    let suspended_req = Request::builder()
        .method("POST")
        .uri(MCP_ROUTE)
        .header("host", authority)
        .header("origin", "http://127.0.0.1:3000")
        .header("authorization", format!("Bearer {CAPABILITY_TOKEN}"))
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", MCP_PROTOCOL_VERSION)
        .header("mcp-session-id", &session_id)
        .header("content-length", tools_list.len().to_string())
        .body(Full::new(Bytes::from(tools_list.clone())))
        .expect("request");
    let suspended_resp = connection.call(suspended_req).await.expect("infallible");
    assert_eq!(suspended_resp.status().as_u16(), 503);
    let body_bytes = suspended_resp
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    let body_json: Value = serde_json::from_slice(&body_bytes).expect("json");
    assert_eq!(body_json["id"], 42);
    assert_eq!(body_json["error"]["code"], -32000);
    assert_eq!(body_json["error"]["data"]["code"], "storage_unavailable");
    assert_eq!(body_json["error"]["data"]["class"], "unavailable");
    assert_eq!(body_json["error"]["data"]["recovery_action"], "retry");

    // Resume: the SAME `Mcp-Session-Id` succeeds immediately without re-initialization!
    registration.set_suspended(false);
    let resumed_req = Request::builder()
        .method("POST")
        .uri(MCP_ROUTE)
        .header("host", authority)
        .header("origin", "http://127.0.0.1:3000")
        .header("authorization", format!("Bearer {CAPABILITY_TOKEN}"))
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", MCP_PROTOCOL_VERSION)
        .header("mcp-session-id", &session_id)
        .header("content-length", tools_list.len().to_string())
        .body(Full::new(Bytes::from(tools_list)))
        .expect("request");
    let resumed_resp = connection.call(resumed_req).await.expect("infallible");
    assert_eq!(resumed_resp.status().as_u16(), 200);

    registration.shutdown();
}
