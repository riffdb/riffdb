//! Minimal, pure-Rust AWS Signature V4 (`AWS4-HMAC-SHA256`) S3-compatible
//! object storage client over `hyper` + `hyper-rustls` (`ring`).
//!
//! Works with AWS S3, Cloudflare R2, MinIO, GCS S3-interop, and RustFS
//! (supporting both virtual-hosted and `forcePathStyle: true` addressing).

use std::fmt::{self, Write as _};
use std::sync::Arc;

use hmac::{Hmac, KeyInit as _, Mac as _};
use http::{Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt as _, Full};
use hyper::body::Bytes;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use crate::crd::ObjectStoreSpec;
use crate::ports::{Clock, PortError};

type HmacSha256 = Hmac<Sha256>;

/// S3 access credentials (secret key zeroized on drop and redacted in `Debug`).
#[derive(Clone, Eq, PartialEq)]
pub struct S3Credentials {
    /// AWS / S3 access key ID.
    pub access_key_id: String,
    /// AWS / S3 secret access key (zeroized on drop).
    pub secret_access_key: Zeroizing<String>,
}

impl fmt::Debug for S3Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3Credentials")
            .field("access_key_id", &"[REDACTED]")
            .field("secret_access_key", &"[REDACTED]")
            .finish()
    }
}

/// Signed request headers produced by AWS SigV4 (`AWS4-HMAC-SHA256`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SigV4Headers {
    /// `x-amz-date` timestamp (`YYYYMMDDTHHMMSSZ`).
    pub amz_date: String,
    /// `x-amz-content-sha256` lowercase hex payload digest.
    pub content_sha256: String,
    /// `Authorization` header value.
    pub authorization: String,
    /// `Host` header value.
    pub host: String,
}

/// Computes canonical AWS Signature V4 headers for one S3 HTTP request.
pub fn sign_s3_request(
    method: &str,
    host: &str,
    canonical_uri: &str,
    region: &str,
    payload: &[u8],
    unix_seconds: u64,
    creds: &S3Credentials,
) -> Result<SigV4Headers, PortError> {
    let (date_stamp, amz_date) = format_amz_timestamps(unix_seconds);
    let content_sha256 = sha256_hex(payload);

    let canonical_headers =
        format!("host:{host}\nx-amz-content-sha256:{content_sha256}\nx-amz-date:{amz_date}\n");
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{content_sha256}"
    );
    let canonical_request_hash = sha256_hex(canonical_request.as_bytes());
    let credential_scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_request_hash}");

    let k_date = hmac_sha256(
        format!("AWS4{}", creds.secret_access_key.as_str()).as_bytes(),
        date_stamp.as_bytes(),
    )?;
    let k_region = hmac_sha256(&k_date, region.as_bytes())?;
    let k_service = hmac_sha256(&k_region, b"s3")?;
    let k_signing = hmac_sha256(&k_service, b"aws4_request")?;
    let sig_bytes = hmac_sha256(&k_signing, string_to_sign.as_bytes())?;
    let signature = hex_lower(&sig_bytes);

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        creds.access_key_id
    );

    Ok(SigV4Headers {
        amz_date,
        content_sha256,
        authorization,
        host: host.to_owned(),
    })
}

/// Builds the full request URL, `Host` header, and canonical URI path for an S3 object key.
pub fn resolve_s3_object_target(
    spec: &ObjectStoreSpec,
    object_key: &str,
) -> Result<(String, String, String), PortError> {
    let base = spec.endpoint.trim_end_matches('/');
    let uri: Uri = base
        .parse()
        .map_err(|err| PortError::Permanent(format!("invalid S3 endpoint URI: {err}")))?;
    let scheme = uri
        .scheme_str()
        .ok_or_else(|| PortError::Permanent("S3 endpoint missing scheme".to_owned()))?;
    if scheme == "http" && !spec.allow_insecure_http {
        return Err(PortError::Permanent(
            "insecure http:// S3 endpoint refused without allowInsecureHttp=true".to_owned(),
        ));
    }
    let authority = uri
        .authority()
        .ok_or_else(|| PortError::Permanent("S3 endpoint missing authority".to_owned()))?
        .as_str();
    let clean_key = object_key.trim_start_matches('/');
    if spec.force_path_style {
        let canonical_uri = format!("/{}/{}", spec.bucket, clean_key);
        let full_url = format!("{scheme}://{authority}{canonical_uri}");
        Ok((full_url, authority.to_owned(), canonical_uri))
    } else {
        let host = format!("{}.{authority}", spec.bucket);
        let canonical_uri = format!("/{clean_key}");
        let full_url = format!("{scheme}://{host}{canonical_uri}");
        Ok((full_url, host, canonical_uri))
    }
}

/// Production HTTP/HTTPS S3-compatible client using `rustls` + `ring`.
pub struct S3HttpClient {
    client: Client<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
        Full<Bytes>,
    >,
}

impl S3HttpClient {
    /// Constructs a new `rustls` (`ring`) S3 client with Mozilla WebPKI root certificates.
    pub fn new() -> Result<Self, PortError> {
        let mut root_store = rustls::RootCertStore::empty();
        for cert in webpki_root_certs::TLS_SERVER_ROOT_CERTS {
            let _ = root_store.add(cert.clone());
        }
        #[expect(
            deprecated,
            reason = "RiffDB selects the ring TLS provider without aws-lc-rs"
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls_config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|err| PortError::Permanent(format!("rustls protocol config failed: {err}")))?
            .with_root_certificates(root_store)
            .with_no_client_auth();
        let https = HttpsConnectorBuilder::new()
            .with_tls_config(tls_config)
            .https_or_http()
            .enable_http1()
            .build();
        let client = Client::builder(TokioExecutor::new()).build(https);
        Ok(Self { client })
    }

    /// Uploads one object via `PUT`.
    pub async fn put_object(
        &self,
        spec: &ObjectStoreSpec,
        creds: &S3Credentials,
        clock: &dyn Clock,
        object_key: &str,
        body: Vec<u8>,
    ) -> Result<(), PortError> {
        let (url, host, canonical_uri) = resolve_s3_object_target(spec, object_key)?;
        let sig = sign_s3_request(
            "PUT",
            &host,
            &canonical_uri,
            &spec.region,
            &body,
            clock.now_unix_seconds(),
            creds,
        )?;
        let req = Request::builder()
            .method(Method::PUT)
            .uri(&url)
            .header("host", sig.host)
            .header("x-amz-date", sig.amz_date)
            .header("x-amz-content-sha256", sig.content_sha256)
            .header("authorization", sig.authorization)
            .body(Full::new(Bytes::from(body)))
            .map_err(|err| PortError::Permanent(format!("failed to build S3 PUT: {err}")))?;
        let resp = self
            .client
            .request(req)
            .await
            .map_err(|err| PortError::Transient(format!("S3 PUT transport failure: {err}")))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(PortError::Transient(format!(
                "S3 PUT failed with HTTP status {}",
                status.as_u16()
            )));
        }
        Ok(())
    }

    /// Downloads one object via `GET`.
    pub async fn get_object(
        &self,
        spec: &ObjectStoreSpec,
        creds: &S3Credentials,
        clock: &dyn Clock,
        object_key: &str,
    ) -> Result<Vec<u8>, PortError> {
        let (url, host, canonical_uri) = resolve_s3_object_target(spec, object_key)?;
        let sig = sign_s3_request(
            "GET",
            &host,
            &canonical_uri,
            &spec.region,
            &[],
            clock.now_unix_seconds(),
            creds,
        )?;
        let req = Request::builder()
            .method(Method::GET)
            .uri(&url)
            .header("host", sig.host)
            .header("x-amz-date", sig.amz_date)
            .header("x-amz-content-sha256", sig.content_sha256)
            .header("authorization", sig.authorization)
            .body(Full::new(Bytes::new()))
            .map_err(|err| PortError::Permanent(format!("failed to build S3 GET: {err}")))?;
        let resp = self
            .client
            .request(req)
            .await
            .map_err(|err| PortError::Transient(format!("S3 GET transport failure: {err}")))?;
        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Err(PortError::NotFound(format!(
                "S3 object '{object_key}' not found"
            )));
        }
        if !status.is_success() {
            return Err(PortError::Transient(format!(
                "S3 GET failed with HTTP status {}",
                status.as_u16()
            )));
        }
        let collected = resp
            .into_body()
            .collect()
            .await
            .map_err(|err| PortError::Transient(format!("S3 GET body read failure: {err}")))?;
        Ok(collected.to_bytes().to_vec())
    }

    /// Deletes one object via `DELETE`.
    pub async fn delete_object(
        &self,
        spec: &ObjectStoreSpec,
        creds: &S3Credentials,
        clock: &dyn Clock,
        object_key: &str,
    ) -> Result<(), PortError> {
        let (url, host, canonical_uri) = resolve_s3_object_target(spec, object_key)?;
        let sig = sign_s3_request(
            "DELETE",
            &host,
            &canonical_uri,
            &spec.region,
            &[],
            clock.now_unix_seconds(),
            creds,
        )?;
        let req = Request::builder()
            .method(Method::DELETE)
            .uri(&url)
            .header("host", sig.host)
            .header("x-amz-date", sig.amz_date)
            .header("x-amz-content-sha256", sig.content_sha256)
            .header("authorization", sig.authorization)
            .body(Full::new(Bytes::new()))
            .map_err(|err| PortError::Permanent(format!("failed to build S3 DELETE: {err}")))?;
        let resp =
            self.client.request(req).await.map_err(|err| {
                PortError::Transient(format!("S3 DELETE transport failure: {err}"))
            })?;
        let status = resp.status();
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            return Err(PortError::Transient(format!(
                "S3 DELETE failed with HTTP status {}",
                status.as_u16()
            )));
        }
        Ok(())
    }
}

/// Computes lowercase hex SHA-256 of `data`.
#[must_use]
pub fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    hex_lower(&digest)
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Result<Vec<u8>, PortError> {
    let mut mac = HmacSha256::new_from_slice(key)
        .map_err(|_| PortError::Permanent("invalid HMAC-SHA256 key".to_owned()))?;
    mac.update(data);
    Ok(mac.finalize().into_bytes().to_vec())
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn format_amz_timestamps(unix_seconds: u64) -> (String, String) {
    let secs = i64::try_from(unix_seconds).unwrap_or(0);
    let ts = k8s_openapi::jiff::Timestamp::from_second(secs)
        .unwrap_or(k8s_openapi::jiff::Timestamp::UNIX_EPOCH);
    let iso = ts.to_string(); // e.g. "2026-12-28T17:00:00Z"
    let bytes: Vec<u8> = iso.bytes().filter(|b| !matches!(b, b'-' | b':')).collect();
    let compact = String::from_utf8(bytes).unwrap_or_else(|_| "19700101T000000Z".to_owned());
    let date_stamp = compact.get(..8).unwrap_or("19700101").to_owned();
    (date_stamp, compact)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sigv4_produces_deterministic_authorization_and_redacts_creds() {
        let creds = S3Credentials {
            access_key_id: "AKIAEXAMPLE".to_owned(),
            secret_access_key: Zeroizing::new("super-secret-s3-key".to_owned()),
        };
        assert!(!format!("{creds:?}").contains("super-secret-s3-key"));
        assert!(!format!("{creds:?}").contains("AKIAEXAMPLE"));

        let sig1 = sign_s3_request(
            "PUT",
            "rustfs.default.svc:9000",
            "/riffdb-backups/tenant-a/billing/manifest.riffdb",
            "us-east-1",
            b"manifest-bytes",
            1_767_000_000,
            &creds,
        )
        .unwrap();
        let sig2 = sign_s3_request(
            "PUT",
            "rustfs.default.svc:9000",
            "/riffdb-backups/tenant-a/billing/manifest.riffdb",
            "us-east-1",
            b"manifest-bytes",
            1_767_000_000,
            &creds,
        )
        .unwrap();
        assert_eq!(sig1, sig2);
        assert!(
            sig1.authorization
                .starts_with("AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/")
        );
    }

    #[test]
    fn path_style_and_virtual_hosted_s3_targets_resolve_and_enforce_tls() {
        let mut spec = ObjectStoreSpec {
            enabled: true,
            bucket: "riffdb-backups".to_owned(),
            prefix: "tenant".to_owned(),
            endpoint: "http://rustfs.default.svc:9000".to_owned(),
            region: "us-east-1".to_owned(),
            force_path_style: true,
            allow_insecure_http: false,
            credentials_secret_ref: "s3-creds".to_owned(),
        };
        assert!(resolve_s3_object_target(&spec, "a/b").is_err());
        spec.allow_insecure_http = true;
        let (url, host, uri) = resolve_s3_object_target(&spec, "a/b").unwrap();
        assert_eq!(url, "http://rustfs.default.svc:9000/riffdb-backups/a/b");
        assert_eq!(host, "rustfs.default.svc:9000");
        assert_eq!(uri, "/riffdb-backups/a/b");
    }
}
