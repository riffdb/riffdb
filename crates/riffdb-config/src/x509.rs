//! ECDSA P-256 (`secp256r1`) PKCS#8 and X.509 v3 certificate provisioning for
//! direct-TLS and mutual-TLS (mTLS) bundles and control-plane members.
//!
//! Every key is generated and every certificate signed by `ring`
//! (`ECDSA_P256_SHA256_ASN1_SIGNING`, ADR-0331 as amended by ADR-0393 decision
//! 11). This crate reads no entropy: each issuing function takes the caller's
//! [`SystemRandom`], which ring draws keys, nonces and serials from. This
//! module only encodes DER around ring's keys and signatures.

use std::fmt::Write as _;
use std::fs;
use std::io::Write as _;
use std::net::IpAddr;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ring::rand::SecureRandom as _;
use ring::rand::SystemRandom;
use ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING;
use ring::signature::EcdsaKeyPair;
use ring::signature::KeyPair as _;

use crate::{CanonicalHttpsEndpoint, RemoteConfigError, TlsServerIdentity};

mod member;

pub use member::{
    LeafName as MemberLeafName, LeafShape as MemberLeafShape, MAX_MEMBER_LEAF_VALIDITY_SECONDS,
    issue_member_ca, issue_member_leaf, issue_member_leaf_from_ca_pem,
};
#[cfg(feature = "test-fixtures")]
pub use member::{issue_member_test_crl, issue_member_test_leaf};

/// One complete PEM-encoded certificate and PKCS#8 v1 private-key pair.
#[derive(Clone, Eq, PartialEq)]
pub struct IssuedTlsIdentityPem {
    certificate_pem: String,
    private_key_pem: String,
}

impl IssuedTlsIdentityPem {
    /// Returns the PEM-encoded X.509 v3 certificate (or chain).
    #[must_use]
    pub fn certificate_pem(&self) -> &str {
        &self.certificate_pem
    }

    /// Returns the PEM-encoded PKCS#8 v1 ECDSA P-256 private key.
    #[must_use]
    pub fn private_key_pem(&self) -> &str {
        &self.private_key_pem
    }
}

impl std::fmt::Debug for IssuedTlsIdentityPem {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IssuedTlsIdentityPem")
            .field("certificate_pem", &"[PEM CERTIFICATE]")
            .field("private_key_pem", &"[REDACTED PRIVATE KEY]")
            .finish()
    }
}

/// Complete provisioned X.509 v3 bundle for direct-TLS and optional mTLS.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IssuedTlsBundle {
    ca: IssuedTlsIdentityPem,
    server: IssuedTlsIdentityPem,
    client: Option<IssuedTlsIdentityPem>,
}

impl IssuedTlsBundle {
    /// Returns the CA root certificate and private key.
    #[must_use]
    pub const fn ca(&self) -> &IssuedTlsIdentityPem {
        &self.ca
    }

    /// Returns the SAN-bound server leaf certificate and private key.
    #[must_use]
    pub const fn server(&self) -> &IssuedTlsIdentityPem {
        &self.server
    }

    /// Returns the optional mTLS client leaf certificate and private key.
    #[must_use]
    pub const fn client(&self) -> Option<&IssuedTlsIdentityPem> {
        self.client.as_ref()
    }
}

/// Maximum Subject Alternative Name entries allowed in one server certificate.
pub const MAX_TLS_SUBJECT_ALT_NAMES: usize = 32;

const LOCAL_CA_NAME: &str = "RiffDB Local CA";
const CLIENT_NAME: &str = "riffdb-mtls-client";

/// One ECDSA P-256 key pair held by ring, with its PKCS#8 v1 encoding.
struct SigningKey {
    pair: EcdsaKeyPair,
    pkcs8: Vec<u8>,
}

impl SigningKey {
    /// Generates a key from the caller's random source.
    fn generate(rng: &SystemRandom) -> Result<Self, RemoteConfigError> {
        let document = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, rng)
            .map_err(|_| RemoteConfigError::InvalidBound)?;
        Self::from_pkcs8(document.as_ref(), rng)
    }

    /// Loads a PKCS#8 v1 P-256 key, as this crate has always written it.
    fn from_pkcs8(pkcs8: &[u8], rng: &SystemRandom) -> Result<Self, RemoteConfigError> {
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8, rng)
            .map_err(|_| RemoteConfigError::InvalidBound)?;
        Ok(Self {
            pair,
            pkcs8: pkcs8.to_vec(),
        })
    }

    fn from_pem(pem: &str, rng: &SystemRandom) -> Result<Self, RemoteConfigError> {
        Self::from_pkcs8(&decode_first_pem_block(pem, "PRIVATE KEY")?, rng)
    }

    /// The uncompressed SEC 1 public point.
    fn public(&self) -> &[u8] {
        self.pair.public_key().as_ref()
    }

    /// The truncated SHA-256 of the public point, as subject and authority
    /// key identifiers have always been derived.
    fn key_identifier(&self) -> [u8; 20] {
        let digest = ring::digest::digest(&ring::digest::SHA256, self.public());
        let mut id = [0_u8; 20];
        id.copy_from_slice(&digest.as_ref()[..20]);
        id
    }

    /// An ASN.1 DER ECDSA signature over `message`.
    fn sign(&self, rng: &SystemRandom, message: &[u8]) -> Result<Vec<u8>, RemoteConfigError> {
        self.pair
            .sign(rng, message)
            .map(|signature| signature.as_ref().to_vec())
            .map_err(|_| RemoteConfigError::InvalidBound)
    }

    fn private_key_pem(&self) -> String {
        encode_pem("PRIVATE KEY", &self.pkcs8)
    }
}

/// A positive 128-bit serial number from the caller's random source.
fn random_serial(rng: &SystemRandom) -> Result<[u8; 16], RemoteConfigError> {
    let mut serial = [0_u8; 16];
    rng.fill(&mut serial)
        .map_err(|_| RemoteConfigError::InvalidBound)?;
    serial[0] &= 0x7f;
    if serial[0] == 0 {
        serial[0] = 0x01;
    }
    Ok(serial)
}

/// What one issued certificate says.
struct Certificate<'a> {
    issuer: &'a str,
    subject: &'a str,
    not_before: u64,
    not_after: u64,
    extensions: Vec<u8>,
}

/// Issues the certificate `certificate` for `subject_key`, signed by
/// `issuer_key`.
fn issue(
    rng: &SystemRandom,
    certificate: &Certificate<'_>,
    subject_key: &SigningKey,
    issuer_key: &SigningKey,
) -> Result<String, RemoteConfigError> {
    let tbs = encode_tbs_certificate(
        &random_serial(rng)?,
        certificate.issuer,
        certificate.subject,
        certificate.not_before,
        certificate.not_after,
        subject_key.public(),
        &certificate.extensions,
    );
    let signature = issuer_key.sign(rng, &tbs)?;
    Ok(encode_pem(
        "CERTIFICATE",
        &encode_signed_certificate(&tbs, &signature),
    ))
}

/// Issues a server leaf for `identities` and, when asked, an mTLS client
/// leaf, both signed by the local CA key `ca_key`.
fn issue_leaves(
    rng: &SystemRandom,
    ca_key: &SigningKey,
    identities: &[TlsServerIdentity],
    not_before: u64,
    not_after: u64,
    issue_client: bool,
) -> Result<(IssuedTlsIdentityPem, Option<IssuedTlsIdentityPem>), RemoteConfigError> {
    let ca_ski = ca_key.key_identifier();
    let server_key = SigningKey::generate(rng)?;
    let server_name = identities
        .first()
        .ok_or(RemoteConfigError::InvalidBound)?
        .as_str();
    let server = IssuedTlsIdentityPem {
        certificate_pem: issue(
            rng,
            &Certificate {
                issuer: LOCAL_CA_NAME,
                subject: &server_name,
                not_before,
                not_after,
                extensions: encode_server_extensions(
                    &server_key.key_identifier(),
                    &ca_ski,
                    identities,
                ),
            },
            &server_key,
            ca_key,
        )?,
        private_key_pem: server_key.private_key_pem(),
    };
    let client = if issue_client {
        let client_key = SigningKey::generate(rng)?;
        Some(IssuedTlsIdentityPem {
            certificate_pem: issue(
                rng,
                &Certificate {
                    issuer: LOCAL_CA_NAME,
                    subject: CLIENT_NAME,
                    not_before,
                    not_after,
                    extensions: encode_client_extensions(&client_key.key_identifier(), &ca_ski),
                },
                &client_key,
                ca_key,
            )?,
            private_key_pem: client_key.private_key_pem(),
        })
    } else {
        None
    };
    Ok((server, client))
}

fn now_unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(1_767_225_600))
        .as_secs()
}

/// Issues a complete X.509 v3 bundle (CA, SAN-bound server leaf, and
/// optional mTLS client leaf) for one or more canonical server identities, as
/// of `now_unix_seconds`, with keys, signatures and serials drawn from `rng`.
pub fn issue_tls_bundle_for_identities_at(
    rng: &SystemRandom,
    identities: &[TlsServerIdentity],
    now_unix_seconds: u64,
    validity_days: u16,
    issue_client: bool,
) -> Result<IssuedTlsBundle, RemoteConfigError> {
    if validity_days == 0
        || validity_days > 3_650
        || identities.is_empty()
        || identities.len() > MAX_TLS_SUBJECT_ALT_NAMES
    {
        return Err(RemoteConfigError::InvalidBound);
    }
    let mut unique_identities: Vec<TlsServerIdentity> = Vec::with_capacity(identities.len());
    for identity in identities {
        if !unique_identities.contains(identity) {
            unique_identities.push(identity.clone());
        }
    }
    let not_before = now_unix_seconds.saturating_sub(300);
    let not_after = now_unix_seconds.saturating_add(u64::from(validity_days) * 86_400);
    // F-189: Give the auto-issued local CA a longer validity window than leaf
    // certificates so routine leaf renewals preserve the CA certificate pinned
    // by existing clients.
    let ca_validity_days = u64::from(validity_days).saturating_mul(2).clamp(365, 3_650);
    let ca_not_after = now_unix_seconds.saturating_add(ca_validity_days * 86_400);

    let ca_key = SigningKey::generate(rng)?;
    let ca = IssuedTlsIdentityPem {
        certificate_pem: issue(
            rng,
            &Certificate {
                issuer: LOCAL_CA_NAME,
                subject: LOCAL_CA_NAME,
                not_before,
                not_after: ca_not_after,
                extensions: encode_ca_extensions(&ca_key.key_identifier()),
            },
            &ca_key,
            &ca_key,
        )?,
        private_key_pem: ca_key.private_key_pem(),
    };
    let (server, client) = issue_leaves(
        rng,
        &ca_key,
        &unique_identities,
        not_before,
        not_after,
        issue_client,
    )?;
    Ok(IssuedTlsBundle { ca, server, client })
}

/// Issues a complete X.509 v3 bundle for `endpoint`'s identity as of
/// `now_unix_seconds`.
pub fn issue_tls_bundle_at(
    rng: &SystemRandom,
    endpoint: &CanonicalHttpsEndpoint,
    now_unix_seconds: u64,
    validity_days: u16,
    issue_client: bool,
) -> Result<IssuedTlsBundle, RemoteConfigError> {
    issue_tls_bundle_for_identities_at(
        rng,
        std::slice::from_ref(endpoint.identity()),
        now_unix_seconds,
        validity_days,
        issue_client,
    )
}

/// Issues a complete X.509 v3 bundle for one or more server identities as of
/// the current time.
pub fn issue_tls_bundle_for_identities(
    rng: &SystemRandom,
    identities: &[TlsServerIdentity],
    validity_days: u16,
    issue_client: bool,
) -> Result<IssuedTlsBundle, RemoteConfigError> {
    issue_tls_bundle_for_identities_at(
        rng,
        identities,
        now_unix_seconds(),
        validity_days,
        issue_client,
    )
}

/// Issues a complete X.509 v3 bundle for `endpoint`'s identity as of the
/// current time.
pub fn issue_tls_bundle(
    rng: &SystemRandom,
    endpoint: &CanonicalHttpsEndpoint,
    validity_days: u16,
    issue_client: bool,
) -> Result<IssuedTlsBundle, RemoteConfigError> {
    issue_tls_bundle_for_identities(
        rng,
        std::slice::from_ref(endpoint.identity()),
        validity_days,
        issue_client,
    )
}

/// Re-issues fresh server (and optional client) leaf certificates signed by an
/// existing auto-issued PKCS#8 P-256 CA private key without rotating the CA
/// certificate itself (`F-189`). A CA key written before ring signed (the
/// same PKCS#8 v1 layout) loads and renews.
pub fn reissue_leaf_bundle_from_ca_pem(
    rng: &SystemRandom,
    ca_cert_pem: &str,
    ca_key_pem: &str,
    endpoint: &CanonicalHttpsEndpoint,
    validity_days: u16,
    issue_client: bool,
) -> Result<IssuedTlsBundle, RemoteConfigError> {
    if validity_days == 0 || validity_days > 3_650 {
        return Err(RemoteConfigError::InvalidBound);
    }
    let (_ca_not_before, ca_not_after) = certificate_validity_window_unix(ca_cert_pem)?;
    let ca_key = SigningKey::from_pem(ca_key_pem, rng)?;
    let now = now_unix_seconds();
    if ca_not_after <= now.saturating_add(60) {
        return Err(RemoteConfigError::InvalidBound);
    }
    let not_before = now.saturating_sub(300);
    let requested_not_after = now.saturating_add(u64::from(validity_days) * 86_400);
    let not_after = requested_not_after.min(ca_not_after);
    if not_after <= not_before {
        return Err(RemoteConfigError::InvalidBound);
    }
    let (server, client) = issue_leaves(
        rng,
        &ca_key,
        std::slice::from_ref(endpoint.identity()),
        not_before,
        not_after,
        issue_client,
    )?;
    Ok(IssuedTlsBundle {
        ca: IssuedTlsIdentityPem {
            certificate_pem: ca_cert_pem.to_owned(),
            private_key_pem: ca_key_pem.to_owned(),
        },
        server,
        client,
    })
}

/// Re-issues a multi-SAN server (and optional client) leaf bundle signed by an
/// existing PKCS#8 P-256 CA key at an explicit Unix timestamp (`ADR-0443`).
pub fn reissue_leaf_bundle_for_identities_from_ca_pem_at(
    rng: &SystemRandom,
    ca_cert_pem: &str,
    ca_key_pem: &str,
    identities: &[TlsServerIdentity],
    now_unix_seconds: u64,
    validity_days: u16,
    issue_client: bool,
) -> Result<IssuedTlsBundle, RemoteConfigError> {
    if validity_days == 0
        || validity_days > 3_650
        || identities.is_empty()
        || identities.len() > MAX_TLS_SUBJECT_ALT_NAMES
    {
        return Err(RemoteConfigError::InvalidBound);
    }
    let (_ca_not_before, ca_not_after) = certificate_validity_window_unix(ca_cert_pem)?;
    let ca_key = SigningKey::from_pem(ca_key_pem, rng)?;
    if ca_not_after <= now_unix_seconds.saturating_add(60) {
        return Err(RemoteConfigError::InvalidBound);
    }
    let not_before = now_unix_seconds.saturating_sub(300);
    let requested_not_after = now_unix_seconds.saturating_add(u64::from(validity_days) * 86_400);
    let not_after = requested_not_after.min(ca_not_after);
    if not_after <= not_before {
        return Err(RemoteConfigError::InvalidBound);
    }
    let (server, client) = issue_leaves(
        rng,
        &ca_key,
        identities,
        not_before,
        not_after,
        issue_client,
    )?;
    Ok(IssuedTlsBundle {
        ca: IssuedTlsIdentityPem {
            certificate_pem: ca_cert_pem.to_owned(),
            private_key_pem: ca_key_pem.to_owned(),
        },
        server,
        client,
    })
}

/// Parses `(not_before_unix, not_after_unix)` from the first PEM-encoded X.509
/// certificate in `cert_pem` (`F-189`).
pub fn certificate_validity_window_unix(cert_pem: &str) -> Result<(u64, u64), RemoteConfigError> {
    let cert_der = decode_first_pem_block(cert_pem, "CERTIFICATE")?;
    let (cert_body, rest) = parse_der_tlv(&cert_der, 0x30)?;
    if !rest.is_empty() {
        return Err(RemoteConfigError::InvalidBound);
    }
    let (tbs, _) = parse_der_tlv(cert_body, 0x30)?;
    let mut cursor = tbs;
    // Optional [0] EXPLICIT version
    if cursor.first() == Some(&0xa0) {
        let (_, next) = parse_der_tlv(cursor, 0xa0)?;
        cursor = next;
    }
    // serialNumber INTEGER
    let (_, cursor) = parse_der_tlv(cursor, 0x02)?;
    // signature AlgorithmIdentifier SEQUENCE
    let (_, cursor) = parse_der_tlv(cursor, 0x30)?;
    // issuer Name SEQUENCE
    let (_, cursor) = parse_der_tlv(cursor, 0x30)?;
    // validity Validity SEQUENCE
    let (validity, _) = parse_der_tlv(cursor, 0x30)?;
    let (not_before, rest) = parse_der_time_unix(validity)?;
    let (not_after, tail) = parse_der_time_unix(rest)?;
    if !tail.is_empty() || not_after < not_before {
        return Err(RemoteConfigError::InvalidBound);
    }
    Ok((not_before, not_after))
}

fn decode_first_pem_block(pem: &str, label: &str) -> Result<Vec<u8>, RemoteConfigError> {
    let begin = format!("-----BEGIN {label}-----");
    let end = format!("-----END {label}-----");
    let start = pem.find(&begin).ok_or(RemoteConfigError::InvalidBound)? + begin.len();
    let after = &pem[start..];
    let stop = after.find(&end).ok_or(RemoteConfigError::InvalidBound)?;
    let b64: Vec<u8> = after[..stop]
        .bytes()
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    if b64.is_empty() || !b64.len().is_multiple_of(4) || b64.len() > 65_536 {
        return Err(RemoteConfigError::InvalidBound);
    }
    let decode_char = |c: u8| -> Result<u8, RemoteConfigError> {
        match c {
            b'A'..=b'Z' => Ok(c - b'A'),
            b'a'..=b'z' => Ok(c - b'a' + 26),
            b'0'..=b'9' => Ok(c - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(RemoteConfigError::InvalidBound),
        }
    };
    let mut out = Vec::with_capacity((b64.len() / 4) * 3);
    for (idx, chunk) in b64.chunks_exact(4).enumerate() {
        let is_last = (idx + 1) * 4 == b64.len();
        let a = decode_char(chunk[0])?;
        let b = decode_char(chunk[1])?;
        if chunk[2] == b'=' {
            if !is_last || chunk[3] != b'=' {
                return Err(RemoteConfigError::InvalidBound);
            }
            out.push((a << 2) | (b >> 4));
        } else if chunk[3] == b'=' {
            if !is_last {
                return Err(RemoteConfigError::InvalidBound);
            }
            let c = decode_char(chunk[2])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        } else {
            let c = decode_char(chunk[2])?;
            let d = decode_char(chunk[3])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
            out.push((c << 6) | d);
        }
    }
    Ok(out)
}

fn parse_der_tlv(input: &[u8], expected_tag: u8) -> Result<(&[u8], &[u8]), RemoteConfigError> {
    let (&tag, rest) = input.split_first().ok_or(RemoteConfigError::InvalidBound)?;
    if tag != expected_tag {
        return Err(RemoteConfigError::InvalidBound);
    }
    let (&first_len, mut rest) = rest.split_first().ok_or(RemoteConfigError::InvalidBound)?;
    let len = if first_len & 0x80 == 0 {
        usize::from(first_len)
    } else {
        let count = usize::from(first_len & 0x7f);
        if count == 0 || count > 4 || rest.len() < count {
            return Err(RemoteConfigError::InvalidBound);
        }
        let mut acc = 0usize;
        for &b in &rest[..count] {
            acc = (acc << 8) | usize::from(b);
        }
        rest = &rest[count..];
        acc
    };
    if rest.len() < len {
        return Err(RemoteConfigError::InvalidBound);
    }
    Ok((&rest[..len], &rest[len..]))
}

/// The signed parts of one DER certificate: its `tbsCertificate` with its tag
/// and length, exactly the bytes its issuer signed, and its signature value
/// without the BIT STRING's unused-bits octet. `None` when `der` is not one
/// certificate of that shape. Nothing is verified here: a caller hands both
/// to a verifier with the candidate issuer's key (ADR-0393 decision 1).
#[must_use]
pub fn certificate_signed_parts(der: &[u8]) -> Option<(&[u8], &[u8])> {
    let (certificate, rest) = parse_der_tlv(der, 0x30).ok()?;
    if !rest.is_empty() {
        return None;
    }
    let (_, after_tbs) = parse_der_tlv(certificate, 0x30).ok()?;
    let tbs = certificate.get(..certificate.len() - after_tbs.len())?;
    let (_, after_algorithm) = parse_der_tlv(after_tbs, 0x30).ok()?;
    let (signature, rest) = parse_der_tlv(after_algorithm, 0x03).ok()?;
    if !rest.is_empty() {
        return None;
    }
    match signature.split_first()? {
        (0, signature) => Some((tbs, signature)),
        _ => None,
    }
}

fn parse_der_time_unix(input: &[u8]) -> Result<(u64, &[u8]), RemoteConfigError> {
    let &tag = input.first().ok_or(RemoteConfigError::InvalidBound)?;
    let (bytes, rest) = parse_der_tlv(input, tag)?;
    let parse_ascii_digits = |slice: &[u8]| -> Result<u64, RemoteConfigError> {
        if slice.is_empty() || !slice.iter().all(u8::is_ascii_digit) {
            return Err(RemoteConfigError::InvalidBound);
        }
        let mut value = 0_u64;
        for &byte in slice {
            value = value
                .checked_mul(10)
                .and_then(|acc| acc.checked_add(u64::from(byte - b'0')))
                .ok_or(RemoteConfigError::InvalidBound)?;
        }
        Ok(value)
    };
    let (year, tail) = match tag {
        0x17 => {
            // UTCTime: YYMMDDHHMMSSZ (13 ASCII bytes)
            if bytes.len() != 13 || bytes.last() != Some(&b'Z') {
                return Err(RemoteConfigError::InvalidBound);
            }
            let yy = parse_ascii_digits(bytes.get(0..2).ok_or(RemoteConfigError::InvalidBound)?)?;
            let year = if yy >= 50 { 1900 + yy } else { 2000 + yy };
            (
                year,
                bytes.get(2..12).ok_or(RemoteConfigError::InvalidBound)?,
            )
        }
        0x18 => {
            // GeneralizedTime: YYYYMMDDHHMMSSZ (15 ASCII bytes)
            if bytes.len() != 15 || bytes.last() != Some(&b'Z') {
                return Err(RemoteConfigError::InvalidBound);
            }
            let year = parse_ascii_digits(bytes.get(0..4).ok_or(RemoteConfigError::InvalidBound)?)?;
            (
                year,
                bytes.get(4..14).ok_or(RemoteConfigError::InvalidBound)?,
            )
        }
        _ => return Err(RemoteConfigError::InvalidBound),
    };
    let month = parse_ascii_digits(tail.get(0..2).ok_or(RemoteConfigError::InvalidBound)?)?;
    let day = parse_ascii_digits(tail.get(2..4).ok_or(RemoteConfigError::InvalidBound)?)?;
    let hour = parse_ascii_digits(tail.get(4..6).ok_or(RemoteConfigError::InvalidBound)?)?;
    let minute = parse_ascii_digits(tail.get(6..8).ok_or(RemoteConfigError::InvalidBound)?)?;
    let second = parse_ascii_digits(tail.get(8..10).ok_or(RemoteConfigError::InvalidBound)?)?;
    if !(1970..=9999).contains(&year)
        || !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return Err(RemoteConfigError::InvalidBound);
    }
    // Civil date to days since 1970-01-01 (Howard Hinnant algorithm).
    let y = if month <= 2 { year - 1 } else { year } as i64;
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let m = month;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    let days = u64::try_from(days).map_err(|_| RemoteConfigError::InvalidBound)?;
    let secs = days
        .saturating_mul(86_400)
        .saturating_add(hour * 3_600)
        .saturating_add(minute * 60)
        .saturating_add(second);
    Ok((secs, rest))
}

/// Atomically writes a PEM file with mode `0600` (when `private` is true) or `0644` (when false).
pub fn write_protected_pem_file(path: &Path, contents: &str, private: bool) -> std::io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "missing parent directory")
    })?;
    fs::create_dir_all(parent)?;
    #[cfg(unix)]
    {
        if let Ok(meta) = fs::symlink_metadata(parent) {
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o022 != 0 {
                let _ = fs::set_permissions(parent, fs::Permissions::from_mode(mode & !0o022));
            }
        }
    }
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("tls.pem");
    // Unique per write, not only per process: two writers of one path in the
    // same process must never share (and unlink) each other's staging file.
    static STAGING_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = STAGING_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let staging = parent.join(format!(
        ".{file_name}.tmp.{}.{sequence}",
        std::process::id()
    ));
    let _ = fs::remove_file(&staging);
    // Removes the staging file on every exit that did not publish it, so a
    // persistent failure (full disk, unwritable destination) cannot accumulate
    // staging files, some of which hold private keys.
    struct StagingGuard<'a>(Option<&'a Path>);
    impl Drop for StagingGuard<'_> {
        fn drop(&mut self) {
            if let Some(staging) = self.0 {
                let _ = fs::remove_file(staging);
            }
        }
    }
    let mut guard = StagingGuard(Some(&staging));
    #[cfg(unix)]
    let mode = if private { 0o600 } else { 0o644 };
    {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(mode);
        let mut file = options.open(&staging)?;
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
    }
    #[cfg(unix)]
    fs::set_permissions(&staging, fs::Permissions::from_mode(mode))?;
    fs::rename(&staging, path)?;
    guard.0 = None;
    Ok(())
}

// ============================================================================
// ASN.1 DER & PEM Encoders
// ============================================================================

// OIDs
const OID_EC_PUBLIC_KEY: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01]; // 1.2.840.10045.2.1
const OID_PRIME256V1: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07]; // 1.2.840.10045.3.1.7
const OID_ECDSA_WITH_SHA256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02]; // 1.2.840.10045.4.3.2
const OID_COMMON_NAME: &[u8] = &[0x55, 0x04, 0x03]; // 2.5.4.3
const OID_SUBJECT_KEY_ID: &[u8] = &[0x55, 0x1d, 0x0e]; // 2.5.29.14
const OID_KEY_USAGE: &[u8] = &[0x55, 0x1d, 0x0f]; // 2.5.29.15
const OID_SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1d, 0x11]; // 2.5.29.17
const OID_BASIC_CONSTRAINTS: &[u8] = &[0x55, 0x1d, 0x13]; // 2.5.29.19
const OID_AUTHORITY_KEY_ID: &[u8] = &[0x55, 0x1d, 0x23]; // 2.5.29.35
const OID_EXT_KEY_USAGE: &[u8] = &[0x55, 0x1d, 0x25]; // 2.5.29.37
const OID_KP_SERVER_AUTH: &[u8] = &[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01]; // 1.3.6.1.5.5.7.3.1
const OID_KP_CLIENT_AUTH: &[u8] = &[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x02]; // 1.3.6.1.5.5.7.3.2

fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let len = content.len();
    let mut out = Vec::with_capacity(4 + len);
    out.push(tag);
    if len < 128 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push((len & 0xff) as u8);
    }
    out.extend_from_slice(content);
    out
}

fn der_integer(unsigned_be: &[u8]) -> Vec<u8> {
    let mut start = 0;
    while start + 1 < unsigned_be.len() && unsigned_be[start] == 0 {
        start += 1;
    }
    let trimmed = &unsigned_be[start..];
    let mut body = Vec::with_capacity(trimmed.len() + 1);
    if trimmed[0] & 0x80 != 0 {
        body.push(0x00);
    }
    body.extend_from_slice(trimmed);
    der_tlv(0x02, &body)
}

fn der_bit_string(bytes: &[u8], unused_bits: u8) -> Vec<u8> {
    let mut body = Vec::with_capacity(1 + bytes.len());
    body.push(unused_bits);
    body.extend_from_slice(bytes);
    der_tlv(0x03, &body)
}

fn encode_name_cn(cn: &str) -> Vec<u8> {
    let mut atv = Vec::new();
    atv.extend_from_slice(&der_tlv(0x06, OID_COMMON_NAME));
    atv.extend_from_slice(&der_tlv(0x0c, cn.as_bytes())); // UTF8String
    let rdn = der_tlv(0x31, &der_tlv(0x30, &atv));
    der_tlv(0x30, &rdn)
}

fn encode_asn1_time(unix_seconds: u64) -> Vec<u8> {
    let (year, month, day, hour, minute, second) = unix_to_ymdhms(unix_seconds);
    if (1950..=2049).contains(&year) {
        let mut text = String::with_capacity(13);
        let _ = write!(
            &mut text,
            "{:02}{:02}{:02}{:02}{:02}{:02}Z",
            year % 100,
            month,
            day,
            hour,
            minute,
            second
        );
        der_tlv(0x17, text.as_bytes()) // UTCTime
    } else {
        let mut text = String::with_capacity(15);
        let _ = write!(
            &mut text,
            "{:04}{:02}{:02}{:02}{:02}{:02}Z",
            year, month, day, hour, minute, second
        );
        der_tlv(0x18, text.as_bytes()) // GeneralizedTime
    }
}

fn unix_to_ymdhms(unix_seconds: u64) -> (u32, u32, u32, u32, u32, u32) {
    let second = (unix_seconds % 60) as u32;
    let minute = ((unix_seconds / 60) % 60) as u32;
    let hour = ((unix_seconds / 3_600) % 24) as u32;
    // Civil date from days since 1970-01-01 (Howard Hinnant algorithm)
    let z = (unix_seconds / 86_400) as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (y + i64::from(m <= 2)) as u32;
    (year, m, d, hour, minute, second)
}

fn encode_extension(oid: &[u8], critical: bool, value_der: &[u8]) -> Vec<u8> {
    let mut ext = Vec::new();
    ext.extend_from_slice(&der_tlv(0x06, oid));
    if critical {
        ext.extend_from_slice(&der_tlv(0x01, &[0xff]));
    }
    ext.extend_from_slice(&der_tlv(0x04, value_der));
    der_tlv(0x30, &ext)
}

fn encode_ca_extensions(ski: &[u8; 20]) -> Vec<u8> {
    let mut exts = Vec::new();
    // BasicConstraints: critical, cA = TRUE
    exts.extend_from_slice(&encode_extension(
        OID_BASIC_CONSTRAINTS,
        true,
        &der_tlv(0x30, &der_tlv(0x01, &[0xff])),
    ));
    // KeyUsage: critical, keyCertSign (bit 5) | cRLSign (bit 6) -> 0x06 with 1 unused bit
    exts.extend_from_slice(&encode_extension(
        OID_KEY_USAGE,
        true,
        &der_bit_string(&[0x06], 1),
    ));
    // SubjectKeyIdentifier
    exts.extend_from_slice(&encode_extension(
        OID_SUBJECT_KEY_ID,
        false,
        &der_tlv(0x04, ski),
    ));
    exts
}

fn encode_server_extensions(
    ski: &[u8; 20],
    aki: &[u8; 20],
    identities: &[TlsServerIdentity],
) -> Vec<u8> {
    let mut exts = Vec::new();
    // BasicConstraints: critical, cA = FALSE (empty SEQUENCE)
    exts.extend_from_slice(&encode_extension(
        OID_BASIC_CONSTRAINTS,
        true,
        &der_tlv(0x30, &[]),
    ));
    // KeyUsage: critical, digitalSignature (bit 0) -> 0x80 with 7 unused bits
    exts.extend_from_slice(&encode_extension(
        OID_KEY_USAGE,
        true,
        &der_bit_string(&[0x80], 7),
    ));
    // ExtendedKeyUsage: serverAuth
    exts.extend_from_slice(&encode_extension(
        OID_EXT_KEY_USAGE,
        false,
        &der_tlv(0x30, &der_tlv(0x06, OID_KP_SERVER_AUTH)),
    ));
    // SubjectAltName (GeneralNames ::= SEQUENCE SIZE (1..MAX) OF GeneralName)
    let mut san_entries = Vec::new();
    for identity in identities {
        let entry = match identity {
            TlsServerIdentity::Dns(name) => der_tlv(0x82, name.as_bytes()),
            TlsServerIdentity::Ip(IpAddr::V4(v4)) => der_tlv(0x87, &v4.octets()),
            TlsServerIdentity::Ip(IpAddr::V6(v6)) => der_tlv(0x87, &v6.octets()),
        };
        san_entries.extend_from_slice(&entry);
    }
    exts.extend_from_slice(&encode_extension(
        OID_SUBJECT_ALT_NAME,
        false,
        &der_tlv(0x30, &san_entries),
    ));
    // SubjectKeyIdentifier & AuthorityKeyIdentifier
    exts.extend_from_slice(&encode_extension(
        OID_SUBJECT_KEY_ID,
        false,
        &der_tlv(0x04, ski),
    ));
    exts.extend_from_slice(&encode_extension(
        OID_AUTHORITY_KEY_ID,
        false,
        &der_tlv(0x30, &der_tlv(0x80, aki)),
    ));
    exts
}

fn encode_client_extensions(ski: &[u8; 20], aki: &[u8; 20]) -> Vec<u8> {
    let mut exts = Vec::new();
    exts.extend_from_slice(&encode_extension(
        OID_BASIC_CONSTRAINTS,
        true,
        &der_tlv(0x30, &[]),
    ));
    exts.extend_from_slice(&encode_extension(
        OID_KEY_USAGE,
        true,
        &der_bit_string(&[0x80], 7),
    ));
    exts.extend_from_slice(&encode_extension(
        OID_EXT_KEY_USAGE,
        false,
        &der_tlv(0x30, &der_tlv(0x06, OID_KP_CLIENT_AUTH)),
    ));
    exts.extend_from_slice(&encode_extension(
        OID_SUBJECT_KEY_ID,
        false,
        &der_tlv(0x04, ski),
    ));
    exts.extend_from_slice(&encode_extension(
        OID_AUTHORITY_KEY_ID,
        false,
        &der_tlv(0x30, &der_tlv(0x80, aki)),
    ));
    exts
}

fn encode_tbs_certificate(
    serial: &[u8; 16],
    issuer_cn: &str,
    subject_cn: &str,
    not_before_unix: u64,
    not_after_unix: u64,
    public_key: &[u8],
    extensions_body: &[u8],
) -> Vec<u8> {
    let mut tbs = Vec::new();
    // version [0] EXPLICIT INTEGER 2 (v3)
    tbs.extend_from_slice(&der_tlv(0xa0, &der_tlv(0x02, &[0x02])));
    // serialNumber
    tbs.extend_from_slice(&der_integer(serial));
    // signature AlgorithmIdentifier (ecdsa-with-SHA256, no parameters)
    tbs.extend_from_slice(&der_tlv(0x30, &der_tlv(0x06, OID_ECDSA_WITH_SHA256)));
    // issuer
    tbs.extend_from_slice(&encode_name_cn(issuer_cn));
    // validity
    let mut validity = Vec::new();
    validity.extend_from_slice(&encode_asn1_time(not_before_unix));
    validity.extend_from_slice(&encode_asn1_time(not_after_unix));
    tbs.extend_from_slice(&der_tlv(0x30, &validity));
    // subject
    tbs.extend_from_slice(&encode_name_cn(subject_cn));
    // subjectPublicKeyInfo
    let mut spki_alg = Vec::new();
    spki_alg.extend_from_slice(&der_tlv(0x06, OID_EC_PUBLIC_KEY));
    spki_alg.extend_from_slice(&der_tlv(0x06, OID_PRIME256V1));
    let mut spki = Vec::new();
    spki.extend_from_slice(&der_tlv(0x30, &spki_alg));
    spki.extend_from_slice(&der_bit_string(public_key, 0));
    tbs.extend_from_slice(&der_tlv(0x30, &spki));
    // extensions [3] EXPLICIT SEQUENCE OF Extension
    tbs.extend_from_slice(&der_tlv(0xa3, &der_tlv(0x30, extensions_body)));
    der_tlv(0x30, &tbs)
}

fn encode_signed_certificate(tbs_der: &[u8], signature_der: &[u8]) -> Vec<u8> {
    let mut cert = Vec::new();
    cert.extend_from_slice(tbs_der);
    cert.extend_from_slice(&der_tlv(0x30, &der_tlv(0x06, OID_ECDSA_WITH_SHA256)));
    cert.extend_from_slice(&der_bit_string(signature_der, 0));
    der_tlv(0x30, &cert)
}

const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn encode_pem(label: &str, der: &[u8]) -> String {
    let mut b64 = String::with_capacity(der.len().div_ceil(3) * 4);
    for chunk in der.chunks(3) {
        let b0 = chunk[0];
        let b1 = if chunk.len() > 1 { chunk[1] } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] } else { 0 };
        b64.push(BASE64_ALPHABET[(b0 >> 2) as usize] as char);
        b64.push(BASE64_ALPHABET[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if chunk.len() > 1 {
            b64.push(BASE64_ALPHABET[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        } else {
            b64.push('=');
        }
        if chunk.len() > 2 {
            b64.push(BASE64_ALPHABET[(b2 & 0x3f) as usize] as char);
        } else {
            b64.push('=');
        }
    }
    let mut pem = String::new();
    let _ = writeln!(&mut pem, "-----BEGIN {label}-----");
    for line in b64.as_bytes().chunks(64) {
        if let Ok(text) = std::str::from_utf8(line) {
            let _ = writeln!(&mut pem, "{text}");
        }
    }
    let _ = writeln!(&mut pem, "-----END {label}-----");
    pem
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: NET-001, NET-003
    #[test]
    fn a_failed_protected_pem_write_leaves_no_staging_file_behind() {
        struct Scope(std::path::PathBuf);
        impl Scope {
            fn path(&self) -> &Path {
                &self.0
            }
        }
        impl Drop for Scope {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let scope =
            Scope(std::env::temp_dir().join(format!("riffdb-pem-staging-{}", std::process::id())));
        let _ = fs::remove_dir_all(scope.path());
        fs::create_dir_all(scope.path()).expect("test dir");
        // The destination is a non-empty directory, so the final rename fails
        // after the staging file was created, written and synced.
        let target = scope.path().join("server.key");
        fs::create_dir(&target).expect("occupy destination");
        fs::write(target.join("occupant"), b"x").expect("occupant");
        for _ in 0..3 {
            write_protected_pem_file(&target, "private key material", true)
                .expect_err("renaming over a non-empty directory must fail");
        }
        let leftovers: Vec<_> = fs::read_dir(scope.path())
            .expect("read dir")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name())
            .filter(|name| name != "server.key")
            .collect();
        assert!(
            leftovers.is_empty(),
            "failed writes leaked staging files: {leftovers:?}"
        );
    }

    // req: NET-001, NET-003
    #[test]
    fn the_der_time_parser_never_panics() {
        // Non-ASCII multi-byte UTF-8 inside a 13-byte UTCTime or 15-byte GeneralizedTime
        // must return InvalidBound rather than panicking on UTF-8 char-boundary slicing.
        let mut bad_utc = vec![0x17, 13];
        bad_utc.extend_from_slice("é0101000000Z".as_bytes()); // 13 bytes, non-ASCII at byte 0..2
        assert_eq!(bad_utc.len(), 15);
        assert!(parse_der_time_unix(&bad_utc).is_err());

        let mut bad_gen = vec![0x18, 15];
        bad_gen.extend_from_slice("20é0101000000Z".as_bytes()); // 15 bytes, multi-byte char across offset 2..4
        assert_eq!(bad_gen.len(), 17);
        assert!(parse_der_time_unix(&bad_gen).is_err());
    }
}
