//! Member certificates of a control plane (ADR-0393 decisions 2, 3 and 11).
//!
//! A member CA is its own trust root, issued apart from any application CA,
//! and signs member leaves only. A member leaf carries `id-kp-serverAuth` and
//! `id-kp-clientAuth`, exactly one subject alternative name, the member's
//! canonical `TlsServerIdentity`, and a validity period of at most 90 days, so
//! one short-lived leaf identifies the member as a server and as a client.
//! Matching a leaf to a member is the verifier's (rustls-webpki), not this
//! issuer's.
use std::net::IpAddr;

use ring::rand::SystemRandom;

use super::{
    Certificate, IssuedTlsIdentityPem, OID_AUTHORITY_KEY_ID, OID_BASIC_CONSTRAINTS,
    OID_EXT_KEY_USAGE, OID_KEY_USAGE, OID_KP_CLIENT_AUTH, OID_KP_SERVER_AUTH, OID_SUBJECT_ALT_NAME,
    OID_SUBJECT_KEY_ID, SigningKey, der_bit_string, der_tlv, encode_ca_extensions,
    encode_extension, issue,
};
use crate::{RemoteConfigError, TlsServerIdentity};

/// The longest validity period of a member leaf, notAfter less notBefore, in
/// seconds: 90 days (ADR-0393 decision 2).
pub const MAX_MEMBER_LEAF_VALIDITY_SECONDS: u64 = 90 * 24 * 60 * 60;

/// Subject alternative names one test leaf may carry: twice the verifier's
/// bound, so a test leaf can prove that a leaf over that bound names nobody.
#[cfg(feature = "test-fixtures")]
const MAX_TEST_LEAF_ALT_NAMES: usize = 128;

const MEMBER_CA_NAME: &str = "RiffDB Member CA";

/// Issues a member CA valid from `not_before_unix` to `not_after_unix`, with
/// its key, signature and serial drawn from `rng`. It is issued apart from
/// the application CA, signs member leaves only, and is never an application
/// listener's client CA.
pub fn issue_member_ca(
    rng: &SystemRandom,
    not_before_unix: u64,
    not_after_unix: u64,
) -> Result<IssuedTlsIdentityPem, RemoteConfigError> {
    if not_after_unix <= not_before_unix {
        return Err(RemoteConfigError::InvalidBound);
    }
    let key = SigningKey::generate(rng)?;
    Ok(IssuedTlsIdentityPem {
        certificate_pem: issue(
            rng,
            &Certificate {
                issuer: MEMBER_CA_NAME,
                subject: MEMBER_CA_NAME,
                not_before: not_before_unix,
                not_after: not_after_unix,
                extensions: encode_ca_extensions(&key.key_identifier()),
            },
            &key,
            &key,
        )?,
        private_key_pem: key.private_key_pem(),
    })
}

/// Issues the member leaf for `identity`, signed by the member CA `ca`: its
/// only subject alternative name is `identity`, it carries both serverAuth and
/// clientAuth, and its validity period, `not_before_unix` to
/// `not_after_unix`, is at most [`MAX_MEMBER_LEAF_VALIDITY_SECONDS`].
pub fn issue_member_leaf(
    rng: &SystemRandom,
    ca: &IssuedTlsIdentityPem,
    identity: &TlsServerIdentity,
    not_before_unix: u64,
    not_after_unix: u64,
) -> Result<IssuedTlsIdentityPem, RemoteConfigError> {
    if not_after_unix.saturating_sub(not_before_unix) > MAX_MEMBER_LEAF_VALIDITY_SECONDS {
        return Err(RemoteConfigError::InvalidBound);
    }
    let shape = LeafShape {
        common_name: identity.as_str().to_string(),
        alt_names: vec![match identity {
            TlsServerIdentity::Dns(name) => LeafName::Dns(name.clone()),
            TlsServerIdentity::Ip(address) => LeafName::Ip(*address),
        }],
    };
    issue_leaf(rng, ca, &shape, not_before_unix, not_after_unix)
}

/// Issues a member leaf signed by an existing member CA certificate and key PEM
/// pair loaded from external secret storage (`ADR-0393`, `ADR-0443`).
pub fn issue_member_leaf_from_ca_pem(
    rng: &SystemRandom,
    ca_cert_pem: &str,
    ca_key_pem: &str,
    identity: &TlsServerIdentity,
    not_before_unix: u64,
    not_after_unix: u64,
) -> Result<IssuedTlsIdentityPem, RemoteConfigError> {
    let ca = IssuedTlsIdentityPem {
        certificate_pem: ca_cert_pem.to_owned(),
        private_key_pem: ca_key_pem.to_owned(),
    };
    issue_member_leaf(rng, &ca, identity, not_before_unix, not_after_unix)
}

/// The subject and names of a leaf signed by a member CA.
#[derive(Clone, Debug)]
pub struct LeafShape {
    /// The subject common name.
    pub common_name: String,
    /// The subject alternative names, in order; empty omits the extension.
    pub alt_names: Vec<LeafName>,
}

/// One subject alternative name.
#[derive(Clone, Debug)]
pub enum LeafName {
    /// A `dNSName`, written as given (a wildcard included).
    Dns(String),
    /// An `iPAddress`.
    Ip(IpAddr),
}

/// Issues a leaf of any shape and validity signed by the member CA `ca`, for
/// tests that prove a wildcard, common-name-only, expired, long-lived or
/// other leaf names no member.
#[cfg(feature = "test-fixtures")]
pub fn issue_member_test_leaf(
    rng: &SystemRandom,
    ca: &IssuedTlsIdentityPem,
    shape: &LeafShape,
    not_before_unix: u64,
    not_after_unix: u64,
) -> Result<IssuedTlsIdentityPem, RemoteConfigError> {
    if shape.alt_names.len() > MAX_TEST_LEAF_ALT_NAMES {
        return Err(RemoteConfigError::InvalidBound);
    }
    issue_leaf(rng, ca, shape, not_before_unix, not_after_unix)
}

fn issue_leaf(
    rng: &SystemRandom,
    ca: &IssuedTlsIdentityPem,
    shape: &LeafShape,
    not_before_unix: u64,
    not_after_unix: u64,
) -> Result<IssuedTlsIdentityPem, RemoteConfigError> {
    if not_after_unix <= not_before_unix {
        return Err(RemoteConfigError::InvalidBound);
    }
    let ca_key = SigningKey::from_pem(ca.private_key_pem(), rng)?;
    let key = SigningKey::generate(rng)?;
    Ok(IssuedTlsIdentityPem {
        certificate_pem: issue(
            rng,
            &Certificate {
                issuer: MEMBER_CA_NAME,
                subject: &shape.common_name,
                not_before: not_before_unix,
                not_after: not_after_unix,
                extensions: member_extensions(
                    &key.key_identifier(),
                    &ca_key.key_identifier(),
                    &shape.alt_names,
                ),
            },
            &key,
            &ca_key,
        )?,
        private_key_pem: key.private_key_pem(),
    })
}

/// Revoked certificates one test revocation list may name.
#[cfg(feature = "test-fixtures")]
const MAX_TEST_CRL_ENTRIES: usize = 64;

/// The CRL number extension (RFC 5280 section 5.2.3), 2.5.29.20.
#[cfg(feature = "test-fixtures")]
const OID_CRL_NUMBER: &[u8] = &[0x55, 0x1d, 0x14];

/// Issues a version 2 certificate revocation list signed by the member CA
/// `ca`, numbered `crl_number`, valid from `this_update_unix` to
/// `next_update_unix`, listing each PEM leaf of `revoked` by its serial number,
/// for tests of a configured member CRL (ADR-0393 decision 10). Operators
/// publish their CRL with their own CA tooling; this issuer exists for tests.
#[cfg(feature = "test-fixtures")]
pub fn issue_member_test_crl(
    rng: &SystemRandom,
    ca: &IssuedTlsIdentityPem,
    revoked: &[&IssuedTlsIdentityPem],
    crl_number: u64,
    this_update_unix: u64,
    next_update_unix: u64,
) -> Result<String, RemoteConfigError> {
    use super::{
        OID_ECDSA_WITH_SHA256, decode_first_pem_block, der_integer, encode_asn1_time,
        encode_name_cn, encode_pem, parse_der_tlv,
    };
    if next_update_unix <= this_update_unix || revoked.len() > MAX_TEST_CRL_ENTRIES {
        return Err(RemoteConfigError::InvalidBound);
    }
    let ca_key = SigningKey::from_pem(ca.private_key_pem(), rng)?;
    let mut entries = Vec::new();
    for leaf in revoked {
        // Certificate ::= SEQUENCE { tbsCertificate SEQUENCE { [0] version,
        // serialNumber INTEGER, ... } ... }; the serial is copied as encoded.
        let der = decode_first_pem_block(leaf.certificate_pem(), "CERTIFICATE")?;
        let (certificate, _) = parse_der_tlv(&der, 0x30)?;
        let (mut tbs, _) = parse_der_tlv(certificate, 0x30)?;
        if tbs.first() == Some(&0xa0) {
            tbs = parse_der_tlv(tbs, 0xa0)?.1;
        }
        let (serial, _) = parse_der_tlv(tbs, 0x02)?;
        let mut entry = der_tlv(0x02, serial);
        entry.extend_from_slice(&encode_asn1_time(this_update_unix));
        entries.extend_from_slice(&der_tlv(0x30, &entry));
    }
    let algorithm = der_tlv(0x30, &der_tlv(0x06, OID_ECDSA_WITH_SHA256));
    let mut tbs = der_tlv(0x02, &[0x01]);
    tbs.extend_from_slice(&algorithm);
    tbs.extend_from_slice(&encode_name_cn(MEMBER_CA_NAME));
    tbs.extend_from_slice(&encode_asn1_time(this_update_unix));
    tbs.extend_from_slice(&encode_asn1_time(next_update_unix));
    if !entries.is_empty() {
        tbs.extend_from_slice(&der_tlv(0x30, &entries));
    }
    let mut extensions = encode_extension(
        OID_AUTHORITY_KEY_ID,
        false,
        &der_tlv(0x30, &der_tlv(0x80, &ca_key.key_identifier())),
    );
    extensions.extend_from_slice(&encode_extension(
        OID_CRL_NUMBER,
        false,
        &der_integer(&crl_number.to_be_bytes()),
    ));
    tbs.extend_from_slice(&der_tlv(0xa0, &der_tlv(0x30, &extensions)));
    let tbs = der_tlv(0x30, &tbs);
    let signature = ca_key.sign(rng, &tbs)?;
    let mut list = tbs;
    list.extend_from_slice(&algorithm);
    list.extend_from_slice(&der_bit_string(&signature, 0));
    Ok(encode_pem("X509 CRL", &der_tlv(0x30, &list)))
}

fn member_extensions(ski: &[u8; 20], aki: &[u8; 20], alt_names: &[LeafName]) -> Vec<u8> {
    let mut extensions = Vec::new();
    extensions.extend_from_slice(&encode_extension(
        OID_BASIC_CONSTRAINTS,
        true,
        &der_tlv(0x30, &[]),
    ));
    extensions.extend_from_slice(&encode_extension(
        OID_KEY_USAGE,
        true,
        &der_bit_string(&[0x80], 7),
    ));
    let mut usages = der_tlv(0x06, OID_KP_SERVER_AUTH);
    usages.extend_from_slice(&der_tlv(0x06, OID_KP_CLIENT_AUTH));
    extensions.extend_from_slice(&encode_extension(
        OID_EXT_KEY_USAGE,
        false,
        &der_tlv(0x30, &usages),
    ));
    if !alt_names.is_empty() {
        let mut entries = Vec::new();
        for name in alt_names {
            entries.extend_from_slice(&match name {
                LeafName::Dns(name) => der_tlv(0x82, name.as_bytes()),
                LeafName::Ip(IpAddr::V4(address)) => der_tlv(0x87, &address.octets()),
                LeafName::Ip(IpAddr::V6(address)) => der_tlv(0x87, &address.octets()),
            });
        }
        extensions.extend_from_slice(&encode_extension(
            OID_SUBJECT_ALT_NAME,
            false,
            &der_tlv(0x30, &entries),
        ));
    }
    extensions.extend_from_slice(&encode_extension(
        OID_SUBJECT_KEY_ID,
        false,
        &der_tlv(0x04, ski),
    ));
    extensions.extend_from_slice(&encode_extension(
        OID_AUTHORITY_KEY_ID,
        false,
        &der_tlv(0x30, &der_tlv(0x80, aki)),
    ));
    extensions
}
