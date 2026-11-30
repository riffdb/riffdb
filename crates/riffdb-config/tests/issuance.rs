// req: CPC-023, NET-001, NET-003
//! Certificate issuance signed by ring (ADR-0331 as amended by ADR-0393
//! decision 11): application bundles and member certificates verify under the
//! TLS stack's own verifier, member leaves have exactly one name, both usages
//! and at most 90 days, the member CA stands apart from the application CA,
//! keys written by the removed encoder still load and renew, and the crate
//! keeps no P-256 arithmetic and reads no entropy.

use std::time::{SystemTime, UNIX_EPOCH};

use riffdb_config::{
    CanonicalHttpsEndpoint, IssuedTlsIdentityPem, MAX_MEMBER_LEAF_VALIDITY_SECONDS, SystemRandom,
    TlsServerIdentity, certificate_validity_window_unix, issue_member_ca, issue_member_leaf,
    issue_tls_bundle_at, reissue_leaf_bundle_from_ca_pem,
};
use rustls_pki_types::pem::PemObject as _;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn der(pem: &str) -> CertificateDer<'static> {
    CertificateDer::from_pem_slice(pem.as_bytes()).unwrap()
}

/// Verifies `leaf` against the trust root `ca` for `usage` at `at`.
fn chains(
    ca: &IssuedTlsIdentityPem,
    leaf: &IssuedTlsIdentityPem,
    usage: webpki::KeyUsage,
    at: u64,
) -> Result<(), webpki::Error> {
    let root = der(ca.certificate_pem());
    let anchor = webpki::anchor_from_trusted_cert(&root).unwrap().to_owned();
    let leaf = der(leaf.certificate_pem());
    let leaf = webpki::EndEntityCert::try_from(&leaf).unwrap();
    leaf.verify_for_usage(
        webpki::ALL_VERIFICATION_ALGS,
        &[anchor],
        &[],
        UnixTime::since_unix_epoch(std::time::Duration::from_secs(at)),
        usage,
        None,
        None,
    )
    .map(|_| ())
}

fn dns_names(leaf: &IssuedTlsIdentityPem) -> Vec<String> {
    let leaf = der(leaf.certificate_pem());
    let leaf = webpki::EndEntityCert::try_from(&leaf).unwrap();
    leaf.valid_dns_names().map(str::to_owned).collect()
}

#[test]
fn an_application_bundle_is_signed_by_ring_and_verifies() {
    let rng = SystemRandom::new();
    let endpoint = CanonicalHttpsEndpoint::parse("https://127.0.0.1:7443").unwrap();
    let now = now();
    let bundle = issue_tls_bundle_at(&rng, &endpoint, now, 365, true).unwrap();
    chains(
        bundle.ca(),
        bundle.server(),
        webpki::KeyUsage::server_auth(),
        now,
    )
    .unwrap();
    let client = bundle.client().unwrap();
    chains(bundle.ca(), client, webpki::KeyUsage::client_auth(), now).unwrap();
    let server = der(bundle.server().certificate_pem());
    let server = webpki::EndEntityCert::try_from(&server).unwrap();
    server
        .verify_is_valid_for_subject_name(&ServerName::try_from("127.0.0.1").unwrap())
        .unwrap();
    for issued in [bundle.ca(), bundle.server(), client] {
        PrivateKeyDer::from_pem_slice(issued.private_key_pem().as_bytes()).unwrap();
    }
    // Keys and serials come from the random source: two bundles share none.
    let again = issue_tls_bundle_at(&rng, &endpoint, now, 365, true).unwrap();
    assert_ne!(again.ca().private_key_pem(), bundle.ca().private_key_pem());
    assert_ne!(
        again.server().certificate_pem(),
        bundle.server().certificate_pem()
    );
}

#[test]
fn a_renewed_leaf_keeps_the_ca_and_never_outlives_it() {
    let rng = SystemRandom::new();
    let endpoint = CanonicalHttpsEndpoint::parse("https://127.0.0.1:7443").unwrap();
    let now = now();
    let base = issue_tls_bundle_at(&rng, &endpoint, now, 10, false).unwrap();
    let (_, ca_not_after) = certificate_validity_window_unix(base.ca().certificate_pem()).unwrap();
    let renewed = reissue_leaf_bundle_from_ca_pem(
        &rng,
        base.ca().certificate_pem(),
        base.ca().private_key_pem(),
        &endpoint,
        3_650,
        true,
    )
    .unwrap();
    assert_eq!(renewed.ca(), base.ca());
    let (_, leaf_not_after) =
        certificate_validity_window_unix(renewed.server().certificate_pem()).unwrap();
    assert!(leaf_not_after <= ca_not_after);
    chains(
        base.ca(),
        renewed.server(),
        webpki::KeyUsage::server_auth(),
        now,
    )
    .unwrap();
    chains(
        base.ca(),
        renewed.client().unwrap(),
        webpki::KeyUsage::client_auth(),
        now,
    )
    .unwrap();
    // An expired CA fails closed.
    let expired = issue_tls_bundle_at(&rng, &endpoint, 1_000_000_000, 1, false).unwrap();
    assert!(
        reissue_leaf_bundle_from_ca_pem(
            &rng,
            expired.ca().certificate_pem(),
            expired.ca().private_key_pem(),
            &endpoint,
            30,
            false,
        )
        .is_err()
    );
}

/// The PKCS#8 v1 layout the removed hand-written encoder wrote for every
/// P-256 key, frozen: version 0, `id-ecPublicKey` with `prime256v1`, and an
/// SEC 1 `ECPrivateKey` (version 1, the 32-byte scalar, `[1]` the
/// uncompressed public point). Only the layout is frozen; no key is.
const LEGACY_PKCS8_PREFIX: [u8; 36] = [
    0x30, 0x81, 0x87, 0x02, 0x01, 0x00, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02,
    0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x04, 0x6d, 0x30, 0x6b, 0x02,
    0x01, 0x01, 0x04, 0x20,
];
const LEGACY_PKCS8_PUBLIC_TAG: [u8; 5] = [0xa1, 0x44, 0x03, 0x42, 0x00];

fn pem(label: &str, der: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::new();
    for chunk in der.chunks(3) {
        let bytes = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let symbols = [
            bytes[0] >> 2,
            ((bytes[0] & 3) << 4) | (bytes[1] >> 4),
            ((bytes[1] & 15) << 2) | (bytes[2] >> 6),
            bytes[2] & 63,
        ];
        for (index, symbol) in symbols.into_iter().enumerate() {
            text.push(if index <= chunk.len() {
                char::from(ALPHABET[usize::from(symbol)])
            } else {
                '='
            });
        }
    }
    let mut out = format!("-----BEGIN {label}-----\n");
    for line in text.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(line).unwrap());
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

/// A CA key written in the removed encoder's layout loads, and renews leaves
/// that chain to its certificate. The key is minted at run time.
#[test]
fn a_key_in_the_removed_encoders_layout_loads_and_renews() {
    let rng = SystemRandom::new();
    let endpoint = CanonicalHttpsEndpoint::parse("https://127.0.0.1:7443").unwrap();
    let now = now();
    let base = issue_tls_bundle_at(&rng, &endpoint, now, 30, false).unwrap();
    let issued = PrivateKeyDer::from_pem_slice(base.ca().private_key_pem().as_bytes()).unwrap();
    let issued = issued.secret_der();
    assert_eq!(issued.len(), 138);
    assert_eq!(issued[..36], LEGACY_PKCS8_PREFIX);
    assert_eq!(issued[68..73], LEGACY_PKCS8_PUBLIC_TAG);
    // Re-encode the same key exactly as the removed encoder did.
    let mut legacy = LEGACY_PKCS8_PREFIX.to_vec();
    legacy.extend_from_slice(&issued[36..68]);
    legacy.extend_from_slice(&LEGACY_PKCS8_PUBLIC_TAG);
    legacy.extend_from_slice(&issued[73..]);
    assert_eq!(legacy, issued);
    let legacy_pem = pem("PRIVATE KEY", &legacy);
    let renewed = reissue_leaf_bundle_from_ca_pem(
        &rng,
        base.ca().certificate_pem(),
        &legacy_pem,
        &endpoint,
        30,
        true,
    )
    .unwrap();
    chains(
        base.ca(),
        renewed.server(),
        webpki::KeyUsage::server_auth(),
        now,
    )
    .unwrap();
}

#[test]
fn a_member_leaf_has_one_name_both_usages_and_at_most_90_days() {
    let rng = SystemRandom::new();
    let now = now();
    let ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
    let identity = TlsServerIdentity::parse("node-1.example.com").unwrap();
    let leaf = issue_member_leaf(&rng, &ca, &identity, now - 60, now + 30 * 86_400).unwrap();
    for usage in [
        webpki::KeyUsage::server_auth(),
        webpki::KeyUsage::client_auth(),
    ] {
        chains(&ca, &leaf, usage, now).unwrap();
    }
    assert_eq!(dns_names(&leaf), ["node-1.example.com"]);
    let address = TlsServerIdentity::parse("192.0.2.7").unwrap();
    let by_address = issue_member_leaf(&rng, &ca, &address, now - 60, now + 86_400).unwrap();
    assert!(dns_names(&by_address).is_empty());
    let certificate = der(by_address.certificate_pem());
    let certificate = webpki::EndEntityCert::try_from(&certificate).unwrap();
    certificate
        .verify_is_valid_for_subject_name(&ServerName::try_from("192.0.2.7").unwrap())
        .unwrap();
    // Exactly 90 days is the longest a member leaf lasts.
    issue_member_leaf(
        &rng,
        &ca,
        &identity,
        now,
        now + MAX_MEMBER_LEAF_VALIDITY_SECONDS,
    )
    .unwrap();
    assert!(
        issue_member_leaf(
            &rng,
            &ca,
            &identity,
            now,
            now + MAX_MEMBER_LEAF_VALIDITY_SECONDS + 1
        )
        .is_err()
    );
    assert!(issue_member_leaf(&rng, &ca, &identity, now, now).is_err());
}

/// The member CA is issued apart from the application CA: its own key, its
/// own name, and an application CA verifies none of its leaves.
#[test]
fn the_member_ca_stands_apart_from_the_application_ca() {
    let rng = SystemRandom::new();
    let now = now();
    let endpoint = CanonicalHttpsEndpoint::parse("https://node-1.example.com:7443").unwrap();
    let application = issue_tls_bundle_at(&rng, &endpoint, now, 30, true).unwrap();
    let member_ca = issue_member_ca(&rng, now - 60, now + 86_400).unwrap();
    assert_ne!(
        member_ca.private_key_pem(),
        application.ca().private_key_pem()
    );
    let identity = TlsServerIdentity::parse("node-1.example.com").unwrap();
    let leaf = issue_member_leaf(&rng, &member_ca, &identity, now - 60, now + 3_600).unwrap();
    assert!(
        chains(
            application.ca(),
            &leaf,
            webpki::KeyUsage::client_auth(),
            now
        )
        .is_err()
    );
    assert!(
        chains(
            &member_ca,
            application.client().unwrap(),
            webpki::KeyUsage::client_auth(),
            now
        )
        .is_err()
    );
}

/// ADR-0393 decision 1: a certificate's signed parts are exactly what its
/// issuer's key verifies, and anything but one whole certificate has none.
// req: CPC-025
#[test]
fn a_certificates_signed_parts_verify_under_its_issuer_only() {
    let rng = SystemRandom::new();
    let now = now();
    let ca = issue_member_ca(&rng, now - 60, now + 86_400).unwrap();
    let other = issue_member_ca(&rng, now - 60, now + 86_400).unwrap();
    let identity = TlsServerIdentity::parse("node-1.example.com").unwrap();
    let leaf = issue_member_leaf(&rng, &ca, &identity, now - 60, now + 86_400).unwrap();
    let leaf_der = der(leaf.certificate_pem());
    let (tbs, signature) = riffdb_config::certificate_signed_parts(&leaf_der).unwrap();
    let verifies = |issuer: &IssuedTlsIdentityPem| {
        let issuer = der(issuer.certificate_pem());
        webpki::EndEntityCert::try_from(&issuer)
            .unwrap()
            .verify_signature(webpki::ring::ECDSA_P256_SHA256, tbs, signature)
            .is_ok()
    };
    assert!(verifies(&ca));
    assert!(!verifies(&other));
    let mut trailing = leaf_der.to_vec();
    trailing.push(0);
    assert!(riffdb_config::certificate_signed_parts(&trailing).is_none());
    assert!(riffdb_config::certificate_signed_parts(&leaf_der[..leaf_der.len() - 1]).is_none());
    assert!(riffdb_config::certificate_signed_parts(&[]).is_none());
}

/// ADR-0393 decision 12: no P-256 arithmetic remains and no entropy is read
/// here; every key and signature is ring's.
#[test]
fn the_crate_keeps_no_p256_arithmetic_and_reads_no_entropy() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut sources = vec![root.join("src")];
    let mut files = Vec::new();
    while let Some(path) = sources.pop() {
        for entry in std::fs::read_dir(&path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                sources.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                files.push(path);
            }
        }
    }
    assert!(files.len() >= 3, "{files:?}");
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap();
        for forbidden in [
            "U256",
            "scalar_mul",
            "mul_mod",
            "inv_mod",
            "JacobianPoint",
            "P256_N",
            "/dev/urandom",
            "SystemRandom::new",
            "getrandom",
            "fn sha256",
        ] {
            assert!(
                !text.contains(forbidden),
                "{} contains {forbidden}",
                file.display()
            );
        }
    }
    let manifest = std::fs::read_to_string(root.join("Cargo.toml")).unwrap();
    for forbidden in ["getrandom", "p256", "rand "] {
        assert!(
            !manifest.contains(forbidden),
            "Cargo.toml names {forbidden}"
        );
    }
}
