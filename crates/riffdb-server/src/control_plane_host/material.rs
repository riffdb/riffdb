//! The control plane's certificate material, checked before the daemon opens
//! any listener or store (ADR-0393 decisions 1 and 2, CPC-025): the member
//! CA stands apart from every application listener's client CA bundle, no
//! application server chain verifies against it, and the node's own leaf
//! chains to it now with both client and server authentication, lasts at
//! most 90 days and is valid for the node's TLS identity.
//!
//! A member CA certificate and an application client CA certificate touch
//! when they are equal, share a subject public key, or either one's key
//! verifies the other's signature: rustls-webpki reads the certificates and
//! checks the signatures with the TLS provider's algorithms, so no parser is
//! added. A certificate that cannot be read counts as touching, so it never
//! lets a configuration start.

use std::path::{Path, PathBuf};

use rustls_pki_types::pem::PemObject as _;
use rustls_pki_types::{CertificateDer, SignatureVerificationAlgorithm, UnixTime};
use tokio_rustls::rustls::RootCertStore;

use crate::config::ControlPlaneMaterialRefusal as Refusal;

/// Certificates one member CA or application client CA bundle may hold.
const MAX_BUNDLE_CERTIFICATES: usize = 64;
/// Certificates one member chain may hold.
const MAX_CHAIN_CERTIFICATES: usize = 16;
/// Bytes of one certificate or key file.
const MAX_MATERIAL_BYTES: u64 = 256 * 1024;

/// The application side the member CA must stand apart from: every
/// application listener's client CA bundle and server chain. A file that
/// does not exist yet, such as one a listener issues itself, is skipped:
/// nothing it will hold can touch the member CA.
#[derive(Default)]
pub(crate) struct ApplicationTls {
    pub(crate) client_cas: Vec<PathBuf>,
    pub(crate) server_chains: Vec<PathBuf>,
}

fn algorithms() -> &'static [&'static dyn SignatureVerificationAlgorithm] {
    tokio_rustls::rustls::crypto::ring::default_provider()
        .signature_verification_algorithms
        .all
}

fn read(path: &Path, private: bool) -> Option<Vec<u8>> {
    crate::daemon::read_transport_file(path, MAX_MATERIAL_BYTES, private)
        .ok()
        .map(|(bytes, _)| bytes)
}

/// The PEM certificates of `pem`: `None` when one is malformed, there are
/// none, or there are more than `limit`.
fn certificates(pem: &[u8], limit: usize) -> Option<Vec<CertificateDer<'static>>> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .take(limit + 1)
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    (!certificates.is_empty() && certificates.len() <= limit).then_some(certificates)
}

/// Whether `issuer`'s key verifies `subject`'s signature; unreadable counts
/// as signed.
fn signed_by(subject: &CertificateDer<'_>, issuer: &CertificateDer<'_>) -> bool {
    let Some((tbs, signature)) = riffdb_config::certificate_signed_parts(subject.as_ref()) else {
        return true;
    };
    let Ok(issuer) = webpki::EndEntityCert::try_from(issuer) else {
        return true;
    };
    algorithms()
        .iter()
        .any(|algorithm| issuer.verify_signature(*algorithm, tbs, signature).is_ok())
}

/// The subject public key of `certificate`.
fn public_key(certificate: &CertificateDer<'_>) -> Option<Vec<u8>> {
    webpki::anchor_from_trusted_cert(certificate)
        .ok()
        .map(|anchor| anchor.subject_public_key_info.as_ref().to_vec())
}

/// Whether a member CA certificate touches an application client CA
/// certificate (decision 1).
pub(super) fn touches(member: &CertificateDer<'_>, application: &CertificateDer<'_>) -> bool {
    if member == application {
        return true;
    }
    match (public_key(member), public_key(application)) {
        (Some(member), Some(application)) if member != application => {}
        _ => return true,
    }
    signed_by(application, member) || signed_by(member, application)
}

/// Whether `chain`'s leaf verifies against `roots` now for server
/// authentication.
fn verifies_for_server(roots: &RootCertStore, chain: &[CertificateDer<'_>]) -> bool {
    let Some((leaf, intermediates)) = chain.split_first() else {
        return false;
    };
    let Ok(leaf) = webpki::EndEntityCert::try_from(leaf) else {
        return false;
    };
    leaf.verify_for_usage(
        algorithms(),
        &roots.roots,
        intermediates,
        UnixTime::now(),
        webpki::KeyUsage::server_auth(),
        None,
        None,
    )
    .is_ok()
}

/// Decision 2 for the node's own leaf: it chains to the member CA now with
/// client and with server authentication, lasts at most 90 days and is
/// valid for `tls_identity`.
pub(super) fn check_own_leaf(
    roots: &RootCertStore,
    chain: &[CertificateDer<'_>],
    tls_identity: &str,
) -> Result<(), Refusal> {
    let (leaf_der, intermediates) = chain
        .split_first()
        .ok_or(Refusal::MemberCertificateUnreadable)?;
    let leaf = webpki::EndEntityCert::try_from(leaf_der)
        .map_err(|_| Refusal::MemberLeafNotUnderMemberCa)?;
    for (usage, missing) in [
        (
            webpki::KeyUsage::client_auth(),
            Refusal::MemberLeafWithoutClientAuth,
        ),
        (
            webpki::KeyUsage::server_auth(),
            Refusal::MemberLeafWithoutServerAuth,
        ),
    ] {
        match leaf.verify_for_usage(
            algorithms(),
            &roots.roots,
            intermediates,
            UnixTime::now(),
            usage,
            None,
            None,
        ) {
            Ok(_) => {}
            Err(webpki::Error::RequiredEkuNotFoundContext(_)) => return Err(missing),
            Err(_) => return Err(Refusal::MemberLeafNotUnderMemberCa),
        }
    }
    if !super::member_tls::period_within_cap(&leaf) {
        return Err(Refusal::MemberLeafOverNinetyDays);
    }
    if !super::member_tls::names_exactly(leaf_der.as_ref(), tls_identity) {
        return Err(Refusal::MemberLeafNotForIdentity);
    }
    Ok(())
}

/// Every decision 1 and 2 check over the files as they are on disk now.
pub(super) fn check(
    member_ca: &Path,
    certificate_chain: &Path,
    private_key: &Path,
    tls_identity: &str,
    application: &ApplicationTls,
) -> Result<(), Refusal> {
    let member_cas = read(member_ca, false)
        .and_then(|pem| certificates(&pem, MAX_BUNDLE_CERTIFICATES))
        .ok_or(Refusal::MemberCaUnreadable)?;
    let mut roots = RootCertStore::empty();
    for certificate in &member_cas {
        roots
            .add(certificate.clone())
            .map_err(|_| Refusal::MemberCaUnreadable)?;
    }
    for path in &application.client_cas {
        if !path.exists() {
            continue;
        }
        let bundle = read(path, false)
            .and_then(|pem| certificates(&pem, MAX_BUNDLE_CERTIFICATES))
            .ok_or(Refusal::MemberCaSharedWithApplication)?;
        if member_cas.iter().any(|member| {
            bundle
                .iter()
                .any(|application| touches(member, application))
        }) {
            return Err(Refusal::MemberCaSharedWithApplication);
        }
    }
    for path in &application.server_chains {
        if !path.exists() {
            continue;
        }
        if let Some(chain) =
            read(path, false).and_then(|pem| certificates(&pem, MAX_CHAIN_CERTIFICATES))
            && verifies_for_server(&roots, &chain)
        {
            return Err(Refusal::ApplicationServerChainUnderMemberCa);
        }
    }
    let chain = read(certificate_chain, false)
        .and_then(|pem| certificates(&pem, MAX_CHAIN_CERTIFICATES))
        .ok_or(Refusal::MemberCertificateUnreadable)?;
    let key = read(private_key, true).ok_or(Refusal::MemberCertificateUnreadable)?;
    rustls_pki_types::PrivateKeyDer::from_pem_slice(&key)
        .map_err(|_| Refusal::MemberCertificateUnreadable)?;
    check_own_leaf(&roots, &chain, tls_identity)
}
