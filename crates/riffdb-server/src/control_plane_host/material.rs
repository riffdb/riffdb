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

/// Decision 10's optional member CRL: every list in it parses, names a member
/// CA certificate as its issuer, and, where it is authoritative for the
/// node's own leaf, carries a valid signature and does not revoke it. Only
/// the leaf is checked, and an unknown status or an expired list is
/// accepted, as the handshakes check it.
pub(super) fn check_revocation(
    roots: &RootCertStore,
    chain: &[CertificateDer<'_>],
    member_crl: &Path,
) -> Result<(), Refusal> {
    let (lists, _) = crate::daemon::load_revocation_lists(member_crl)
        .map_err(|_| Refusal::MemberCrlUnreadable)?;
    let lists = lists
        .iter()
        .map(|list| webpki::OwnedCertRevocationList::from_der(list.as_ref()).map(Into::into))
        .collect::<Result<Vec<webpki::CertRevocationList<'_>>, _>>()
        .map_err(|_| Refusal::MemberCrlUnreadable)?;
    if !lists.iter().all(|list| {
        roots
            .roots
            .iter()
            .any(|anchor| anchor.subject.as_ref() == list.issuer())
    }) {
        return Err(Refusal::MemberCrlUnreadable);
    }
    let (leaf, intermediates) = chain
        .split_first()
        .ok_or(Refusal::MemberCertificateUnreadable)?;
    let leaf =
        webpki::EndEntityCert::try_from(leaf).map_err(|_| Refusal::MemberLeafNotUnderMemberCa)?;
    let references = lists.iter().collect::<Vec<_>>();
    let options = webpki::RevocationOptionsBuilder::new(&references)
        .map_err(|_| Refusal::MemberCrlUnreadable)?
        .with_depth(webpki::RevocationCheckDepth::EndEntity)
        .with_status_policy(webpki::UnknownStatusPolicy::Allow)
        .build();
    match leaf.verify_for_usage(
        algorithms(),
        &roots.roots,
        intermediates,
        UnixTime::now(),
        webpki::KeyUsage::client_auth(),
        Some(options),
        None,
    ) {
        Ok(_) => Ok(()),
        Err(webpki::Error::CertRevoked) => Err(Refusal::MemberLeafRevoked),
        Err(_) => Err(Refusal::MemberCrlUnreadable),
    }
}

/// Every decision 1, 2 and 10 check over the files as they are on disk now.
pub(super) fn check(
    member_ca: &Path,
    member_crl: Option<&Path>,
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
    check_own_leaf(&roots, &chain, tls_identity)?;
    match member_crl {
        Some(member_crl) => check_revocation(&roots, &chain, member_crl),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use riffdb_config::{
        SystemRandom, TlsServerIdentity, issue_member_ca, issue_member_leaf, issue_member_test_crl,
    };

    use super::{ApplicationTls, Refusal, check};

    /// Decision 10 at start: a member CRL that cannot be read or parsed, or
    /// that no member CA issued, refuses start, and so does one that revokes
    /// the node's own leaf; a list revoking another leaf, or none, starts.
    // req: CPC-025
    #[test]
    fn a_member_crl_is_validated_at_start() {
        let rng = SystemRandom::new();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, contents: &str, private: bool| {
            let path = dir.path().join(name);
            riffdb_config::write_protected_pem_file(&path, contents, private).unwrap();
            path
        };
        let ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
        let other_ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
        let identity = TlsServerIdentity::parse("node-1.example.com").unwrap();
        let own = issue_member_leaf(&rng, &ca, &identity, now - 60, now + 3_600).unwrap();
        let peer = issue_member_leaf(
            &rng,
            &ca,
            &TlsServerIdentity::parse("node-2.example.com").unwrap(),
            now - 60,
            now + 3_600,
        )
        .unwrap();
        let member_ca = write("member-ca.pem", ca.certificate_pem(), false);
        let chain = write("member.pem", own.certificate_pem(), false);
        let key = write("member.key", own.private_key_pem(), true);
        let with = |name: &str, crl: Option<&str>| {
            let crl = crl.map(|contents| write(name, contents, false));
            check(
                &member_ca,
                crl.as_deref(),
                &chain,
                &key,
                "node-1.example.com",
                &ApplicationTls::default(),
            )
        };
        let crl = |issuer, revoked: &[_]| {
            issue_member_test_crl(&rng, issuer, revoked, 1, now - 60, now + 3_600).unwrap()
        };
        assert_eq!(with("none.crl", None), Ok(()));
        assert_eq!(with("empty.crl", Some(&crl(&ca, &[]))), Ok(()));
        assert_eq!(with("peer.crl", Some(&crl(&ca, &[&peer]))), Ok(()));
        assert_eq!(
            with("own.crl", Some(&crl(&ca, &[&own]))),
            Err(Refusal::MemberLeafRevoked)
        );
        assert_eq!(
            with("foreign.crl", Some(&crl(&other_ca, &[]))),
            Err(Refusal::MemberCrlUnreadable),
            "a list no member CA issued"
        );
        assert_eq!(
            with(
                "garbage.crl",
                Some("-----BEGIN X509 CRL-----\nAAAA\n-----END X509 CRL-----\n")
            ),
            Err(Refusal::MemberCrlUnreadable)
        );
        assert_eq!(
            check(
                &member_ca,
                Some(&dir.path().join("missing.crl")),
                &chain,
                &key,
                "node-1.example.com",
                &ApplicationTls::default(),
            ),
            Err(Refusal::MemberCrlUnreadable)
        );
    }
}
