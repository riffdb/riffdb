//! Member identity over TLS (ADR-0393 decisions 3 and 6): a certificate
//! names a member only by an exact subject-alternative-name match with the
//! TLS identity recorded for it, and binds to a member only when
//! rustls-webpki's subject-name check accepts it for no other recorded
//! member's identity, a wildcard entry included.
//!
//! Both directions apply the same rule: inbound, the caller's verified client
//! leaf must name the member its request claims to come from; outbound, the
//! server leaf of the member being called must name that member; at start,
//! the node's own leaf must name its own identity. Matching is rustls-webpki's:
//! a DNS identity matches only a `dNSName` that `verify_is_valid_for_subject_name`
//! accepts and that `valid_dns_names` lists equal to it ignoring ASCII case,
//! never a wildcard, and a leaf listing more than [`MAX_MEMBER_LEAF_NAMES`]
//! DNS names matches nothing; an address identity matches only an
//! `iPAddress` of the same family with equal octets. A `dNSName` never
//! matches an address identity nor an `iPAddress` a DNS identity, and the
//! subject common name never names a member. A leaf whose validity period
//! exceeds [`MAX_MEMBER_LEAF_VALIDITY`] names nobody (CPC-021).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use riffdb_config::TlsServerIdentity;
use rustls_pki_types::{
    CertificateDer, CertificateRevocationListDer, PrivateKeyDer, ServerName, UnixTime,
};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::client::WebPkiServerVerifier;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::CryptoProvider;
use tokio_rustls::rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error as TlsError, RootCertStore,
    SignatureScheme,
};

/// DNS names read from one leaf; a leaf listing more matches nothing.
pub(super) const MAX_MEMBER_LEAF_NAMES: usize = 64;

/// The longest validity period, notAfter less notBefore, of a member leaf.
pub(super) const MAX_MEMBER_LEAF_VALIDITY: Duration = Duration::from_secs(90 * 24 * 60 * 60);

/// A time after every notAfter an X.509 time can encode.
const AFTER_EVERY_CERTIFICATE: Duration = Duration::from_secs(253_402_300_800);

/// Whether the leaf's validity period is at most [`MAX_MEMBER_LEAF_VALIDITY`].
///
/// The bounds are those rustls-webpki's own validity check reports: it checks
/// the end entity's validity before any chain or signature, and names the
/// bound a time outside it misses. No certificate field is parsed here.
pub(super) fn period_within_cap(leaf: &webpki::EndEntityCert<'_>) -> bool {
    let probe = |seconds: Duration| {
        leaf.verify_for_usage(
            &[],
            &[],
            &[],
            UnixTime::since_unix_epoch(seconds),
            webpki::KeyUsage::client_auth(),
            None,
            None,
        )
    };
    let not_before = match probe(Duration::ZERO) {
        Err(webpki::Error::CertNotValidYet { not_before, .. }) => not_before,
        // Valid from the epoch: a period that long is over the cap.
        _ => UnixTime::since_unix_epoch(Duration::ZERO),
    };
    let Err(webpki::Error::CertExpired { not_after, .. }) = probe(AFTER_EVERY_CERTIFICATE) else {
        return false;
    };
    not_after
        .as_secs()
        .checked_sub(not_before.as_secs())
        .is_some_and(|period| period <= MAX_MEMBER_LEAF_VALIDITY.as_secs())
}

/// Whether the DER leaf `der` names exactly `tls_identity`, a canonical
/// recorded identity, with a validity period of at most 90 days.
pub(super) fn names_exactly(der: &[u8], tls_identity: &str) -> bool {
    let Ok(identity) = TlsServerIdentity::parse(tls_identity) else {
        return false;
    };
    let Ok(name) = ServerName::try_from(identity.as_str()) else {
        return false;
    };
    let der = CertificateDer::from(der);
    let Ok(leaf) = webpki::EndEntityCert::try_from(&der) else {
        return false;
    };
    if !period_within_cap(&leaf) || leaf.verify_is_valid_for_subject_name(&name).is_err() {
        return false;
    }
    match identity {
        TlsServerIdentity::Ip(_) => true,
        TlsServerIdentity::Dns(identity) => {
            let mut listed = 0_usize;
            let mut exact = false;
            for presented in leaf.valid_dns_names() {
                listed += 1;
                if listed > MAX_MEMBER_LEAF_NAMES {
                    return false;
                }
                exact |= !presented.starts_with('*') && presented.eq_ignore_ascii_case(&identity);
            }
            exact
        }
    }
}

/// Whether rustls-webpki's subject-name check accepts the DER leaf `der` for
/// `tls_identity`, another recorded member's identity, as recorded: a
/// wildcard entry counts, and no exactness, canonical-form or validity
/// filter applies. An identity or leaf the check cannot read counts as
/// accepted, so it never lets a leaf bind.
pub(super) fn subject_name_accepts(der: &[u8], tls_identity: &str) -> bool {
    let Ok(name) = ServerName::try_from(tls_identity) else {
        return true;
    };
    let der = CertificateDer::from(der);
    let Ok(leaf) = webpki::EndEntityCert::try_from(&der) else {
        return true;
    };
    leaf.verify_is_valid_for_subject_name(&name).is_ok()
}

/// Whether `der` names exactly `tls_identity` and the subject-name check
/// accepts it for none of `others`, the identities every other recorded
/// member holds.
pub(super) fn names_only(der: &[u8], tls_identity: &str, others: &[String]) -> bool {
    names_exactly(der, tls_identity) && !others.iter().any(|other| subject_name_accepts(der, other))
}

/// Verifies a member's server chain with the library verifier, then that its
/// leaf names exactly the member's recorded identity and no other member's.
#[derive(Debug)]
struct ExactMemberVerifier {
    chain: Arc<WebPkiServerVerifier>,
    tls_identity: String,
    others: Vec<String>,
}

impl ServerCertVerifier for ExactMemberVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        let verified = self.chain.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        )?;
        if names_only(end_entity.as_ref(), &self.tls_identity, &self.others) {
            Ok(verified)
        } else {
            Err(TlsError::InvalidCertificate(
                CertificateError::NotValidForName,
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.chain.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.chain.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.chain.supported_verify_schemes()
    }
}

/// The node's own TLS material for calling members, the member CA its
/// peers' leaves chain to, and the member CA's revocation lists, if any.
pub(super) struct MemberTls {
    provider: Arc<CryptoProvider>,
    roots: Arc<RootCertStore>,
    /// ADR-0393 decision 10, as etcd checks its peer CRL: only a peer's leaf
    /// is looked up; a leaf no list here is authoritative for, and an expired
    /// list, are not refused.
    crls: Vec<CertificateRevocationListDer<'static>>,
    parsed_crls: Vec<webpki::CertRevocationList<'static>>,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

impl MemberTls {
    /// Parses the trust root and the node's own chain and key, all PEM, and
    /// the member CA's revocation lists as `crate::daemon` read them.
    pub(super) fn from_pem(
        roots: &[u8],
        chain: &[u8],
        key: &[u8],
        crls: Vec<CertificateRevocationListDer<'static>>,
    ) -> Option<Self> {
        use rustls_pki_types::pem::PemObject as _;
        let mut store = RootCertStore::empty();
        for root in CertificateDer::pem_slice_iter(roots).take(64) {
            store.add(root.ok()?).ok()?;
        }
        let chain = CertificateDer::pem_slice_iter(chain)
            .take(16)
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let key = PrivateKeyDer::from_pem_slice(key).ok()?;
        let parsed_crls = crls
            .iter()
            .map(|list| webpki::OwnedCertRevocationList::from_der(list.as_ref()).map(Into::into))
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        (!store.is_empty() && !chain.is_empty()).then(|| Self {
            provider: Arc::new(tokio_rustls::rustls::crypto::ring::default_provider()),
            roots: Arc::new(store),
            crls,
            parsed_crls,
            chain,
            key,
        })
    }

    /// The library verifier of a member's server chain under the member CA
    /// and, when configured, its revocation lists.
    fn server_chain_verifier(&self) -> Option<Arc<WebPkiServerVerifier>> {
        let builder = WebPkiServerVerifier::builder_with_provider(
            Arc::clone(&self.roots),
            Arc::clone(&self.provider),
        );
        if self.crls.is_empty() {
            builder.build().ok()
        } else {
            builder
                .with_crls(self.crls.clone())
                .only_check_end_entity_revocation()
                .allow_unknown_revocation_status()
                .build()
                .ok()
        }
    }

    /// Whether this node's own leaf is valid under CPC-021 for `tls_identity`,
    /// its own recorded identity, and for none of `others`: it chains to the
    /// member CA now for both client and server authentication, its validity
    /// period is at most 90 days, and it names exactly that identity. A
    /// control plane whose leaf fails this does not start (CPC-023).
    pub(super) fn own_leaf_valid(&self, tls_identity: &str, others: &[String]) -> bool {
        self.chain.first().is_some_and(|leaf| {
            [
                webpki::KeyUsage::client_auth(),
                webpki::KeyUsage::server_auth(),
            ]
            .into_iter()
            .all(|usage| self.chains_now(leaf.as_ref(), &self.chain[1..], usage, false))
                && names_only(leaf.as_ref(), tls_identity, others)
        })
    }

    /// Whether a client leaf the cluster listener verified still chains to
    /// the member CA for client authentication at the current time and no
    /// current revocation list revokes it: a leaf that expired, or that a
    /// reloaded list revokes, after its connection's handshake is refused.
    pub(super) fn client_leaf_valid_now(&self, der: &[u8]) -> bool {
        self.chains_now(der, &[], webpki::KeyUsage::client_auth(), true)
    }

    fn chains_now(
        &self,
        der: &[u8],
        intermediates: &[CertificateDer<'static>],
        usage: webpki::KeyUsage,
        revocation: bool,
    ) -> bool {
        let der = CertificateDer::from(der);
        let Ok(leaf) = webpki::EndEntityCert::try_from(&der) else {
            return false;
        };
        let lists = self.parsed_crls.iter().collect::<Vec<_>>();
        let options = if revocation {
            webpki::RevocationOptionsBuilder::new(&lists)
                .ok()
                .map(|builder| {
                    builder
                        .with_depth(webpki::RevocationCheckDepth::EndEntity)
                        .with_status_policy(webpki::UnknownStatusPolicy::Allow)
                        .build()
                })
        } else {
            None
        };
        leaf.verify_for_usage(
            self.provider.signature_verification_algorithms.all,
            &self.roots.roots,
            intermediates,
            UnixTime::now(),
            usage,
            options,
            None,
        )
        .is_ok()
    }

    /// A connector that reaches the member recorded with `tls_identity`,
    /// presenting this node's certificate and accepting only a server leaf
    /// that names that member exactly and none of `others`, the identities
    /// of every other recorded member.
    pub(super) fn connector(
        &self,
        tls_identity: &str,
        others: Vec<String>,
        connect_timeout: Duration,
    ) -> Option<MemberConnector> {
        let provider = Arc::clone(&self.provider);
        let chain = self.server_chain_verifier()?;
        let verifier = Arc::new(ExactMemberVerifier {
            chain,
            tls_identity: tls_identity.to_owned(),
            others,
        });
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .ok()?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_client_auth_cert(self.chain.clone(), self.key.clone_key())
            .ok()?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        Some(MemberConnector {
            tls: TlsConnector::from(Arc::new(config)),
            server_name: ServerName::try_from(tls_identity.to_owned()).ok()?,
            connect_timeout,
        })
    }
}

/// Connects to one member over TCP and TLS for a tonic channel.
#[derive(Clone)]
pub(super) struct MemberConnector {
    tls: TlsConnector,
    server_name: ServerName<'static>,
    connect_timeout: Duration,
}

type Connecting =
    Pin<Box<dyn Future<Output = std::io::Result<TokioIo<TlsStream<TcpStream>>>> + Send>>;

impl tower_service::Service<tonic::codegen::http::Uri> for MemberConnector {
    type Response = TokioIo<TlsStream<TcpStream>>;
    type Error = std::io::Error;
    type Future = Connecting;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: tonic::codegen::http::Uri) -> Self::Future {
        let tls = self.tls.clone();
        let server_name = self.server_name.clone();
        let connect_timeout = self.connect_timeout;
        Box::pin(async move {
            let unreachable = || std::io::Error::from(std::io::ErrorKind::InvalidInput);
            let host = uri.host().ok_or_else(unreachable)?;
            let host = host
                .strip_prefix('[')
                .and_then(|host| host.strip_suffix(']'))
                .unwrap_or(host)
                .to_owned();
            let port = uri.port_u16().unwrap_or(443);
            let connected = tokio::time::timeout(connect_timeout, async {
                let tcp = TcpStream::connect((host.as_str(), port)).await?;
                tcp.set_nodelay(true)?;
                tls.connect(server_name, tcp).await
            })
            .await
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut))??;
            Ok(TokioIo::new(connected))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    use riffdb_config::{
        IssuedTlsIdentityPem, MAX_MEMBER_LEAF_VALIDITY_SECONDS, MemberLeafName, MemberLeafShape,
        SystemRandom, TlsServerIdentity, issue_member_ca, issue_member_leaf, issue_member_test_crl,
        issue_member_test_leaf,
    };
    use rustls_pki_types::CertificateDer;
    use rustls_pki_types::pem::PemObject as _;

    use super::{
        MAX_MEMBER_LEAF_NAMES, MemberTls, names_exactly, names_only, subject_name_accepts,
    };

    fn leaf(issued: &IssuedTlsIdentityPem) -> Vec<u8> {
        CertificateDer::from_pem_slice(issued.certificate_pem().as_bytes())
            .unwrap()
            .to_vec()
    }

    fn now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    fn shaped(
        rng: &SystemRandom,
        ca: &IssuedTlsIdentityPem,
        common_name: &str,
        alt_names: Vec<MemberLeafName>,
    ) -> Vec<u8> {
        let now = now();
        leaf(
            &issue_member_test_leaf(
                rng,
                ca,
                &MemberLeafShape {
                    common_name: common_name.to_owned(),
                    alt_names,
                },
                now - 60,
                now + 3_600,
            )
            .unwrap(),
        )
    }

    // req: CPC-021
    #[test]
    fn a_member_is_named_only_by_an_exact_subject_alternative_name() {
        let rng = SystemRandom::new();
        let now = now();
        let ca = issue_member_ca(&rng, now - 60, now + 86_400).unwrap();
        let identity = TlsServerIdentity::parse("node-2.example.com").unwrap();
        let issued = issue_member_leaf(&rng, &ca, &identity, now - 60, now + 3_600).unwrap();
        let node = leaf(&issued);
        assert!(names_exactly(&node, "node-2.example.com"));
        for other in [
            "node-3.example.com",
            "127.0.0.1",
            "*.example.com",
            "NODE-2.example.com",
            "",
        ] {
            // A recorded identity is canonical: an upper-case one is refused
            // before any name is compared.
            assert!(!names_exactly(&node, other), "{other}");
        }
        // A leaf that also names another recorded member binds to nobody.
        let both = shaped(
            &rng,
            &ca,
            "node-2.example.com",
            vec![
                MemberLeafName::Dns("node-2.example.com".to_owned()),
                MemberLeafName::Dns("node-3.example.com".to_owned()),
            ],
        );
        let others = ["node-3.example.com".to_owned()];
        assert!(names_exactly(&both, "node-2.example.com"));
        assert!(!names_only(&both, "node-2.example.com", &others));
        assert!(names_only(&node, "node-2.example.com", &others));
        // A leaf naming its member exactly binds to nobody when a wildcard
        // entry also covers another member: the other-member test is the
        // library's subject-name check, wildcards included.
        let covering = shaped(
            &rng,
            &ca,
            "node-2.example.com",
            vec![
                MemberLeafName::Dns("node-2.example.com".to_owned()),
                MemberLeafName::Dns("*.example.com".to_owned()),
            ],
        );
        assert!(names_exactly(&covering, "node-2.example.com"));
        assert!(!names_exactly(&covering, "node-3.example.com"));
        assert!(subject_name_accepts(&covering, "node-3.example.com"));
        assert!(!names_only(&covering, "node-2.example.com", &others));
        // An identity the check cannot read never lets a leaf bind.
        assert!(subject_name_accepts(&node, "not a name"));
        assert!(!names_only(
            &node,
            "node-2.example.com",
            &["not a name".to_owned()]
        ));
        // The library accepts a wildcard leaf for any one-label name under
        // it; no wildcard names a member.
        let wildcard = shaped(
            &rng,
            &ca,
            "node-2.example.com",
            vec![MemberLeafName::Dns("*.example.com".to_owned())],
        );
        let der = CertificateDer::from(wildcard.as_slice());
        let certificate = webpki::EndEntityCert::try_from(&der).unwrap();
        let name = rustls_pki_types::ServerName::try_from("node-2.example.com").unwrap();
        assert!(certificate.verify_is_valid_for_subject_name(&name).is_ok());
        assert!(!names_exactly(&wildcard, "node-2.example.com"));
        // The common name never names a member.
        let common_name_only = shaped(&rng, &ca, "node-2.example.com", Vec::new());
        assert!(!names_exactly(&common_name_only, "node-2.example.com"));
        // More DNS names than the bound name nobody, the right one included.
        let mut many = (0..MAX_MEMBER_LEAF_NAMES)
            .map(|index| MemberLeafName::Dns(format!("spare-{index}.example.com")))
            .collect::<Vec<_>>();
        many.push(MemberLeafName::Dns("node-2.example.com".to_owned()));
        let crowded = shaped(&rng, &ca, "node-2.example.com", many);
        assert!(!names_exactly(&crowded, "node-2.example.com"));
        // An address names only the same family's address; a DNS name never
        // names an address, nor an address a DNS name.
        let v4 = shaped(
            &rng,
            &ca,
            "member",
            vec![
                MemberLeafName::Ip(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7))),
                MemberLeafName::Dns("192.0.2.8".to_owned()),
            ],
        );
        assert!(names_exactly(&v4, "192.0.2.7"));
        assert!(!names_exactly(&v4, "192.0.2.8"));
        let named = shaped(
            &rng,
            &ca,
            "member",
            vec![MemberLeafName::Ip(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 9)))],
        );
        assert!(!names_exactly(&named, "member.example.com"));
        let mapped = shaped(
            &rng,
            &ca,
            "member",
            vec![MemberLeafName::Ip(IpAddr::V6(
                Ipv4Addr::new(192, 0, 2, 7).to_ipv6_mapped(),
            ))],
        );
        assert!(!names_exactly(&mapped, "192.0.2.7"));
        let v6 = shaped(
            &rng,
            &ca,
            "member",
            vec![MemberLeafName::Ip(IpAddr::V6(Ipv6Addr::LOCALHOST))],
        );
        assert!(names_exactly(&v6, "::1"));
        assert!(!names_exactly(b"not a certificate", "node-2.example.com"));
    }

    /// A leaf whose validity period exceeds 90 days names nobody, even while
    /// it is within that period; exactly 90 days is accepted.
    // req: CPC-021
    #[test]
    fn a_leaf_valid_for_more_than_90_days_names_nobody() {
        let rng = SystemRandom::new();
        let now = now();
        let ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
        let shape = MemberLeafShape {
            common_name: "node-2.example.com".to_owned(),
            alt_names: vec![MemberLeafName::Dns("node-2.example.com".to_owned())],
        };
        let issued = |not_after: u64| {
            leaf(&issue_member_test_leaf(&rng, &ca, &shape, now - 60, not_after).unwrap())
        };
        assert!(names_exactly(
            &issued(now - 60 + MAX_MEMBER_LEAF_VALIDITY_SECONDS),
            "node-2.example.com"
        ));
        assert!(!names_exactly(
            &issued(now - 60 + MAX_MEMBER_LEAF_VALIDITY_SECONDS + 1),
            "node-2.example.com"
        ));
        assert!(!names_exactly(
            &issued(now + 365 * 86_400),
            "node-2.example.com"
        ));
    }

    /// A client leaf is checked against the member CA at the current time,
    /// and the node's own leaf must be valid for its identity and no other
    /// member's, within 90 days, for both client and server authentication.
    // req: CPC-021, CPC-023
    #[test]
    fn a_member_leaf_is_valid_now_only_under_the_member_ca() {
        let rng = SystemRandom::new();
        let now = now();
        let ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
        let foreign = issue_member_ca(&rng, now - 60, now + 86_400).unwrap();
        let identity = TlsServerIdentity::parse("node-2.example.com").unwrap();
        let issued = issue_member_leaf(&rng, &ca, &identity, now - 60, now + 3_600).unwrap();
        let tls = |issued: &IssuedTlsIdentityPem| {
            MemberTls::from_pem(
                ca.certificate_pem().as_bytes(),
                issued.certificate_pem().as_bytes(),
                issued.private_key_pem().as_bytes(),
                Vec::new(),
            )
            .unwrap()
        };
        let own = tls(&issued);
        assert!(own.client_leaf_valid_now(&leaf(&issued)));
        assert!(own.own_leaf_valid("node-2.example.com", &["node-3.example.com".to_owned()]));
        assert!(!own.own_leaf_valid("node-3.example.com", &[]));
        let expired = issue_member_leaf(&rng, &ca, &identity, now - 7_200, now - 3_600).unwrap();
        assert!(!own.client_leaf_valid_now(&leaf(&expired)));
        assert!(!tls(&expired).own_leaf_valid("node-2.example.com", &[]));
        let other_ca = issue_member_leaf(&rng, &foreign, &identity, now - 60, now + 3_600).unwrap();
        assert!(!own.client_leaf_valid_now(&leaf(&other_ca)));
        assert!(!tls(&other_ca).own_leaf_valid("node-2.example.com", &[]));
        let long_lived = issue_member_test_leaf(
            &rng,
            &ca,
            &MemberLeafShape {
                common_name: "node-2.example.com".to_owned(),
                alt_names: vec![MemberLeafName::Dns("node-2.example.com".to_owned())],
            },
            now - 60,
            now + 180 * 86_400,
        )
        .unwrap();
        assert!(
            !tls(&long_lived).own_leaf_valid("node-2.example.com", &[]),
            "a node refuses to start on its own leaf valid for more than 90 days"
        );
        let covering = issue_member_test_leaf(
            &rng,
            &ca,
            &MemberLeafShape {
                common_name: "node-2.example.com".to_owned(),
                alt_names: vec![
                    MemberLeafName::Dns("node-2.example.com".to_owned()),
                    MemberLeafName::Dns("*.example.com".to_owned()),
                ],
            },
            now - 60,
            now + 3_600,
        )
        .unwrap();
        assert!(tls(&covering).own_leaf_valid("node-2.example.com", &[]));
        assert!(
            !tls(&covering)
                .own_leaf_valid("node-2.example.com", &["node-3.example.com".to_owned()]),
            "a node refuses to start on its own leaf a wildcard makes valid for another member"
        );
    }

    fn crl_lists(pem: &[u8]) -> Vec<rustls_pki_types::CertificateRevocationListDer<'static>> {
        rustls_pki_types::CertificateRevocationListDer::pem_slice_iter(pem)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    fn certificate(pem: &[u8]) -> CertificateDer<'static> {
        CertificateDer::from_pem_slice(pem).unwrap()
    }

    /// The handshake's verdict on `leaf` as a member server's leaf for
    /// `node-1.example.com` under `tls`'s member CA and CRLs.
    fn served(tls: &MemberTls, leaf: &CertificateDer<'_>) -> Result<(), String> {
        use tokio_rustls::rustls::client::danger::ServerCertVerifier as _;
        tls.server_chain_verifier()
            .unwrap()
            .verify_server_cert(
                leaf,
                &[],
                &rustls_pki_types::ServerName::try_from("node-1.example.com").unwrap(),
                &[],
                rustls_pki_types::UnixTime::now(),
            )
            .map(|_| ())
            .map_err(|error| format!("{error:?}"))
    }

    /// A CRL from standard CA tooling (`openssl ca -gencrl`, the fixture
    /// under `tests/fixtures/member-crl/`; no key is committed) revokes the
    /// leaf it lists for a member's own connections and for in-request
    /// checks, and leaves the CA's other leaf valid: only the leaf is looked
    /// up, by serial (ADR-0393 decision 10).
    // req: CPC-025
    #[test]
    fn a_crl_from_standard_ca_tooling_revokes_only_the_leaf_it_lists() {
        const CA: &[u8] = include_bytes!("../../tests/fixtures/member-crl/ca.crt");
        const CRL: &[u8] = include_bytes!("../../tests/fixtures/member-crl/member.crl");
        const REVOKED: &[u8] = include_bytes!("../../tests/fixtures/member-crl/revoked.crt");
        const KEPT: &[u8] = include_bytes!("../../tests/fixtures/member-crl/kept.crt");
        let rng = SystemRandom::new();
        let now = now();
        // The node's own material plays no part in checking a peer's leaf.
        let own_ca = issue_member_ca(&rng, now - 60, now + 86_400).unwrap();
        let own = issue_member_leaf(
            &rng,
            &own_ca,
            &TlsServerIdentity::parse("node-2.example.com").unwrap(),
            now - 60,
            now + 3_600,
        )
        .unwrap();
        let tls = |crls| {
            MemberTls::from_pem(
                CA,
                own.certificate_pem().as_bytes(),
                own.private_key_pem().as_bytes(),
                crls,
            )
            .unwrap()
        };
        let revoking = tls(crl_lists(CRL));
        assert!(!revoking.client_leaf_valid_now(&certificate(REVOKED)));
        assert!(revoking.client_leaf_valid_now(&certificate(KEPT)));
        assert!(
            served(&revoking, &certificate(REVOKED))
                .unwrap_err()
                .contains("Revoked")
        );
        served(&revoking, &certificate(KEPT)).unwrap();
        let without = tls(Vec::new());
        assert!(without.client_leaf_valid_now(&certificate(REVOKED)));
        served(&without, &certificate(REVOKED)).unwrap();
    }

    /// etcd's peer CRL semantics: a list another CA issued (the tooling
    /// fixture's, under another issuer name) is not authoritative for a
    /// member leaf, so its status is unknown and the leaf is accepted; an
    /// expired list still revokes. A list under the member CA's name that
    /// another key signed fails closed.
    // req: CPC-025
    #[test]
    fn an_unknown_status_is_accepted_and_an_expired_list_still_revokes() {
        let rng = SystemRandom::new();
        let now = now();
        let ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
        let impostor = issue_member_ca(&rng, now - 60, now + 365 * 86_400).unwrap();
        let identity = TlsServerIdentity::parse("node-1.example.com").unwrap();
        let peer = issue_member_leaf(&rng, &ca, &identity, now - 60, now + 3_600).unwrap();
        let own = issue_member_leaf(
            &rng,
            &ca,
            &TlsServerIdentity::parse("node-2.example.com").unwrap(),
            now - 60,
            now + 3_600,
        )
        .unwrap();
        let tls = |crl: &str| {
            MemberTls::from_pem(
                ca.certificate_pem().as_bytes(),
                own.certificate_pem().as_bytes(),
                own.private_key_pem().as_bytes(),
                crl_lists(crl.as_bytes()),
            )
            .unwrap()
        };
        let peer_leaf = certificate(peer.certificate_pem().as_bytes());
        let foreign =
            std::str::from_utf8(include_bytes!("../../tests/fixtures/member-crl/member.crl"))
                .unwrap();
        assert!(tls(foreign).client_leaf_valid_now(&peer_leaf));
        served(&tls(foreign), &peer_leaf).unwrap();
        let forged = issue_member_test_crl(&rng, &impostor, &[], 1, now - 60, now + 3_600).unwrap();
        assert!(!tls(&forged).client_leaf_valid_now(&peer_leaf));
        assert!(served(&tls(&forged), &peer_leaf).is_err());
        let expired =
            issue_member_test_crl(&rng, &ca, &[&peer], 2, now - 7_200, now - 3_600).unwrap();
        assert!(!tls(&expired).client_leaf_valid_now(&peer_leaf));
        assert!(
            served(&tls(&expired), &peer_leaf)
                .unwrap_err()
                .contains("Revoked")
        );
        let empty = issue_member_test_crl(&rng, &ca, &[], 3, now - 60, now + 3_600).unwrap();
        assert!(tls(&empty).client_leaf_valid_now(&peer_leaf));
    }
}
