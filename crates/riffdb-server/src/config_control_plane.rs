//! The public control-plane configuration, `[server.replication.control_plane]`
//! (ADR-0393 decisions 1, 2 and 12; ADR-0387 decisions 7 and 11). It names
//! the node's dedicated cluster listener, the endpoint and TLS identity its
//! member record carries, the member CA, the node's own member leaf and key,
//! its replication credential and the lease timing. Every missing or
//! out-of-range part is a typed refusal with its remedy; values never enter
//! a diagnostic. The cluster id is never configured: `cluster init` samples
//! it.
use super::*;
use riffdb_config::TlsServerIdentity;
use riffdb_replication::{ControlPlaneConfig, MAX_CLOCK_RATE_ERROR_PPM, MIN_CLOCK_RATE_ERROR_PPM};

/// The default `lease_duration_ms`, L (ADR-0387 decision 7).
const DEFAULT_LEASE_DURATION_MS: u64 = 2_000;
/// The accepted range of `lease_duration_ms`.
const LEASE_DURATION_MS: std::ops::RangeInclusive<u64> = 500..=30_000;
/// The default `max_clock_rate_error_ppm`, ρ (ADR-0387 decision 7).
const DEFAULT_MAX_CLOCK_RATE_ERROR_PPM: u32 = 50_000;

/// One node's configured control plane, its files not yet read.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ConfiguredControlPlane {
    /// The cluster listener's bind address.
    pub(crate) listen: SocketAddr,
    /// The cluster listener's endpoint as members reach it, recorded in this
    /// node's member record.
    pub(crate) endpoint: CanonicalHttpsEndpoint,
    /// The TLS identity recorded for this node, which its member leaf names.
    pub(crate) tls_identity: TlsServerIdentity,
    /// The member CA bundle: the only trust root of member leaves.
    pub(crate) member_ca: ProtectedFilePath,
    /// The member CA's optional certificate revocation list (ADR-0393
    /// decision 10): a member leaf it revokes is refused at every handshake.
    pub(crate) member_crl: Option<ProtectedFilePath>,
    /// This node's member leaf, its chain and its key.
    pub(crate) certificate_chain: ProtectedFilePath,
    pub(crate) private_key: ProtectedFilePath,
    /// The administrative replication credential the node presents to its
    /// peers.
    pub(crate) credential_file: ProtectedFilePath,
    /// The control-plane timing, validated against decision 7.
    pub(crate) timing: ControlPlaneConfig,
    /// The join file `riffdb cluster member add --join-file` or `cluster
    /// status --join-file` wrote, which a joining node starts from (ADR-0414
    /// decision 3). Read at start until the node applies a membership that
    /// records it.
    pub(crate) join_file: Option<PathBuf>,
}

impl fmt::Debug for ConfiguredControlPlane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConfiguredControlPlane([redacted])")
    }
}

/// Why the control plane's certificate material is refused at start or at
/// reload (ADR-0393 decisions 1 and 2, CPC-025). No refusal names a path,
/// identity or certificate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ControlPlaneMaterialRefusal {
    /// The member CA bundle is unreadable, empty, or holds more than 64
    /// certificates.
    MemberCaUnreadable,
    /// A member CA certificate equals, shares a subject public key with,
    /// issued or was issued by a certificate in an application listener's
    /// client CA bundle, or that bundle cannot be read to tell.
    MemberCaSharedWithApplication,
    /// An application listener's server chain verifies against the member
    /// CA.
    ApplicationServerChainUnderMemberCa,
    /// This member's certificate chain or key cannot be read.
    MemberCertificateUnreadable,
    /// This member's leaf does not verify against the member CA now.
    MemberLeafNotUnderMemberCa,
    /// This member's leaf lacks `id-kp-clientAuth`.
    MemberLeafWithoutClientAuth,
    /// This member's leaf lacks `id-kp-serverAuth`.
    MemberLeafWithoutServerAuth,
    /// This member's leaf is valid for more than 90 days.
    MemberLeafOverNinetyDays,
    /// This member's leaf is not valid for its `tls_identity`.
    MemberLeafNotForIdentity,
    /// The member CRL file is unreadable, malformed, holds more than 64
    /// lists, or holds a list no member CA issued.
    MemberCrlUnreadable,
    /// The member CRL revokes this member's own leaf.
    MemberLeafRevoked,
}

impl fmt::Display for ControlPlaneMaterialRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::MemberCaUnreadable => {
                "the member CA cannot be read; set member_ca to a protected PEM bundle of 1 to 64 CA certificates"
            }
            Self::MemberCaSharedWithApplication => {
                "the member CA equals, shares a key with, issued or was issued by a certificate in an application listener's client CA bundle; issue member certificates from a dedicated member CA that no application client CA bundle holds, issued or was issued by"
            }
            Self::ApplicationServerChainUnderMemberCa => {
                "an application listener's server certificate verifies against the member CA; issue application server certificates from a CA other than the member CA"
            }
            Self::MemberCertificateUnreadable => {
                "this member's certificate chain or private key cannot be read; set certificate_chain and private_key to protected PEM files of the member leaf and its key"
            }
            Self::MemberLeafNotUnderMemberCa => {
                "this member's certificate does not verify against the member CA now; issue it from the member CA and renew it before it expires"
            }
            Self::MemberLeafWithoutClientAuth => {
                "this member's certificate lacks the clientAuth extended key usage; issue a member leaf with both clientAuth and serverAuth"
            }
            Self::MemberLeafWithoutServerAuth => {
                "this member's certificate lacks the serverAuth extended key usage; issue a member leaf with both clientAuth and serverAuth"
            }
            Self::MemberLeafOverNinetyDays => {
                "this member's certificate is valid for more than 90 days; issue a member leaf valid for at most 90 days and renew it before it expires"
            }
            Self::MemberLeafNotForIdentity => {
                "this member's certificate is not valid for its tls_identity; issue a member leaf whose subject alternative name is exactly tls_identity"
            }
            Self::MemberCrlUnreadable => {
                "the member CRL cannot be used; set member_crl to a protected PEM file of 1 to 64 certificate revocation lists, each issued by a member CA"
            }
            Self::MemberLeafRevoked => {
                "this member's certificate is revoked by the member CRL; issue this member a new member leaf"
            }
        })
    }
}

/// Why a joining node refused to start (ADR-0414 decisions 4 and 5,
/// annex 4.5). Nothing was changed; no refusal names a path, id or value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ControlPlaneJoinRefusal {
    /// The join file is missing, unreadable, over its bounds or malformed,
    /// and the node holds no control store that governs it.
    JoinFileUnreadable,
    /// The join file records no member, or more than one, with this node's
    /// `endpoint` and `tls_identity`.
    JoinFileWithoutThisNode,
    /// The data directory holds a primary store, which may hold writes
    /// outside the cluster.
    JoinWithPrimaryStore,
    /// The control store or join marker records another node or cluster id
    /// than the join file or each other.
    JoinOfAnotherIdentity,
    /// A join marker exists but the control store is missing.
    JoinMarkerWithoutStore,
    /// The control store holds no seed, initial or applied membership.
    ControlStoreWithoutMembership,
    /// An empty directory's first bootstrap was refused because the join
    /// file names a member that is no longer the designee, or a history
    /// incarnation the designee does not serve (ADR-0414 Amendments 1 and
    /// 2).
    JoinFileStale,
    /// Out-of-band rollback of this member's data directory or disk state was
    /// detected by the same-disk rollback counter, quarantine marker, or peer
    /// high-water marks (ADR-0387 Amendment 10).
    ControlRollbackDetected,
}

impl ControlPlaneJoinRefusal {
    /// The closed reason test fixtures report.
    #[cfg(feature = "test-fixtures")]
    pub(crate) const fn reason(self) -> &'static str {
        match self {
            Self::JoinFileUnreadable => "control_plane_join_file_unreadable",
            Self::JoinFileWithoutThisNode => "control_plane_join_file_without_this_node",
            Self::JoinWithPrimaryStore => "control_plane_join_with_primary_store",
            Self::JoinOfAnotherIdentity => "control_plane_join_of_another_identity",
            Self::JoinMarkerWithoutStore => "control_plane_join_marker_without_store",
            Self::ControlStoreWithoutMembership => "control_store_without_membership",
            Self::JoinFileStale => "control_plane_join_file_stale",
            Self::ControlRollbackDetected => "control_plane_rollback_detected",
        }
    }
}

impl fmt::Display for ControlPlaneJoinRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::JoinFileUnreadable => {
                "the control plane's join_file cannot be read as a riffdb.cluster-join/v1 document; set join_file to the file `riffdb cluster member add --join-file` or `riffdb cluster status --join-file` wrote"
            }
            Self::JoinFileWithoutThisNode => {
                "the join file records no single member with this node's endpoint and tls_identity; add the node with `riffdb cluster member add` using exactly these values and start it with the join file that wrote"
            }
            Self::JoinWithPrimaryStore => {
                "the data directory holds a primary store, which may hold writes outside the cluster; start a joining node with an empty data directory or a follower store"
            }
            Self::JoinOfAnotherIdentity => {
                "the control store or join marker belongs to another node or cluster than the join file; start this data directory with its own join file, or remove the node with `riffdb cluster member remove` and join it again with an empty data directory"
            }
            Self::JoinMarkerWithoutStore => {
                "the join marker exists but the control store is missing; this member's control state was lost: remove it with `riffdb cluster member remove` and join it again with an empty data directory"
            }
            Self::ControlStoreWithoutMembership => {
                "the control store holds no seed, initial or applied membership, which only an earlier build writes; remove the node from the cluster and join it again with an empty data directory"
            }
            Self::JoinFileStale => {
                "the join file names a member that is no longer the designated primary, or a history incarnation the cluster no longer serves; regenerate it with `riffdb cluster status --join-file`, set join_file to it and start again"
            }
            Self::ControlRollbackDetected => {
                "out-of-band rollback of this control-plane member was detected before voting, acknowledging or serving; replace this member with `riffdb cluster member replace` onto an empty data directory (this refusal cannot be overridden)"
            }
        })
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ControlPlaneDocument {
    listen: Option<String>,
    endpoint: Option<String>,
    tls_identity: Option<String>,
    member_ca: Option<String>,
    member_crl: Option<String>,
    certificate_chain: Option<String>,
    private_key: Option<String>,
    credential_file: Option<String>,
    lease_duration_ms: Option<u64>,
    max_clock_rate_error_ppm: Option<i64>,
    join_file: Option<String>,
}

impl fmt::Debug for ControlPlaneDocument {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ControlPlaneDocument([redacted])")
    }
}

fn invalid() -> ServerConfigError {
    ServerConfigError::InvalidControlPlaneConfiguration
}

fn protected(value: String) -> Result<ProtectedFilePath, ServerConfigError> {
    ProtectedFilePath::new(bounded_absolute_directory(value.into()).map_err(|_| invalid())?)
        .map_err(|_| invalid())
}

impl ControlPlaneDocument {
    pub(super) fn resolve(self) -> Result<ConfiguredControlPlane, ServerConfigError> {
        let (Some(listen), Some(endpoint)) = (self.listen, self.endpoint) else {
            return Err(ServerConfigError::ControlPlaneWithoutClusterListener);
        };
        let Some(member_ca) = self.member_ca else {
            return Err(ServerConfigError::ControlPlaneWithoutMemberCa);
        };
        let (Some(certificate_chain), Some(private_key)) =
            (self.certificate_chain, self.private_key)
        else {
            return Err(ServerConfigError::ControlPlaneWithoutMemberCertificate);
        };
        let max_clock_rate_error_ppm = match self.max_clock_rate_error_ppm {
            None => DEFAULT_MAX_CLOCK_RATE_ERROR_PPM,
            Some(ppm) => u32::try_from(ppm)
                .ok()
                .filter(|ppm| (MIN_CLOCK_RATE_ERROR_PPM..=MAX_CLOCK_RATE_ERROR_PPM).contains(ppm))
                .ok_or(ServerConfigError::ControlPlaneClockRateOutOfRange)?,
        };
        let listen: SocketAddr = listen.parse().map_err(|_| invalid())?;
        if listen.port() == 0 {
            return Err(invalid());
        }
        let endpoint = CanonicalHttpsEndpoint::parse(&endpoint).map_err(|_| invalid())?;
        let tls_identity = TlsServerIdentity::parse(&self.tls_identity.ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        let lease_ms = self.lease_duration_ms.unwrap_or(DEFAULT_LEASE_DURATION_MS);
        if !LEASE_DURATION_MS.contains(&lease_ms) {
            return Err(invalid());
        }
        let lease_duration = Duration::from_millis(lease_ms);
        // Decision 7: L is the election timeout maximum; heartbeats are at
        // most L/4 apart (here L/8); the minimum election timeout is L/2.
        let timing = ControlPlaneConfig {
            lease_duration,
            election_timeout_min: lease_duration / 2,
            heartbeat_interval: lease_duration / 8,
            max_clock_rate_error_ppm,
            ..ControlPlaneConfig::default()
        };
        timing.validate().map_err(|_| invalid())?;
        Ok(ConfiguredControlPlane {
            listen,
            endpoint,
            tls_identity,
            member_ca: protected(member_ca)?,
            member_crl: self.member_crl.map(protected).transpose()?,
            certificate_chain: protected(certificate_chain)?,
            private_key: protected(private_key)?,
            credential_file: protected(self.credential_file.ok_or_else(invalid)?)?,
            timing,
            join_file: self
                .join_file
                .map(|path| bounded_absolute_directory(path.into()).map_err(|_| invalid()))
                .transpose()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLANE: &str = r#"
listen = "0.0.0.0:7444"
endpoint = "https://node-1.example.com:7444"
tls_identity = "node-1.example.com"
member_ca = "/etc/riffdb/member-ca.pem"
certificate_chain = "/etc/riffdb/member.pem"
private_key = "/etc/riffdb/member.key"
credential_file = "/etc/riffdb/replication.token"
"#;

    fn resolve(document: &str) -> Result<ConfiguredControlPlane, ServerConfigError> {
        toml::from_str::<ControlPlaneDocument>(document)
            .map_err(|_| ServerConfigError::InvalidConfigDocument)?
            .resolve()
    }

    fn without(key: &str) -> String {
        PLANE
            .lines()
            .filter(|line| !line.starts_with(&format!("{key} =")))
            .map(|line| format!("{line}\n"))
            .collect()
    }

    // req: CPC-016, CPC-025
    #[test]
    fn a_complete_control_plane_resolves_with_decision_7_timing() {
        let plane = resolve(PLANE).unwrap();
        assert_eq!(plane.listen.port(), 7444);
        assert_eq!(plane.tls_identity.as_str(), "node-1.example.com");
        assert_eq!(plane.timing.lease_duration, Duration::from_millis(2_000));
        assert_eq!(plane.timing.max_clock_rate_error_ppm, 50_000);
        assert!(plane.timing.heartbeat_interval * 4 <= plane.timing.lease_duration);
        assert!(!format!("{plane:?}").contains("node-1"));
        assert!(plane.member_crl.is_none(), "the member CRL is optional");
        let plane = resolve(&format!(
            "{PLANE}member_crl = \"/etc/riffdb/member-ca.crl.pem\"\n"
        ))
        .unwrap();
        assert_eq!(
            plane
                .member_crl
                .as_ref()
                .map(|path| path.as_path().to_owned()),
            Some(PathBuf::from("/etc/riffdb/member-ca.crl.pem"))
        );
        assert_eq!(
            resolve(&format!("{PLANE}member_crl = \"member-ca.crl.pem\"\n")).unwrap_err(),
            ServerConfigError::InvalidControlPlaneConfiguration,
            "a relative member_crl"
        );
        for ppm in [1_000, 100_000] {
            let plane = resolve(&format!("{PLANE}max_clock_rate_error_ppm = {ppm}\n")).unwrap();
            assert_eq!(i64::from(plane.timing.max_clock_rate_error_ppm), ppm);
        }
    }

    // req: CPC-016, CPC-025
    #[test]
    fn each_missing_or_out_of_range_part_is_its_own_typed_refusal() {
        for (key, expected) in [
            (
                "listen",
                ServerConfigError::ControlPlaneWithoutClusterListener,
            ),
            (
                "endpoint",
                ServerConfigError::ControlPlaneWithoutClusterListener,
            ),
            ("member_ca", ServerConfigError::ControlPlaneWithoutMemberCa),
            (
                "certificate_chain",
                ServerConfigError::ControlPlaneWithoutMemberCertificate,
            ),
            (
                "private_key",
                ServerConfigError::ControlPlaneWithoutMemberCertificate,
            ),
            (
                "tls_identity",
                ServerConfigError::InvalidControlPlaneConfiguration,
            ),
            (
                "credential_file",
                ServerConfigError::InvalidControlPlaneConfiguration,
            ),
        ] {
            assert_eq!(resolve(&without(key)).unwrap_err(), expected, "{key}");
        }
        for ppm in [-1_i64, 0, 999, 100_001, i64::MAX] {
            assert_eq!(
                resolve(&format!("{PLANE}max_clock_rate_error_ppm = {ppm}\n")).unwrap_err(),
                ServerConfigError::ControlPlaneClockRateOutOfRange,
                "{ppm}"
            );
        }
        for (from, to) in [
            ("0.0.0.0:7444", "0.0.0.0:0"),
            ("https://node-1", "http://node-1"),
            ("\"node-1.example.com\"\n", "\"*.example.com\"\n"),
            ("/etc/riffdb/member-ca.pem", "member-ca.pem"),
        ] {
            assert_eq!(
                resolve(&PLANE.replace(from, to)).unwrap_err(),
                ServerConfigError::InvalidControlPlaneConfiguration,
                "{to}"
            );
        }
        for lease in [499, 30_001] {
            assert_eq!(
                resolve(&format!("{PLANE}lease_duration_ms = {lease}\n")).unwrap_err(),
                ServerConfigError::InvalidControlPlaneConfiguration,
            );
        }
        assert!(resolve(&format!("{PLANE}cluster_id = \"0f\"\n")).is_err());
    }
}
