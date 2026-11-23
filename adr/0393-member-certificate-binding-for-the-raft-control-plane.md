---
adr: "0393"
title: Member Certificate Binding For The Raft Control Plane
status: proposed
tier: guarantee
date: 2026-11-22
accepted: null
acceptance: null
requires: [ADR-0387, ADR-0331, ADR-0178, ADR-0018]
amends: [ADR-0387]
supersedes: []
requirements: [REP-003, NET-003, NET-004, NET-007]
packages: [WP-982, WP-984]
# No deferred obligation: no proof exists before building. Each proof is a
# pending requirement CPC-021..CPC-026 owned by WP-982 or WP-984, worded in
# docs/architecture/CONTROL-PLANE-MEMBER-AUTHENTICATION-PENDING-REQUIREMENTS.md
# and added to SPEC.md, this record and the packages by the acceptance commit.
obligations: []
review_triggers:
  - A control RPC, or a stream whose follower hold is a member's, is served on a leaf not checked against the recorded TLS identity of the member it claims, or a wildcard entry, the subject common name or any name form other than dNSName and iPAddress binds a member.
  - The cluster listener accepts a connection without a client certificate, or verifies one against anything but the member CA, or the member CA equals, shares a key with, issued or was issued by an application client CA certificate, or an application server chain verifies against it.
  - A control RPC or a member's stream is served on the application listener once WP-984 has closed, or any configuration, flag or fallback disables, relaxes or defers member binding.
  - A client certificate grants a principal, permission, role or membership, or binding reads anything but the later of the receiver's applied and pulled membership.
  - The primary counts an acknowledgement toward quorum from a stream not bound to that voter, or a receiver that records no membership serves a control RPC.
  - The control-plane client or the join pull accepts a server leaf not valid under decision 3 for the target's recorded or operator-supplied identity, or records a pulled membership without checking its cluster id and its own record.
  - Member issuance signs other than with ring, reads entropy itself, issues a leaf with more than one SAN, without both clientAuth and serverAuth or beyond the maximum validity, or member matching adds a certificate-parsing dependency or parser.
---
# ADR-0393: Member Certificate Binding For The Raft Control Plane

## Context

WP-982's review found that a control RPC (vote, pre-vote, append, snapshot,
transfer, frontier report) authenticates only by a replication bearer
credential and a sender node id the caller claims, so any learner or
asynchronous follower can speak as any member. ADR-0387 decision 3 records a
TLS identity per member; no decision binds a caller to it.

The daemon's one gRPC listener serves applications and replication, and
requires client certificates only when `client_ca_certificate` is set
(ADR-0331). The CLI and the Rust SDK can present one, but no SDK is a member;
the follower stream, epoch-vote and control-plane clients cannot. The only
client leaf `issue_tls_bundle` issues has CN `riffdb-mtls-client` and no SAN.
Contrary to ADR-0331, which specifies `ring`, `riffdb-config` signs with a
hand-written P-256 (a `U256` type, variable-time `scalar_mul`, a hand-rolled
nonce) and reads `/dev/urandom` itself. On 2026-11-22 the maintainer ruled
that members present certificates bound to their recorded identity, on a
dedicated cluster listener with its own member CA.

## Decision

1. **Cluster listener.** A control plane serves control RPCs and member
   replication streams only on a dedicated cluster listener, direct TLS, that
   always requires a client certificate verified against the member CA, its
   own trust root for member client and server leaves. A control plane
   refuses to start, and refuses a reload, if any member CA certificate
   equals, shares a subject public key with, issued, or was issued by a
   certificate in any application listener's client CA bundle, or if any
   application listener's own server chain verifies against the member CA.
   Each member's recorded endpoint is its cluster listener. The application
   listener, its optional client CA and the SDKs are unchanged.
2. **Member certificate.** A member leaf chains to the member CA, carries
   `id-kp-clientAuth` and `id-kp-serverAuth`, and has a subject alternative
   name for the member's recorded `tls_identity`: one canonical DNS name
   (lower-case ASCII, no trailing dot, no wildcard) or IP literal, the
   `TlsServerIdentity` form. It is also the cluster listener's server
   certificate. The identity is a name to verify, not to resolve; it need not
   equal the recorded endpoint's host, and a replacement node takes a fresh
   identity. A member leaf's validity period is at most 90 days (a value for
   the maintainer to confirm: the common public-CA lifetime, long enough for
   rolling manual renewal, and the wait before an identity is reused).
3. **Matching.** A leaf is valid for identity I when the handshake verified its
   chain to the member CA with the required usage, the current time lies in
   its validity period, and rustls-webpki 0.103's
   `verify_is_valid_for_subject_name` accepts I. That function compares a DNS
   identity only with dNSName entries and an IP identity only with iPAddress
   entries (4 or 16 octets), never the common name. For a DNS identity one
   entry of `Cert::valid_dns_names()` (at most 64 read; a leaf with more
   matches nothing) must also equal I ignoring ASCII case and not be a
   wildcard, with no other normalisation. A leaf is valid for another member
   when `verify_is_valid_for_subject_name` accepts that member's identity. No
   parser or dependency is added.
4. **Order of checks.** The accept path carries the verified end-entity leaf
   from the TLS session to the handler, never a value the client sends. Checks
   run in order, each failure ending the request without work:
   (a) *confidentiality*: a TLS session whose client chain was verified, or
   `UNAUTHENTICATED`; (b) *deadline*: the earlier of the caller's deadline and
   the method's bound (the bound alone if none is sent), and a request past it
   is refused as `DEADLINE_EXCEEDED`; (c) *authentication*: a valid bearer
   credential (NET-004) and a leaf in its validity period now, or
   `UNAUTHENTICATED` whichever is missing; (d) *authorisation*: the
   administrative replication permission, or `AUTHORIZATION_DENIED`;
   (e) *member binding*: once WP-982's capacity, decoding, cluster and target
   checks name the sender, the leaf is valid for the sender's identity and for
   no other member's, or `NOT_MEMBER`; WP-982's role checks follow. The
   listener fails the handshake without a leaf or with an expired one. No
   refusal names an identity or the leaf's names.
5. **Membership read and join pull.** Binding reads, on every request, the
   later by log id of the receiver's applied membership and its durable
   pulled membership, never an older one. A node whose applied or durably
   recorded membership is empty refuses every control RPC as `NOT_MEMBER`
   and pulls, even if its log holds entries; the leader's normal Raft
   truncation then reconciles its uncommitted ones. It sends `MembershipPull`,
   a control RPC only the leader answers, to an endpoint and TLS identity it
   is given with a cluster id at join (the output of `member add`), verifying
   the server leaf by decision 3 for that identity. It accepts the membership
   only if it carries that cluster id, records the leader and the node itself
   exactly as configured, has only https endpoints, and does not make the
   leader's leaf valid for any other member it records; otherwise it refuses
   with a typed outcome and serves nothing. It writes the accepted membership
   to its control store as `ControlPulledMembershipV1` before it serves. This
   is ADR-0387 annex 4.5's join step. `cluster init` commits its own
   single-voter entries and pulls nothing. A node whose applied or durably
   recorded membership is non-empty never pulls, and refuses control RPCs as
   retryable `UNAVAILABLE` until its store is loaded.
6. **Presentation.** The control-plane client presents the member leaf and
   requires the target's server leaf to be valid by decision 3 for the
   target's recorded identity and for no other member's. A member follower
   streams from the primary's cluster listener presenting its member leaf.
   Without a control plane a follower streams unbound from the application
   listener, presenting a configured client certificate if any (ADR-0387
   decision 13). WP-983 removes the epoch-vote client (decision 12).
7. **Learners.** Under ADR-0387 decision 8, `member add` records a node as a
   learner before it catches up. From the moment the receiver applies the
   membership entry that records it, its bootstrap stream is a member stream
   on the cluster listener, bound by decision 8. Nothing catches up before.
8. **Data path binds.** The frontier report is a control RPC and member streams
   use the cluster listener, so both run under decision 4. The primary serves
   a `StreamChangelog` request whose follower hold is a member's registration
   hold only on the cluster listener with a leaf valid for that member, and
   otherwise refuses it as `REPLICATION_REFUSAL_NOT_MEMBER`. It counts an
   acknowledgement toward the quorum only from a stream bound to a member that
   the configuration being counted records as a voter, besides ADR-0387
   decision 6a's epoch rule. At each acknowledgement it rechecks that the leaf
   is still in its validity period and still bound under applied membership,
   and closes the stream when either fails. Non-member read-only streams
   (backup, export, tails) stay on the application listener under today's
   rules; their acknowledgements never count. Unbound, a credential holder
   knowing a voter's hold could forge quorum acknowledgements.
9. **Rotation.** Binding is to the identity, so renewing a leaf for the same
   identity changes no membership. The cluster listener and outbound member
   clients reload under NET-007: a complete new pair is validated (the node's
   own leaf must verify against the new member CA bundle and be valid for its
   identity, or the reload is refused and the last snapshot kept) and
   published atomically for new connections; old ones drain within the bound.
   Members renew one at a time. The member CA rotates by adding the new CA to
   every bundle (at most 64), reissuing leaves one member at a time, then
   removing the old CA. An identity changes only by `member replace`.
10. **Revocation.** Removing a member revokes its member authority on each node
    from the first request after that node applies the removal: control RPCs
    refused, member streams closed, acknowledgements uncounted. This revokes
    membership, not keys: a compromised key is revoked only by `member
    replace` under a new identity or by rotating the member CA, and renewing
    a leaf does not revoke the old one. No revocation list is read; the leaf
    alone grants nothing (NET-004). Each removal adds a
    `ControlRetiredIdentityV1` (identity, removal time) to the membership
    record, kept 90 days, at most 1024. A removal is refused only when 1024
    are held within the window; the typed remedy is to rotate the member CA,
    which clears the list safely, as no old leaf then verifies. `cluster
    init`, `member add` and `member replace` refuse an identity that is not
    canonical, that another member records, or that a retired entry holds.
11. **Issuance.** Member and application issuance in `riffdb-config` sign with
    `ring` 0.17.14 (`ECDSA_P256_SHA256_ASN1_SIGNING`), as ADR-0331 specifies;
    the hand-written P-256 is removed. ring's signing accepts only its own
    `SystemRandom`, so keys, nonces and serials come from one the caller
    passes in. ring draws from the OS through its own reviewed dependency
    inside NET-005's TLS closure; `riffdb-config` no longer reads entropy
    itself and gains no `getrandom` edge, so ADR-0018's owner set is
    unchanged. A member leaf has
    exactly one SAN and both usages; issuance caps it at the maximum validity,
    and a node refuses to load its own leaf with a longer period, read with
    `riffdb-config`'s existing validity reader.
12. **Packages.** WP-982 builds the cluster listener (internal or test
    settings only) and decisions 1 to 6 for control RPCs, with the pull, the
    empty-node refusal and `ControlPulledMembershipV1` in the control-store
    codec (a widening commit adds `riffdb-storage-api` and
    `riffdb-storage-redb`), and decision 11 from a RED public-boundary test
    that fails on the hand-written signer. Its tests mint certificates at run
    time, so no key is committed, and refuse an absent, expired,
    wildcard-only, common-name-only, other member's or foreign-CA leaf, an
    application credential with a member's leaf, and an empty receiver.
    WP-984 adds the public `[server.replication.control_plane]`
    configuration, decision 1's CA-separation start and reload refusals,
    NET-007 reload, `riffdb tls issue` member commands, decisions 7, 8 and 10
    with `ControlRetiredIdentityV1` in the codec (it owns `member add` and
    `replace`), Helm values with a Service for the cluster port and a
    NetworkPolicy limiting it to members, and the handbook guidance. Both
    records are versioned with fixtures and accepted here as additions to
    ADR-0387 decision 3's closed set, before any durable write outside tests.
13. **Requirements.** No deferred obligation. Each proof is a pending
    requirement, `CPC-021` to `CPC-026`, worded in
    `docs/architecture/CONTROL-PLANE-MEMBER-AUTHENTICATION-PENDING-REQUIREMENTS.md`,
    whose text at the accepted revision is part of this record; the acceptance
    commit follows its mechanics.

## Options considered

1. **Bind member leaves on a dedicated listener with a member CA (chosen,
   maintainer 2026-11-22):** uses the identity ADR-0387 records, adds no new
   cryptographic primitive, and leaves applications untouched.
2. **Shared listener and client CA:** forces certificates on applications,
   and an application leaf naming a member would speak for it. Rejected.
3. **Member-scoped credentials:** a bearer secret is copyable. Rejected.
4. **Presenting without binding:** leaves forgery open (decision 8). Rejected.
5. **URI (SPIFFE) identities:** NET-003 admits only DNS and IP. Rejected.

## Consequences

- A replication credential no longer lets a learner or asynchronous follower
  speak as another member, and application clients need no certificate.
- A control-plane node opens a second port; operators run a member CA, renew
  leaves within 90 days, and wait 90 days to reuse a removed identity.
- Deferred: in-place identity changes.

## Standing design tests

- **Interface safety:** No application surface changes; no certificate grants
  a principal or permission. Nothing can open the cluster listener without
  client certificates, trust an application CA there, accept a wildcard or
  common-name match, skip binding for a control RPC or member stream, or
  count an unbound acknowledgement. Removal is enforced by every node.
- **Scale:** A connection reads at most 64 names; a request compares them with
  at most `MAX_CONTROL_MEMBERS_V1` records; at most 1024 retired identities.

## Checks

Each of `CPC-021` to `CPC-026` is tagged on a public-boundary test over
verified TLS, covering decisions 3 to 12.
