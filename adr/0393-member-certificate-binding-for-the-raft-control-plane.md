---
adr: "0393"
title: Member Certificate Binding For The Raft Control Plane
status: proposed
tier: guarantee
date: 2026-11-22
accepted: null
acceptance: null
requires: [ADR-0387, ADR-0331, ADR-0178, ADR-0018]
amends: [ADR-0387, ADR-0331]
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
  - The retired-identity list is cleared or pruned other than inside a leader-appended membership entry, or the reset is committed before every member reports, after the command, a member CA bundle disjoint from every retired entry's and the overflow set's fingerprints.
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
   replication streams only on a dedicated cluster listener, direct TLS,
   requiring a client certificate verified against the member CA, its own
   trust root for member client and server leaves. A control plane refuses to
   start, and refuses a reload, if any member CA certificate equals, shares a
   subject public key with, issued, or was issued by a certificate in any
   application listener's client CA bundle, or if any application listener's
   server chain verifies against the member CA. A member's recorded endpoint
   is its cluster listener. Application listeners and SDKs are unchanged.
2. **Member certificate.** A member leaf chains to the member CA, carries
   `id-kp-clientAuth` and `id-kp-serverAuth`, and has a subject alternative
   name for the member's recorded `tls_identity`: one canonical DNS name
   (lower-case ASCII, no trailing dot, no wildcard) or IP literal, the
   `TlsServerIdentity` form. It is also the cluster listener's server
   certificate. The identity is a name to verify, not to resolve; it need not
   equal the recorded endpoint's host, and a replacement node takes a fresh
   identity. A member leaf's validity period is at most 90 days.
3. **Matching.** A leaf is valid for identity I when the handshake verified its
   chain to the member CA with the required usage, the current time lies in
   its validity period and that period is at most the maximum of decision 2,
   and rustls-webpki 0.103's `verify_is_valid_for_subject_name` accepts I.
   That function compares a DNS identity only with dNSName entries and an IP
   identity only with iPAddress entries (4 or 16 octets), never the common
   name. For a DNS identity one entry of `Cert::valid_dns_names()` (at most 64
   read; a leaf with more matches nothing) must also equal I ignoring ASCII
   case and not be a wildcard, with no other normalisation. A leaf is valid
   for another member when `verify_is_valid_for_subject_name` accepts that
   member's identity (a wildcard counts). No parser or dependency is added.
4. **Order of checks.** The verified end-entity leaf comes from the TLS
   session, never from the client. Each failure ends the request unworked:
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
5. **Membership read and join pull.** Binding reads, per request, the later
   by log id of the applied membership and the `ControlPulledMembershipV1`,
   never an older one. A node with neither refuses every control RPC as
   `NOT_MEMBER` and pulls, even if its log holds entries (the leader's Raft
   truncation reconciles them): it sends `MembershipPull` to an endpoint and
   TLS identity given with a cluster id at join (the output of `member add`),
   verifying the server leaf by decision 3. The leader answers with its
   applied membership and its log id once that membership records the caller;
   any other member answers only with a typed redirect naming the leader's
   recorded endpoint and identity, verified the same way. The node accepts
   the membership only if it carries that cluster id, records the leader and
   the node exactly as configured, has only https endpoints, and does not
   make the leader's leaf valid for any other member it records; otherwise it
   refuses with a typed outcome and serves nothing. It stores the membership
   and log id as `ControlPulledMembershipV1` before serving (ADR-0387 annex
   4.5's join step). `cluster init` commits its own single-voter entries and
   pulls nothing. A node with either never pulls, and refuses control RPCs as
   retryable `UNAVAILABLE` until its store is loaded.
6. **Presentation.** The control-plane client presents the member leaf and
   requires the target's server leaf to be valid by decision 3 for the
   target's recorded identity and for no other member's. A member follower
   streams from the primary's cluster listener presenting its member leaf.
   Without a control plane a follower streams unbound from the application
   listener, presenting a configured client certificate if any (ADR-0387
   decision 13). WP-983 removes the epoch-vote client (ADR-0387 decision 12).
7. **Learners.** `member add` records a node as a learner before it catches up
   (ADR-0387 decision 8); once the receiver applies that entry, its bootstrap
   stream is a member stream bound by decision 8. Nothing catches up before.
8. **Data path binds.** The frontier report is a control RPC and member streams
   use the cluster listener, so both run under decision 4. The primary serves
   a `StreamChangelog` request whose follower hold is a member's registration
   hold only there with a leaf valid for that member, else refuses it as
   `REPLICATION_REFUSAL_NOT_MEMBER`. Besides ADR-0387 decision 6a's epoch
   rule, it counts an acknowledgement only from a stream bound to a member the
   counted configuration records as a voter, rechecks at each one that the
   leaf is in its validity period and still bound under applied membership,
   and closes the stream when either fails. Non-member read-only streams
   (backup, export, tails) stay on the application listener, never counted.
   Unbound, a holder of a voter's hold could forge quorum acknowledgements.
9. **Rotation.** Renewing a leaf for the same identity changes no membership.
   The cluster listener and outbound member clients reload under NET-007; a
   reload whose new member CA bundle does not verify the node's own leaf for
   its identity is refused and the last snapshot kept. Members renew one at a
   time. The member CA rotates by adding the new CA to every bundle (at most
   64), reissuing leaves one member at a time, then removing the old CA. An
   identity changes only by `member replace`.
10. **Revocation.** Removing a member revokes its member authority on each node
    from the first request after that node applies the removal. A compromised
    key is revoked only by `member replace` under a new identity or by
    rotating the member CA; renewal revokes no old leaf, no revocation list
    is read, and a leaf alone grants nothing (NET-004). Each removal adds a
    `ControlRetiredIdentityV1` (identity, removal time) to the membership
    record, kept 90 days plus one day for clock skew, at most 1024. Expiry is
    judged only by the leader's clock when it validates a command; entries are
    dropped only inside a later membership entry the leader appends, never on
    apply by a local clock. `cluster init`, `member add` and `member replace`
    refuse an identity that is not canonical, that another member records, or
    that a retired entry holds. Each frontier report carries the SHA-256
    fingerprints of its node's member CA bundle, and each
    `ControlRetiredIdentityV1` also records the union of the fingerprints in
    every member's latest report at its removal. A removal is never refused:
    when 1024 entries are held, the leader adds that union to an overflow set
    instead of an entry, and refuses every `member add` and `member replace`
    with a typed remedy naming `cluster retired-identities reset`. That
    audited command, run once the member CA is rotated on every member, clears
    the entries and the overflow set; the leader commits it only when every
    member of its applied membership, voter or learner, has reported after the
    command was received a bundle sharing no certificate with any entry's
    recorded fingerprints or the overflow set, so no retired leaf still
    verifies.
11. **Issuance.** All issuance in `riffdb-config` signs with `ring` 0.17.14
    (`ECDSA_P256_SHA256_ASN1_SIGNING`), as ADR-0331 specifies; the
    hand-written P-256 is removed. ring signs only with its own
    `SystemRandom`, which the caller passes in for keys, nonces and serials;
    it draws from the OS through ring's reviewed dependency inside NET-005's
    TLS closure, so `riffdb-config` reads no entropy, gains no `getrandom`
    edge, and ADR-0018's owner set is unchanged. This amends ADR-0331:
    issuance is no longer deterministic and the `*_from_seed` functions are
    removed. A member leaf has one SAN and both usages, capped at 90 days;
    a node refuses its own longer-lived leaf, read by the existing reader.
12. **Packages.** WP-982 builds the cluster listener (internal or test
    settings only) and decisions 1 to 6 for control RPCs, with the pull, the
    empty-node refusal and `ControlPulledMembershipV1` (widening to
    `riffdb-storage-api` and `riffdb-storage-redb`), and decision 11
    (widening to `riffdb-cli` and its adapter generator), with a fixture
    proving keys from the removed encoder still load and renew and a check
    that `riffdb-config` has no P-256 arithmetic. Tests mint certificates at
    run time; no key is committed.
    WP-984 adds the public `[server.replication.control_plane]`
    configuration, decision 1's CA-separation start and reload refusals,
    NET-007 reload, `riffdb tls issue` member commands, decisions 7, 8 and 10
    with `ControlRetiredIdentityV1`, the overflow set, bundle fingerprints in
    the frontier report and the reset command (it owns the member commands);
    learners answer the same frontier report RPC, never ranked for
    designation, as one bounded, already-bound message needs no second
    schema. Also Helm values with a Service for the cluster port and a
    NetworkPolicy limiting it to members, and the handbook guidance. Both
    records, versioned with fixtures, are accepted here before any durable
    write outside tests: `ControlRetiredIdentityV1` extends ADR-0387 decision
    3's membership entry; `ControlPulledMembershipV1` is a local control-store
    record under ADR-0387 decision 11, never in the Raft log.
13. **Requirements.** No deferred obligation: the proofs are pending
    `CPC-021` to `CPC-026` in the annex
    `docs/architecture/CONTROL-PLANE-MEMBER-AUTHENTICATION-PENDING-REQUIREMENTS.md`,
    part of this record at its accepted revision, with its acceptance steps.

## Options considered

1. **Bind member leaves on a dedicated listener with a member CA (chosen,
   maintainer 2026-11-22):** uses the identity ADR-0387 records, adds no new
   cryptographic primitive, and leaves applications untouched.
2. **Shared listener and client CA:** forces certificates on applications,
   and an application leaf naming a member would speak for it. Rejected.
3. **Member-scoped credentials:** a bearer secret is copyable. Rejected.
4. **Presenting without binding:** leaves forgery open (decision 8). Rejected.

## Consequences

- A learner or follower's credential no longer speaks as another member.
- A control-plane node opens a second port; operators run a member CA, renew
  leaves within 90 days, and wait 91 days to reuse a removed identity.
- Deferred: in-place identity changes.

## Standing design tests

- **Interface safety:** No application surface changes; no certificate grants
  a principal or permission. Nothing can open the cluster listener without
  client certificates, trust an application CA there, match a wildcard or
  common name, skip binding, or count an unbound acknowledgement.
- **Scale:** A connection reads at most 64 names; a request compares them with
  at most `MAX_CONTROL_MEMBERS_V1` records; at most 1024 retired identities.

## Checks

`CPC-021` to `CPC-026`, each tagged on a public-boundary test.
