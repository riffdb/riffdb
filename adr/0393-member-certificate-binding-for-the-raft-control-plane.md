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
  - The cluster listener accepts a connection without a client certificate, or verifies one against anything but the member CA, or the member CA shares a certificate with an application client CA.
  - A control RPC or a member's stream is served on the application listener once the cluster listener exists, or any configuration, flag or fallback disables, relaxes or defers member binding.
  - A client certificate grants a principal, permission, role or membership, or binding reads anything but the receiver's applied membership.
  - The primary counts an acknowledgement toward quorum from a stream not bound to that voter, or a receiver that records no membership serves a control RPC.
---
# ADR-0393: Member Certificate Binding For The Raft Control Plane

## Context

WP-982's review found that a control RPC (vote, pre-vote, append, snapshot,
transfer, frontier report) authenticates only by a replication bearer
credential and a sender node id the caller claims. Every learner and
asynchronous follower holds such a credential, so any of them can speak as any
member. ADR-0387 decision 3 records a TLS identity per member; no decision
binds a caller to it.

The daemon's one gRPC listener serves applications and replication, and
requires a client certificate from every client only when
`client_ca_certificate` is set (ADR-0331). The CLI can present one; the
follower stream client, the epoch-vote client, WP-982's control-plane client
and the first-party SDKs cannot. `issue_tls_bundle`'s only client leaf, CN
`riffdb-mtls-client` with no SAN, names no member. On 2026-11-22 the maintainer
ruled that members present certificates bound to their recorded identity, on a
dedicated cluster listener with its own member CA.

## Decision

1. **Cluster listener.** A control plane serves control RPCs and member
   replication streams only on a dedicated cluster listener, direct TLS, that
   always requires a client certificate verified against the member CA. The
   member CA is its own trust root: it verifies member client and server
   leaves, and a control plane refuses to start if it shares a certificate
   with any application listener's client CA. Each member's recorded endpoint
   is its cluster listener. The application listener, its optional
   `client_ca_certificate` and the SDKs are unchanged, and serve no control
   RPC and no member's stream once a cluster listener exists.
2. **Member certificate.** Each member's leaf chains to the member CA, carries
   `id-kp-clientAuth` and `id-kp-serverAuth`, and carries a subject alternative
   name for the member's recorded `tls_identity`: one canonical DNS name
   (lower-case ASCII, no trailing dot, no wildcard) or IP literal, the
   `TlsServerIdentity` form. The same leaf is the cluster listener's server
   certificate, so one name identifies the member in both directions.
3. **Matching.** A leaf is valid for identity I when the handshake verified its
   chain to the member CA with the required usage, the current time lies
   within its validity period, and one subject alternative name entry matches
   I exactly: a dNSName equal to I ignoring ASCII case, or an iPAddress whose
   4 (IPv4) or 16 (IPv6) octets equal I's; an IPv4-mapped IPv6 entry does not
   match an IPv4 identity. A wildcard dNSName, the subject common name and
   other name forms never match; a wildcard would let one key speak for every
   member under a domain. A bounded first-party DER reader reads at most 64
   names from the verified leaf (one with more matches nothing), since
   rustls-webpki 0.103 matches wildcards and lists no names; no dependency is
   added.
4. **Order of checks.** The accept path carries the verified end-entity leaf
   from the TLS session to the handler, never a value the client sends. Checks
   run in order, and each failure ends the request without work:
   (a) *confidentiality*: a TLS session whose client chain was verified, or
   `UNAUTHENTICATED`; (b) *deadline*: the earlier of the caller's deadline and
   the method's bound, and a request already past it is refused as
   `DEADLINE_EXCEEDED` (a request without a deadline takes the method's
   bound); (c) *authentication*: a valid bearer credential (NET-004) and a
   leaf within its validity period now, or `UNAUTHENTICATED` whichever is
   missing; (d) *authorisation*: the administrative replication permission,
   or `AUTHORIZATION_DENIED`; (e) *member binding*: after WP-982's capacity,
   decoding, cluster and target checks name the sender, the leaf is valid for
   the sender's recorded identity and for no other member's, or `NOT_MEMBER`;
   WP-982's role checks follow. The cluster listener fails the handshake
   without a leaf or with an expired one; a leaf that expires mid-connection
   is refused at (c). No refusal names an identity or the leaf's names.
5. **Applied membership only.** Binding reads the receiver's applied membership
   on every request. A receiver with no recorded membership refuses every
   control RPC as `NOT_MEMBER`, ending WP-982's acceptance of such appends,
   until it has recorded the membership current at its join. It pulls that
   membership from the leader by a control RPC over the cluster listener,
   verifying the leader's server leaf exactly by decision 3, and serves only
   after recording it.
6. **Presentation.** The control-plane client presents the member leaf and
   requires the target's server leaf to match the target's recorded identity
   by decision 3, with serverAuth in place of clientAuth, so a wildcard leaf
   cannot answer votes for a member. A member follower streams from the
   primary's cluster listener presenting its member leaf. Without a control
   plane a follower streams from the application listener as today,
   presenting the client certificate configured for its replication source,
   if any, and nothing binds it (ADR-0387 decision 13). The epoch-vote client
   gains nothing: WP-983 removes it (ADR-0387 decision 12) before WP-984 adds
   any configuration it could present.
7. **Learners being staged.** Under ADR-0387 decision 8's learner-first order,
   `member add` records a node as a learner, with its identity and endpoint,
   before it catches up. From that moment its bootstrap stream is a member
   stream on the cluster listener, bound by decision 8, and it may pull the
   membership and receive control RPCs. Nothing catches up before it is
   recorded, and a node not yet recorded has no member access.
8. **Data path binds.** The frontier report is a control RPC, and member
   streams use the cluster listener, so both run under decision 4. The primary
   serves a `StreamChangelog` request whose follower hold is a member's
   registration hold only when the leaf is valid for that member's identity,
   and only on the cluster listener; elsewhere, or with another leaf, it
   refuses it with a new typed refusal, `REPLICATION_REFUSAL_NOT_MEMBER`. It
   counts an acknowledgement toward the quorum only from a stream bound to a
   voter, in addition to ADR-0387 decision 6a's epoch rule, rechecks the
   binding against applied membership at each acknowledgement, and closes the
   stream once the member is no longer recorded. Non-member read-only streams
   (backup, export, tails) stay on the application listener under today's
   rules, and their acknowledgements never count. Presenting without binding
   would let a holder of a replication credential who learned a voter's hold
   acknowledge for it, so the primary would release, as quorum-acknowledged, a
   commit K voters do not hold, lost at failover: a credential silently opting
   out of acknowledged durability.
9. **Rotation.** Binding is to the identity, not the key or serial number, so
   renewing a leaf for the same identity changes no membership. The cluster
   listener and outbound member clients reload under NET-007: a complete new
   pair is validated and published atomically for new connections, and old
   connections drain within the bound. Members renew one at a time, each
   reconnected before the next, so a majority is never lost. The member CA
   rotates by adding the new CA to every member's bundle (at most 64
   certificates), reissuing leaves one member at a time, then removing the old
   CA. An identity changes only by `member replace`, never in place.
10. **Revocation.** Removing a member revokes its member authority on each node
    at the first request after that node applies the removal: control RPCs are
    refused as `NOT_MEMBER`, member streams closed and refused, and
    acknowledgements uncounted. Binding reads applied membership and the
    removal is a committed Raft configuration, so this suffices for membership.
    It does not revoke the credential or the leaf, which alone grants nothing
    (NET-004); no revocation list or OCSP is read. Since only the member CA
    issues member leaves, a later member MAY reuse a removed member's identity
    once every leaf issued for it to the removed node has expired or its key
    is destroyed. `cluster init`, `member add` and `member replace` refuse an
    identity that is not canonical or that another member records.
11. **Packages.** No package hosts control RPCs on the application listener,
    even temporarily.
    - WP-982 builds the cluster listener, configured only through internal or
      test settings, and decisions 1 to 6 on it, including decision 5's
      membership pull and the empty-node refusal. In `riffdb-config` it adds
      member issuance: a member CA kept apart from the application CA, and
      member leaves whose only SAN is the given identity, with clientAuth and
      serverAuth, from the existing seed path, so it adds no entropy owner
      (ADR-0018, ADR-0009). Its tests mint member certificates at run time, so
      no private key is committed. They refuse an absent, expired,
      wildcard-only, common-name-only or other member's leaf, a leaf from
      another CA, an application credential with a member's leaf, and a
      receiver with no membership.
    - WP-984 adds the public `[server.replication.control_plane]`
      configuration (listen address, member leaf and key, member CA, bounds,
      the start refusals of decision 1), NET-007 reload, the `riffdb tls
      issue` member commands, decisions 7 and 8, and decision 10's identity
      checks. It also adds Helm values, a Service exposing the cluster port and
      a NetworkPolicy limiting it to members, and the handbook's issuance,
      rotation and revocation guidance.
12. **Requirements.** No deferred obligation. Each proof is a pending
    requirement, `CPC-021` to `CPC-026`, worded in
    `docs/architecture/CONTROL-PLANE-MEMBER-AUTHENTICATION-PENDING-REQUIREMENTS.md`,
    whose text at the accepted revision is part of this record; the acceptance
    commit follows its mechanics.

## Options considered

1. **Bind member leaves on a dedicated listener with a member CA (chosen,
   maintainer 2026-11-22):** uses the identity ADR-0387 records, adds no
   cryptography, and leaves applications untouched.
2. **Bind on the shared listener and client CA:** forces client certificates
   on every application client, and any leaf from the application CA naming a
   member's identity would speak for it. Rejected.
3. **Member-scoped replication credentials:** a bearer secret is copyable, and
   the capability model has no node scope. Rejected.
4. **Per-member message signatures:** new cryptography. Rejected.
5. **Present on the data path without binding:** leaves acknowledgement
   forgery open (decision 8). Rejected.
6. **URI (SPIFFE) identities:** peers verify the identity as a server name,
   which NET-003 limits to DNS names and IP addresses. Rejected.

## Consequences

- A replication credential no longer lets a learner or asynchronous follower
  speak as another member, and application clients need no certificate.
- A control-plane node opens a second port; operators run a member CA.
- Whoever holds a member-CA leaf for an identity speaks for the member that
  records it; short leaf lifetimes bound that, as no revocation list is read.
- Deferred: in-place identity changes.

## Standing design tests

- **Interface safety:** No application surface changes; no certificate grants
  a principal or permission. No configuration, flag or command can open the
  cluster listener without client certificates, trust an application CA
  there, accept a wildcard or common-name match, skip binding for a control
  RPC or a member's stream, or count an unbound acknowledgement. Removal from
  the membership is enforced by every node without operator action.
- **Scale:** A connection reads at most 64 names once; a request compares them
  with at most `MAX_CONTROL_MEMBERS_V1` records; a stream rechecks one member.

## Checks

Each of `CPC-021` to `CPC-026` is tagged on a public-boundary test over
verified TLS: decision 11's refusal matrix, the order of checks, refusal to
start, data-path binding and acknowledgement counting, leaf and CA rotation
under writes, and revocation by removal.
