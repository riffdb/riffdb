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
  - A control plane starts on a listener without a client CA, or any configuration, flag or fallback disables, relaxes or defers member binding.
  - A client certificate grants a principal, permission, role or membership, or binding reads anything but the receiver's applied membership.
  - The primary counts an acknowledgement toward quorum from a stream not bound to that voter.
  - A receiver that records no membership serves a control RPC.
---
# ADR-0393: Member Certificate Binding For The Raft Control Plane

## Context

WP-982's review found that a control RPC (vote, pre-vote, append, snapshot,
transfer, frontier report) authenticates only by a replication bearer
credential and a sender node id the caller claims. Every learner and
asynchronous follower holds such a credential, so any of them can speak as any
member: grant votes, send appends or answer frontier reports. ADR-0387
decision 3 records a TLS identity per member; no decision binds a caller to it.

Today the daemon's one gRPC listener, which serves applications and
replication, requires a client certificate from every client when
`client_ca_certificate` is set (ADR-0331, `WebPkiClientVerifier`). The CLI can
present one (ADR-0331); the follower stream client (`VerifiedReplicationPeer`),
the epoch-vote client, WP-982's control-plane client and the first-party SDKs
cannot. `issue_tls_bundle`'s only client leaf, CN `riffdb-mtls-client` with no
SAN, names no member. On 2026-11-22 the maintainer decided that members present
certificates bound to their recorded identity; this record fixes the rules.

## Decision

1. **Member certificate.** Each member holds a certificate and private key
   whose leaf chains to the client CA of every member's listener, carries the
   `id-kp-clientAuth` extended key usage, and carries a subject alternative
   name entry for the member's recorded `tls_identity`. That identity is one
   canonical DNS name (lower-case ASCII, no trailing dot, no wildcard) or one
   canonical IPv4 or IPv6 literal, the `TlsServerIdentity` form. It is already
   the server name peers verify when they connect to the member, so one name
   identifies the member in both directions. The leaf MAY also carry
   `id-kp-serverAuth` and further names, and MAY serve as the member's server
   certificate.
2. **Matching.** A leaf is valid for identity I when the handshake verified its
   chain to the client CA, with the clientAuth usage; the current time lies
   within its validity period; and one subject alternative name entry matches
   I exactly. A dNSName entry matches when it equals I, ignoring ASCII case. An
   iPAddress entry matches when its octets equal I's, which is 4 octets for
   IPv4 and 16 for IPv6; an IPv4-mapped IPv6 entry does not match an IPv4
   identity. A wildcard dNSName entry, the subject common name, and URI, email
   and other name forms never match. A wildcard would let one key speak for
   every member under a domain, which is the impersonation this record closes.
   A bounded first-party DER reader reads at most 64 names from the verified
   leaf (one with more matches nothing), since rustls-webpki 0.103 matches
   wildcards and lists no names; no dependency is added.
3. **Order of checks.** The accept path carries the verified end-entity leaf
   from the TLS session to the control handler, never a value the client
   sends. The checks run in this order, and each failure ends the request
   without work:
   (a) *confidentiality*: the request arrived on a TLS session whose client
   chain was verified, or it is refused as `UNAUTHENTICATED`;
   (b) *deadline*: the receiver applies the earlier of the caller's deadline
   and the method's bound, and refuses a request already past it as
   `DEADLINE_EXCEEDED`;
   (c) *authentication*: a valid bearer credential (NET-004) and a verified
   leaf within its validity period now, or `UNAUTHENTICATED`, with the same
   outcome whichever is missing;
   (d) *authorisation*: the administrative replication permission, or
   `AUTHORIZATION_DENIED`;
   (e) *member binding*: after WP-982's capacity, decoding, cluster and target
   checks name the sender, the leaf is valid for the sender's recorded
   identity and for no other recorded member's identity, or the request is
   refused as `NOT_MEMBER`, and WP-982's role checks follow.
   An absent certificate fails the handshake on a client-CA listener, and (c)
   refuses a request that reaches the handler without one. A mismatched leaf
   is refused as `NOT_MEMBER`. An expired leaf fails the handshake, and one
   that expires mid-connection is refused at (c) on the next request. No
   refusal names an identity or the leaf's names.
4. **Applied membership only.** Binding reads the receiver's applied membership
   on every request. A receiver that records no membership refuses every
   control RPC as `NOT_MEMBER`; WP-982's acceptance of an append by a receiver
   with no membership ends. A joining node therefore records the membership
   current at its join before it serves. WP-984's join step pulls that
   membership from the leader over a connection on which the joiner verified
   the leader's server certificate for the leader's recorded identity.
5. **Listener.** A control plane requires that its node's gRPC listener be
   direct TLS with a client CA. It also requires that the node's own member
   leaf be valid for the identity its control state records for it, or, before
   the node records one, for the identity it is configured to join with.
   Otherwise the node refuses to start, with a typed remedy and no fallback.
   The client CA's behaviour is unchanged for every other client: the listener
   requires a leaf that chains to the client CA from every client, the CLI,
   SDKs and applications included. Their leaves are bound to no identity,
   need no SAN, and grant nothing (NET-004). An application-role credential
   that presents a member's leaf is still refused at 3(d).
6. **Presentation.** The control-plane client presents the member certificate
   on every connection, and requires the target's server leaf to match the
   target's recorded identity by decision 2's rule, with serverAuth in place
   of clientAuth. A wildcard server leaf could otherwise answer votes for a
   member. The follower stream client presents the member certificate under a
   control plane. Without a control plane it presents the client certificate
   configured for its replication source, if one is configured, and nothing
   binds it (ADR-0387 decision 13). The epoch-vote client of ADR-0337 gains
   nothing: WP-983 removes it (ADR-0387 decision 12) before WP-984 adds the
   configuration it would present, and until then it runs only without a
   control plane.
7. **Data path binds.** Under a control plane, the primary serves a
   `StreamChangelog` request whose follower hold is the registration hold of a
   recorded member only when the leaf is valid for that member's identity.
   Otherwise it refuses the request with a new typed refusal,
   `REPLICATION_REFUSAL_NOT_MEMBER`. The primary counts an acknowledgement
   toward the quorum only from a stream bound to a voter. This adds to
   ADR-0387 decision 6a's epoch rule. At each acknowledgement it rechecks the
   binding against applied membership, and it closes the stream once the
   member is no longer recorded. A stream naming no member's hold (a
   read-only tail, or a non-member registration such as a backup) keeps
   today's rules, and its acknowledgements never count. The stream is bound,
   not only presented, because otherwise any holder of a replication
   credential who learned a voter's hold could acknowledge for it. The
   primary would then release, as quorum-acknowledged,
   a commit that K voters do not hold, and a failover would lose it: a
   credential silently opting out of acknowledged durability.
8. **Rotation.** Binding is to the identity, not the key or serial number, so
   renewing a leaf for the same identity changes no membership. Listener
   reload follows NET-007, and so do the member's outbound clients: a complete
   new pair is validated and published atomically for new connections, and
   old connections drain within the bound. Members renew one at a time, each
   reconnected before the next, so a majority is never lost. A CA rotates by
   adding the new CA to every member's client CA bundle and trust root (at
   most 64 certificates), reissuing leaves one member at a time, then removing
   the old CA. An identity changes only by `member replace`, never in place.
9. **Revocation.** Removing a member from the membership revokes its member
   authority on each node at the first request after that node applies the
   removal. Its control RPCs are refused as `NOT_MEMBER`, its member streams
   are closed and refused, and its acknowledgements are not counted. Binding
   reads applied membership on every request, and the removal is a committed
   Raft configuration, so this is sufficient revocation of membership. It does
   not revoke the replication credential or the leaf. The leaf alone grants
   nothing (NET-004), the credential's other uses end only when the credential
   is revoked, and no revocation list or OCSP is consulted. A later member MAY
   reuse a removed member's identity only after every leaf issued for that
   identity to the removed node has expired, or its key is destroyed.
   `cluster init`, `member add` and `member replace` refuse an identity that is
   not canonical or that another member records.
10. **Packages.** WP-982 carries the leaf to the handler and implements
    decisions 2 to 5 for every control RPC, and decision 6 for its
    control-plane client, with a member certificate held in internal settings.
    Its tests, on standalone nodes and the fixture daemon group, refuse an
    absent, expired, wildcard-only, common-name-only or other member's leaf, an
    application credential with a member's leaf, and a receiver with no
    membership. WP-984 adds the configuration (the member certificate and key
    for the control plane and the replication source, Helm values, start
    refusals, reload), follower presentation, decision 7, decision 9's identity
    checks, decision 4's join step and the handbook's issuance, rotation and
    revocation guidance. `riffdb tls issue` gains per-member issuance: a leaf
    whose only SAN is the given identity, with serverAuth and clientAuth, from
    the existing local CA and seed path, so it adds no entropy owner (ADR-0018,
    ADR-0009). The CN-only client leaf stays for non-member clients.
11. **Requirements.** No deferred obligation. Each proof is a pending
    requirement, `CPC-021` to `CPC-026`, worded in
    `docs/architecture/CONTROL-PLANE-MEMBER-AUTHENTICATION-PENDING-REQUIREMENTS.md`,
    whose text at the accepted revision is part of this record; the acceptance
    commit follows its mechanics.

## Options considered

1. **Bind the TLS leaf to the recorded identity (chosen, maintainer
   2026-11-22):** this uses the trust the listener already verifies and the
   identity ADR-0387 already records, and it adds no cryptography.
2. **Member-scoped replication credentials:** a bearer secret is copyable, and
   the capability model has no node scope. Rejected.
3. **Per-member message signatures:** a new cryptographic protocol and key
   store. Rejected.
4. **Present on the data path without binding:** this leaves acknowledgement
   forgery open (decision 7). Rejected.
5. **URI (SPIFFE) identities:** peers verify the identity as a server name,
   and NET-003 admits only DNS names and IP addresses there. Rejected.
6. **A separate member CA or administrative listener:** this would keep client
   certificates optional for applications on a control-plane node. Not
   decided here.

## Consequences

- A replication credential no longer lets a learner or asynchronous follower
  speak as another member.
- A control plane makes client certificates mandatory for every gRPC client on
  its node's listener; the CLI can present one, the first-party SDKs not yet.
- A follower, which today cannot stream from a client-CA primary, can once
  WP-984 lets it present a certificate.
- Whoever holds a key certified for an identity speaks for the member that
  records it; short leaf lifetimes bound that, as no revocation list is read.
- Deferred: SDK client identities, a separate member trust root or listener,
  in-place identity changes.

## Standing design tests

- **Interface safety:** No application surface changes, and no certificate
  grants a principal or permission. No configuration, flag or command can run
  a control plane without a client CA, accept a wildcard or common-name match,
  skip binding for a control RPC or a member's stream, or count an unbound
  acknowledgement. Removal from the membership is enforced by every node,
  without operator action.
- **Scale:** A connection reads at most 64 names once; a request compares them
  with at most `MAX_CONTROL_MEMBERS_V1` records; a stream rechecks one member.

## Checks

Each of `CPC-021` to `CPC-026` is tagged on a public-boundary test over
verified TLS: decision 10's refusal matrix, the order of checks, refusal to
start, data-path binding and acknowledgement counting, leaf and CA rotation
under writes, and revocation by removal.
