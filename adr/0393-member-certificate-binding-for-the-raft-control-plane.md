---
adr: "0393"
title: Member Certificate Binding For The Raft Control Plane
status: accepted
tier: guarantee
date: 2026-11-22
accepted: 2026-11-23
acceptance: 'maintainer, in session, 2026-11-23: exact text and annex accepted as they stand at 375786247; Amendment 1 accepted in session, 2026-12-02, exact text as it stands at e6ef17720'
requires: [ADR-0387, ADR-0331, ADR-0178, ADR-0018]
amends:
  - ADR-0387 and ADR-0331, by the decisions above.
  - ADR-0387 decisions 6c and 7 and annex 4.2's hand-over; decision 4 here; ADR-0414 Amendment 1 decision 5, for member-to-member control RPCs; and SPEC NET-004 and CPC-022, and new CPC-031 (Amendment 1 decisions 2, 3, 6 and 9).
supersedes: []
requirements: [REP-003, NET-003, NET-004, NET-007, CPC-021, CPC-022, CPC-023, CPC-024, CPC-025, CPC-026]
packages: [WP-982, WP-984]
# No deferred obligation: no proof exists before building. Each proof is a
# pending requirement CPC-021..CPC-026 owned by WP-982 or WP-984, worded in
# docs/architecture/CONTROL-PLANE-MEMBER-AUTHENTICATION-PENDING-REQUIREMENTS.md
# and added to SPEC.md, this record and the packages by the acceptance commit.
# Amendment 1's planned proof is registered at acceptance as pending
# requirement CPC-031, owned by WP-984 and worded in its decision 9, until its
# tests land (Amendment 1 decision 10):
# a_member_keeps_answering_peers_while_its_generation_is_offline,
# a_switchover_moves_the_term_once,
# a_rebuilding_member_swaps_in_without_a_term_change,
# a_member_without_a_serving_generation_never_leads,
# a_removed_revoked_foreign_or_expired_peer_is_refused_while_the_generation_is_offline.
obligations: []
review_triggers:
  - A control RPC, or a stream whose follower hold is a member's, is served on a leaf not checked against the recorded TLS identity of the member it claims, or a wildcard entry, the subject common name or any name form other than dNSName and iPAddress binds a member.
  - The cluster listener accepts a connection without a client certificate, or verifies one against anything but the member CA, or the member CA equals, shares a key with, issued or was issued by an application client CA certificate, or an application server chain verifies against it.
  - A control RPC or a member's stream is served on the application listener once WP-984 has closed, or any configuration, flag or fallback disables, relaxes or defers member binding.
  - A client certificate grants a principal, permission, role or membership, or a node with no applied membership serves anything but an append or snapshot from a voter of its initial membership.
  - The control-plane client accepts a server leaf not valid under decision 3 for the target's recorded identity, or the primary counts an acknowledgement toward quorum from a stream not bound to that voter.
  - Member issuance signs other than with ring, reads entropy itself, issues a leaf with more than one SAN, without both clientAuth and serverAuth or beyond 90 days, or member matching adds a certificate-parsing dependency or parser.
  - A `member replace` accepts the replaced member's identity, or a `member add` an identity another member records.
  - Under Amendment 1, a control RPC is admitted through a data generation's lifecycle or reads a bearer credential or the capability store, a leaf authorises anything but a member-to-member control RPC, any other surface skips NET-004's credential check, or a node without a serving generation starts an election, accepts a leadership transfer, or runs with `enable_leader_restore` on.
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
the follower stream and control-plane clients cannot. The only client leaf
`issue_tls_bundle` issues has CN `riffdb-mtls-client` and no SAN. Contrary to
ADR-0331, which specifies `ring`, `riffdb-config` signs with a hand-written
P-256 (a `U256` type, variable-time `scalar_mul`, a hand-rolled nonce) and
reads `/dev/urandom` itself.

On 2026-11-22 and 2026-11-23 the maintainer ruled that members present
certificates bound to their recorded identity on a dedicated listener with
its own CA, and that this record implements standard practice rather than
new mechanism. The reference is etcd's peer TLS: a separate peer port and
peer CA, mandatory peer client certificates, peer name verification, `member
add` followed by starting the joiner with the initial cluster list,
short-lived certificates and an optional CRL.

## Decision

1. **Cluster listener.** A control plane serves control RPCs and member
   replication streams only on a dedicated cluster listener, direct TLS,
   that always requires a client certificate verified against the member CA.
   The member CA is the only trust root for member client and server leaves.
   A control plane refuses to start, and refuses a reload, if any member CA
   certificate equals, shares a subject public key with, issued, or was issued
   by a certificate in any application listener's client CA bundle, or if any
   application listener's server chain verifies against the member CA. A
   member's recorded endpoint is its cluster listener. Application listeners
   and the SDKs are unchanged.
2. **Member certificate.** A member leaf chains to the member CA, carries
   `id-kp-clientAuth` and `id-kp-serverAuth`, and has a subject alternative
   name for the member's recorded `tls_identity`: one canonical DNS name
   (lower-case ASCII, no trailing dot, no wildcard) or IP literal, the
   `TlsServerIdentity` form. The same leaf is the cluster listener's server
   certificate. The identity is a name to verify, not to resolve; it need not
   equal the endpoint's host. A member leaf's validity period is at most 90
   days, so a leaf that is never revoked still expires soon.
3. **Matching.** A leaf is valid for identity I when the handshake verified its
   chain to the member CA with the required usage, the current time lies in
   its validity period and that period is at most 90 days, and rustls-webpki
   0.103's `verify_is_valid_for_subject_name` accepts I. That function compares
   a DNS identity only with dNSName entries and an IP identity only with
   iPAddress entries (4 or 16 octets), never the common name. For a DNS
   identity one entry of `Cert::valid_dns_names()` (at most 64 read; a leaf
   with more matches nothing) must also equal I ignoring ASCII case and not be
   a wildcard. A leaf is valid for another member when
   `verify_is_valid_for_subject_name` accepts that member's identity (a
   wildcard counts). No parser or dependency is added.
4. **Order of checks.** The verified end-entity leaf comes from the TLS
   session, never from the client. Each failure ends the request without work:
   (a) *confidentiality*: a TLS session whose client chain was verified, or
   `UNAUTHENTICATED`; (b) *deadline*: the earlier of the caller's deadline and
   the method's bound (the bound alone if none is sent), and a request past
   it is refused as `DEADLINE_EXCEEDED`; (c) *authentication*: a valid bearer
   credential (NET-004) and a leaf in its validity period now, or
   `UNAUTHENTICATED` whichever is missing; (d) *authorisation*: the
   administrative replication permission, or `AUTHORIZATION_DENIED`;
   (e) *member binding*: once WP-982's capacity, decoding, cluster and target
   checks name the sender, the leaf is valid for the sender's identity in the
   membership decision 5 names and for no other member's, or `NOT_MEMBER`;
   WP-982's role checks follow. No refusal names an identity or leaf name.
5. **Joining.** `cluster init` commits its own single-voter entries. `member
   add` takes the node id the joiner minted when it created its control
   store, records the node as a learner (ADR-0387 decision 8), and outputs
   the current membership: the cluster id and every member's node id,
   endpoint and identity, the new one's included. The operator starts the
   joiner with that output as its initial membership; on first start the
   joiner checks the cluster id and its own record against its configuration
   and stores it durably as `ControlInitialMembershipV1` (ADR-0387 annex
   4.5's join step, which then writes the join marker). While that record
   exists, the joiner serves only appends and snapshot installs from a voter
   of it whose leaf is valid by decision 3 for that voter's identity and no
   other member's, and refuses everything else as `NOT_MEMBER`. The node
   deletes the record in the store transaction in which it first applies a
   membership that records it; binding then reads only the applied
   membership. Until then a restart with different `member add` or `cluster
   status` output, with the same cluster id and own record, replaces the
   stored one, which recovers a joiner whose leader it does not list. A node
   with neither an applied nor an initial membership refuses every control
   RPC as `NOT_MEMBER`; one whose store records an applied membership refuses
   them as retryable `UNAVAILABLE` until the store is loaded.
6. **Outbound.** The control-plane client presents the member leaf and
   requires the target's server leaf to be valid by decision 3 for the
   target's recorded identity and for no other member's. A member follower
   streams from the primary's cluster listener presenting its member leaf.
   Without a control plane a follower streams unbound from the application
   listener as today, presenting a configured client certificate if any
   (ADR-0387 decision 13). WP-983 removes the epoch-vote client (ADR-0387
   decision 12).
7. **Learners.** `member add` records a learner before it catches up; once the
   primary applies that entry, its bootstrap stream is a member stream bound
   by decision 8. Nothing catches up before.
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
   Unbound, anyone knowing a voter's hold could forge quorum acknowledgements.
9. **Rotation.** Renewing a leaf for the same identity changes no membership.
   The cluster listener and outbound member clients reload under NET-007; a
   reload whose new member CA bundle does not verify the node's own leaf for
   its identity is refused and the last snapshot kept. Members renew one at a
   time. The member CA rotates by adding the new CA to every bundle (at most
   64), reissuing leaves one member at a time, then removing the old CA.
10. **Revocation and identity reuse.** Removing a member revokes its member
    authority on each node from the first request after that node applies the
    removal. A compromised key is revoked by rotating the member CA, or by an
    optional certificate revocation list for the member CA that the cluster
    listener and outbound clients check through rustls's `with_crls` and
    reload under NET-007; renewal revokes no old leaf, and a leaf alone grants
    nothing (NET-004). `member add` refuses an identity that is not canonical
    or that another member records, and `member replace` requires a new
    identity different from the replaced member's. The handbook tells
    operators never to reuse a removed member's identity; the 90-day cap
    bounds the harm if they do.
11. **Issuance.** All issuance in `riffdb-config` signs with `ring` 0.17.14
    (`ECDSA_P256_SHA256_ASN1_SIGNING`), as ADR-0331 specifies; the hand-written
    P-256 is removed. ring signs only with its own `SystemRandom`, which the
    caller passes in for keys, nonces and serials; it draws from the OS
    through ring's reviewed dependency inside NET-005's TLS closure, so
    `riffdb-config` reads no entropy, gains no `getrandom` edge, and ADR-0018's
    owner set is unchanged. This amends ADR-0331: issuance is no longer
    deterministic and the `*_from_seed` functions are removed. A member leaf
    has exactly one SAN and both usages and lasts at most 90 days; a node
    refuses to load its own longer-lived leaf, read by the existing reader.
12. **Packages.** WP-982 builds the cluster listener (internal or test settings
    only), decisions 3 to 6 for control RPCs with `ControlInitialMembershipV1`
    (widening to `riffdb-storage-api` and `riffdb-storage-redb`), and decision
    11 (widening to `riffdb-cli` and its adapter generator), with a fixture
    proving keys from the removed encoder still load and renew and a check
    that `riffdb-config` has no P-256 arithmetic. Its tests mint certificates
    at run time; no key is committed. WP-984 adds the public
    `[server.replication.control_plane]` configuration (member CA, optional
    CRL, initial membership), decision 1's CA-separation start and reload
    refusals, NET-007 reload, the `riffdb tls issue` member commands, the
    `member add` output and decision 10's identity rules, decisions 7 and 8,
    Helm values with a Service for the cluster port and a NetworkPolicy
    limiting it to members, and the handbook's issuance, rotation, revocation
    and never-reuse guidance. `ControlInitialMembershipV1` is a local
    control-store record under ADR-0387 decision 11, never in the Raft log,
    versioned with fixtures and accepted here before any durable write
    outside tests.
13. **Requirements.** No deferred obligation: the proofs are pending
    `CPC-021` to `CPC-026` in the annex
    `docs/architecture/CONTROL-PLANE-MEMBER-AUTHENTICATION-PENDING-REQUIREMENTS.md`,
    part of this record at its accepted revision, with its acceptance steps.

### Amendment 1: a process-held control endpoint (accepted 2026-12-02)

WP-984 found on 2026-12-02 (also WP-982 review F2) that a member serves
control RPCs only while its data generation is admitted. In
`crates/riffdb-server/src/lifecycle.rs`, `admit_control_plane` and
`security_context` both require `ordinary_admission_available()`; the offline
lifecycle `quarantine_multi_database_generation` (`daemon.rs`) installs has
neither; and the control service reaches both through `select_lifecycle`
(`riffdb-api-grpc/src/control_plane.rs`). Decision 4(c) and (d) read the
bearer credential and replication permission from the database's capability
store, which belongs to that generation. The Raft task is already held by the
process and keeps running. So while a generation is quarantined, restarting or
rebuilding (crossing a `Fork` anchor, a sibling-store rebuild, a promotion or
demotion), the member hears no appends and campaigns; its log is current, so
it wins; it cannot designate itself, so the attempt hands over (annex 4.2);
and each new term moves the vote epoch, so ADR-0410 decision 3's swap never
finds its vote at the source's epoch. Read in OpenRaft 0.10.1 [R]:
`Raft::runtime_config().elect(bool)` gates every automatic election; only a
leadership-transfer target and the restarted-leader campaign
(`enable_leader_restore`, on by default) bypass it. etcd authenticates peers
by peer TLS and membership alone, answers them whatever its backend is doing,
and never lets a learner campaign (maintainer, 2026-12-02).

1. **The process owns the endpoint.** The control-plane host creates one
   control endpoint when the plane starts and registers it with the gRPC
   application for the one database the plane governs, beside the lifecycle
   routes, not inside one. It lives until the process stops. Quarantine,
   restart, rebuild, promotion, demotion and hibernation replace routes and
   never remove, replace or wake it. The control service selects it by the
   database metadata, not by `select_lifecycle`. With no endpoint, or a store
   not yet loaded, a request is refused retryable `UNAVAILABLE` (CPC-023).
2. **Peers are authorised by member certificate and membership.** The control
   RPCs between members (Append, Vote, PreVote, InstallSnapshot, FrontierReport
   and TransferLeader) are authorised only by the caller's member leaf: chained
   to the member CA, not listed in a configured CRL, within its validity
   period, reloaded under NET-007, and bound by decision 3 to the member the
   request names in the applied membership (or, on a joiner, its initial
   membership under decision 5). Its whole security context (member CA, CRL,
   own leaf, membership) is held by the process and the control store, so it
   holds whatever the data generation's state. No control RPC reads a bearer
   credential or the capability store, the control client sends none, and a
   leaf grants no principal, role or permission. This is a narrow exception to
   NET-004 for member-to-member control RPCs only. Every other surface keeps
   NET-004's credential and authorization checks: application requests,
   `member add` and every administrative command, `StreamChangelog` including
   member streams (decision 8), bootstrap, registration and the join of
   ADR-0414. It reverses ADR-0414 Amendment 1 decision 5's "no control RPC is
   authenticated by leaf alone" for these RPCs only; that amendment's join file
   still serves the first bootstrap, which keeps its capability checks.
3. **Order of checks.** Decision 4 becomes, for control RPCs: (a)
   confidentiality, (b) deadline, (c) authentication, a leaf within its
   validity period now, else `UNAUTHENTICATED`, and (e) member binding, else
   `NOT_MEMBER`; (d) and the bearer credential are removed. No refusal names an
   identity. Revocation is removal from the membership (decision 10), the CRL,
   member CA rotation (decision 9) or leaf expiry; a capability revocation does
   not affect control RPCs.
4. **What stays generation-dependent.** Append, Vote, PreVote and
   InstallSnapshot touch only the control store and are always served.
   FrontierReport reads the bound generation's durable frontier under the
   report lock and, with none bound, refuses in band as `Unavailable`, which the
   leader counts as no report. TransferLeader to a node without a serving
   generation is refused in band as `Unavailable` (item 6). Outside the control
   service nothing changes: `StreamChangelog`, bootstrap, registration and
   every application request need a serving generation and answer `UNAVAILABLE`
   (`service_not_ready`), which members and joiners retry (ADR-0414
   Amendment 3).
5. **Serving generation.** A node has one while a data generation's graph is
   bound to its plane (ADR-0387's binding at graph build) and its frontier is
   readable under the report lock. It ends when the graph unbinds, before its
   store closes. The plane observes both synchronously.
6. **Campaign rule.** A member stands for election only while it has a
   serving generation.
   - (a) The plane starts with OpenRaft's `enable_elect` off and
     `enable_leader_restore` `Some(false)`. Binding a serving generation calls
     `elect(true)`; unbinding calls `elect(false)` before the store closes.
     Pre-vote stays `Some(true)` (ADR-0387 decision 7). Without restore, a
     restarted former leader starts as a follower and can lead again only at
     a higher term, so no log id is reused.
   - (b) A node without one refuses TransferLeader (item 4), the only library
     path past `enable_elect`. A leader transfers (decision 6c, annex 4.2's
     hand-over) only to a voter that answered a frontier report in its term.
   - (c) Without one, a member still grants or refuses votes and pre-votes by
     the Raft rules, acknowledges appends and persists its vote.
   - (d) A leader whose generation stops keeps its term, admission closed by
     ADR-0387 decision 5. If no generation serves within L, it transfers by (b)
     to the best-ranked reporter of its term, or with none keeps its term and
     retries. It never starts a new term itself (maintainer, 2026-12-02).
   So a node with no serving generation never becomes leader.
7. **Fencing.** The vote cell (ADR-0387 decision 6a) belongs to the process
   and is published at `save_vote` while no generation serves, so a returning
   or swapped-in store is fenced by every vote cast meanwhile. Decision 5's
   admission is unchanged. Heartbeat acknowledgements still count toward the
   control lease; data acknowledgements remain bound to member streams
   (decision 8), which keep their credential checks. Terms move only on a real
   leader failure, so ADR-0410 decision 3's swap can complete.
8. **Interface safety.** No application, CLI, configuration, MCP or SDK
   surface changes. Nothing can turn the campaign rule off, or serve a control
   RPC to a caller without a member leaf bound to a recorded member. The
   exception grants no principal, role or permission, reaches no data,
   administrative or stream surface, and leaves every other NET-004 check in
   place; only the operator's audited `member add` and the member CA confer
   the standing it checks.
9. **Text.** The acceptance commit changes SPEC:
   - `NET-004` gains, after its last sentence: "The sole exception is a
     control-plane RPC between members of a control-plane cluster (Append,
     Vote, PreVote, InstallSnapshot, FrontierReport and TransferLeader), which
     MUST be authorised only by a member leaf bound to a member of the applied
     or initial membership under `CPC-021`, MUST NOT read an opaque RiffDB
     credential, and grants no principal, role or permission (`CPC-031`)."
   - `CPC-022` becomes: "A control RPC's checks MUST run in the order
     confidentiality, deadline, authentication, member binding. A request past
     its deadline MUST be refused before authentication. An absent leaf, or a
     leaf outside its validity period at the request, MUST be refused at
     authentication as `UNAUTHENTICATED`. A control RPC MUST NOT read a bearer
     credential or the capability store, and a presented credential MUST NOT
     change its outcome. A refusal MUST NOT carry an identity or a name from
     the leaf."
   - It adds `CPC-031`: "A control-plane member MUST serve control RPCs from an
     endpoint its process holds, authorised only by `CPC-021`'s member binding
     under `CPC-022`'s checks, whether its data generation is serving,
     quarantined, restarting, rebuilding, promoting or demoting. It MUST refuse
     a removed member as `NOT_MEMBER`, and a leaf that is expired, listed in a
     configured revocation list or not chained to the member CA, whatever the
     generation's state. Every other surface, including `StreamChangelog`,
     bootstrap, registration and administration, MUST keep `NET-004`'s
     credential checks. A member without a serving generation MUST start no
     election and MUST refuse a leadership transfer; a leader MUST transfer
     only to a voter that reported a frontier in its term, and a leader whose
     generation has not served for L MUST transfer to one if any reported."
10. **Proofs (WP-984).** Real daemons, three voters and a learner, production
    durability, in `tests/replication_control_plane/endpoint.rs`, written first
    and RED on main where reachable:
    `a_member_keeps_answering_peers_while_its_generation_is_offline` (a
    follower's offline maintenance and generation restart: a member's control
    RPCs, sent with no bearer credential, are answered throughout, and the
    leader's term and the follower's vote epoch are unchanged across it);
    `a_switchover_moves_the_term_once` (both nodes answer throughout a
    promotion and demotion); `a_rebuilding_member_swaps_in_without_a_term_change`
    (RED once WP-984's rebuild lands; it cannot complete on main);
    `a_member_without_a_serving_generation_never_leads` (a voter in offline
    maintenance when the leader is killed never leads, never receives a
    transfer, and designation completes once it serves again); and
    `a_removed_revoked_foreign_or_expired_peer_is_refused_while_the_generation_is_offline`
    (a valid member is answered; a removed member is refused `NOT_MEMBER`, a
    CRL-listed leaf and a foreign-CA leaf at the handshake, and an expired leaf
    as `UNAUTHENTICATED`; a member stream or bootstrap with a valid leaf and a
    revoked credential is still refused). A `riffdb-replication` probe pins
    that `elect(false)` suppresses a due election, that `enable_leader_restore`
    `Some(false)` restarts a leader as a follower, and that a transfer is the
    only path past `elect(false)`.
11. **Rejected.** A retained set of the capability records that authenticated
    peers while a generation served, re-read as it stops: a new cache whose
    freshness rests on a closed data store, for an authority the member leaf
    and membership already carry. Keeping the old store open for (c) and (d)
    blocks the restore and swap that replace its files. Capability rows in the
    control store are new replicated state (option 4).

## Options considered

1. **etcd-style peer TLS (chosen, maintainer 2026-11-23):** a separate port and
   member CA, client certificates bound to recorded identities, `member add`
   then an initial membership, short-lived leaves and an optional CRL; adds
   no new cryptographic primitive or protocol.
2. **Shared listener and client CA:** forces certificates on applications.
   Rejected.
3. **Membership pull RPC with redirects:** a protocol etcd-style joining
   avoids. Rejected.
4. **Replicated retired-identity list and reset:** new replicated state and
   liveness hazards for what a new identity, CA rotation or a CRL do. Rejected.
5. **Member-scoped bearer credentials:** a bearer secret is copyable. Rejected.
6. **Presenting without binding:** leaves acknowledgement forgery open.
   Rejected.

## Consequences

- A learner's or follower's credential no longer speaks as another member;
  application clients need no certificate.
- A control-plane node opens a second port; operators run a member CA, renew
  leaves within 90 days, and may publish a CRL.
- A joiner started with a stale initial membership waits until restarted with
  a current one. Deferred: in-place identity changes.

## Standing design tests

- **Interface safety:** No application surface changes; no certificate grants
  a principal or permission. Nothing can open the cluster listener without
  client certificates, trust an application CA there, match a wildcard or
  common name, skip binding, or count an unbound acknowledgement.
- **Scale:** A connection reads at most 64 names; a request compares them with
  at most `MAX_CONTROL_MEMBERS_V1` records; the CRL is bounded like the bundle.

## Checks

Each of `CPC-021` to `CPC-026` is tagged on a public-boundary test over
verified TLS.
