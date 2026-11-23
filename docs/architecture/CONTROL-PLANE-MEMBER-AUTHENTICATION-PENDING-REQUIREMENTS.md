# Control-plane member authentication pending requirements

Annex to proposed ADR-0393. The text of this page at the revision the
maintainer accepts is part of that record. Until then the identifiers
`CPC-021` to `CPC-026` below are pending: they are not in `SPEC.md`, in the
record's `requirements` or in any package's `requirements`. The record keeps no
deferred obligation, because no proof exists before building. Each proof is
instead a requirement owned by WP-982 or WP-984, and the owning package cannot
close without a `req:` tag on a public-boundary test (`tests/**`,
`crates/*/tests/**`) (`docs/CONTRIBUTING.md`, "Obligations and requirement
tags"). After its owner, each entry names the test the record planned as its
proof. The name is guidance for the package, not part of the requirement. The
`CPC-*` row of SPEC Appendix E already registers the prefix.

## Acceptance-commit mechanics

The ADR-0393 acceptance commit touches only `adr/**`, `work_packages.yaml` and
`SPEC.md`, and does all of the following together:

1. Sets ADR-0393 `status: accepted`, `accepted:` and `acceptance:`, adds
   `CPC-021` to `CPC-026` to its `requirements`, and regenerates the index.
2. Adds a subsection `### Control-plane member authentication (ADR-0393)`
   directly after the `CPC-020` entry of the `### Raft control plane
   (ADR-0387)` subsection of SPEC section 4.10. The subsection holds section
   1's requirements and takes only the text after the colon; the parenthesised
   owner and planned proof are not copied. Appendix E is unchanged, because its
   `CPC-*` row covers the new identifiers.
3. Adds `CPC-021` to `CPC-023` to WP-982's `requirements` and `CPC-024` to
   `CPC-026` to WP-984's, and adds ADR-0393 to both packages'
   `required_adrs`.

The record amends no existing SPEC text and no text of ADR-0387.
`./scripts/check-adr-obligations` passes because the record declares no
obligation. `./scripts/check-requirement-coverage` passes because an open
package claims every new identifier. A later commit marks this page superseded
by `SPEC.md`.

## 1. Requirements

- `CPC-021` (WP-982; `control_rpc_is_served_only_for_a_leaf_bound_to_the_claimed_member`):
  A control RPC MUST be served only when the verified client leaf of its TLS
  session chains to the member CA and is valid for the recorded TLS identity
  of the sender it names. To be valid, the leaf MUST be within its validity
  period, and one subject alternative name entry MUST be a dNSName equal to
  that identity, ignoring ASCII case, or an iPAddress of equal octets. A
  wildcard entry, the subject common name and every other name form MUST NOT
  match. The request MUST be refused as `NOT_MEMBER` when the sender is
  unrecorded, when the leaf is not valid for the sender's identity, when it is
  valid for another recorded member's identity, when the recorded identity is
  not a canonical DNS name or IP literal, or when the receiver records no
  membership.
- `CPC-022` (WP-982; `control_rpc_checks_run_in_order_and_refuse_by_kind`): A
  control RPC's checks MUST run in the order confidentiality, deadline,
  authentication, authorisation, member binding. A request past its deadline
  MUST be refused before authentication. An absent leaf, or a leaf outside its
  validity period at the request, MUST be refused at authentication with the
  same outcome as an absent credential, before the replication permission is
  evaluated. A credential without the administrative replication permission
  MUST be refused as `AUTHORIZATION_DENIED` whatever leaf it presents. No
  refusal MUST carry an identity or a name from the leaf.
- `CPC-023` (WP-982; `cluster_listener_requires_member_leaves_and_an_empty_node_pulls_membership_first`):
  A control plane MUST serve control RPCs only on a dedicated cluster
  listener, never on the application listener, and that listener MUST refuse
  a handshake without a client leaf chaining to the member CA. A node MUST
  refuse to start a control plane unless its own member leaf is valid, under
  `CPC-021`'s rule, for its recorded or joining identity. Its control-plane
  client MUST present that leaf on every connection, and MUST refuse a target
  whose server leaf does not chain to the member CA or does not match the
  target's recorded identity under the same rule, with serverAuth in place of
  clientAuth. A node that records no membership MUST pull the membership
  current at its join from the leader by a control RPC, verifying the leader's
  server leaf under that rule, and MUST serve no control RPC before recording
  it. `riffdb-config` MUST be able to issue a member CA apart from the
  application CA, and member leaves whose only subject alternative name is the
  given identity, with serverAuth and clientAuth.
- `CPC-024` (WP-984; `member_stream_is_bound_on_the_cluster_listener_and_only_bound_acknowledgements_count`):
  A member follower, including a learner from the moment `member add` records
  it and before it catches up, MUST stream from the cluster listener
  presenting its member leaf. The primary MUST serve a `StreamChangelog`
  request whose follower hold is a recorded member's registration hold only on
  the cluster listener and only when the leaf is valid for that member's
  identity, and MUST otherwise refuse it as `REPLICATION_REFUSAL_NOT_MEMBER`.
  The primary MUST count an acknowledgement toward the quorum only from a
  stream so bound to a voter, and MUST close a bound stream once applied
  membership no longer records its member. A stream naming no member's hold
  MUST keep its existing rules on the application listener, and its
  acknowledgements MUST NOT count. The application listener and its client CA
  behaviour MUST be unchanged.
- `CPC-025` (WP-984; `member_certificate_configuration_and_identities_are_refused_when_unsafe`):
  The public configuration MUST refuse a control plane without a cluster
  listener, without a member CA, with a member CA sharing a certificate with
  any application listener's client CA, without a member certificate and key,
  or with a member leaf that lacks clientAuth or serverAuth or is not valid for
  the node's identity, each with a typed remedy. `cluster init`, `member add`
  and `member replace` MUST refuse an identity that is not a canonical DNS
  name or IP literal, or that another member records. Reloading a member
  certificate or the member CA MUST follow `NET-007` for both inbound and
  outbound connections. `riffdb tls issue` MUST issue a member CA and member
  leaves through `CPC-023`'s issuance.
- `CPC-026` (WP-984; `member_rotation_keeps_writes_and_removal_revokes_member_authority`):
  In real daemons with three voters and a learner, two rotations MUST each keep
  a primary admitting writes throughout, with no acknowledged write lost:
  renewing every member's leaf for its own identity one member at a time, and
  rotating the member CA through a bundle that holds both CAs. After a member
  is removed, its control RPCs MUST be refused as `NOT_MEMBER` and its member
  stream closed on each node, from the first request after that node applies
  the removal.
