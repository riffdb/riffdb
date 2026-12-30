# Control-Plane Configuration

A node joins a Raft control plane (see [Cluster Administration](CLUSTER-ADMINISTRATION.md))
only when its `riffdbd` configuration names one. This page describes that
configuration: the `[server.replication.control_plane]` section, the member
certificates it needs, and the settings `riffdbd` refuses.

A joining node is started as a follower from the join file
`riffdb cluster member add --join-file` writes, named as `join_file`; see
[Joining a node](CLUSTER-ADMINISTRATION.md#joining-a-node). A control-plane
node follows the designated primary its plane applies and configures no
source: `[server.replication_source]` beside this section is refused
(`control_plane_with_replication_source`).

## The section

```toml
[server.replication.control_plane]
listen = "0.0.0.0:7444"
endpoint = "https://db-1.example.com:7444"
tls_identity = "db-1.example.com"
member_ca = "/etc/riffdb/member-ca.pem"
# member_crl = "/etc/riffdb/member-ca.crl.pem"
certificate_chain = "/etc/riffdb/member-chain.pem"
private_key = "/etc/riffdb/member-key.pem"
credential_file = "/etc/riffdb/replication.credential"
# lease_duration_ms = 2000
# max_clock_rate_error_ppm = 50000
```

For named databases, use `[databases.<alias>.replication.control_plane]`.
A single `riffdbd` process may host `1..=512` independent Raft control planes
sharing one cluster listener (`ADR-0444`). All hosted Raft databases on a node
must declare the exact same `listen`, `endpoint`, `tls_identity`, `member_ca`,
`member_crl`, `certificate_chain`, and `private_key`, while each database owns
its own `<alias>.control.redb`, Raft cluster ID, `credential_file`, and
`join_file`. Outbound peer heartbeats and appends are coalesced over the shared
mTLS cluster transport via `AppendBatch`. See
[Multiple Databases](MULTIPLE-DATABASES.md) and
[Kubernetes Operator](KUBERNETES-OPERATOR.md).

| Field | Meaning |
| --- | --- |
| `listen` | The cluster listener's bind address, with a port. It must differ from every other listener. |
| `endpoint` | The `https` URL other members reach the cluster listener at. It is recorded in this node's member record. |
| `tls_identity` | The identity recorded for this node: one canonical DNS name (lower-case, no trailing dot, no wildcard) or IP literal. Its member certificate must name it. It need not be the endpoint's host. |
| `member_ca` | Absolute path to the member CA bundle, 1 to 64 PEM certificates. It is the only trust root for member certificates. |
| `member_crl` | Optional. Absolute path to the member CA's certificate revocation list: 1 to 64 PEM `X509 CRL` blocks, at most 256 KiB. See [Revoking a member certificate](#revoking-a-member-certificate). |
| `certificate_chain`, `private_key` | Absolute paths to this node's member certificate chain and its key. |
| `credential_file` | Absolute path to the administrative replication credential this node presents on its member replication streams and bootstraps. Control-plane RPCs between members carry no credential. |
| `lease_duration_ms` | The control-plane lease L, 500 to 30,000 ms (default 2,000). Heartbeats are sent every L/8. |
| `join_file` | Absolute path to the `riffdb.cluster-join/v1` file this node joins from, on its first start as a follower. Ignored once its control store governs. |
| `max_clock_rate_error_ppm` | The bound ρ on any member's clock-rate error, 1,000 to 100,000 parts per million (default 50,000). |

The cluster id is not configured. `riffdb cluster init` samples it, and the
node id is sampled when the control store is created. A node with this
section and no control store waits for `riffdb cluster init` and serves as a
standalone primary until it is initialised and restarted.

## The cluster listener

The control plane serves control RPCs and member replication streams only on
the cluster listener. It is direct TLS and always requires a client
certificate that verifies against the member CA. The member certificate is
both the listener's server certificate and the client certificate this node
presents to other members. The application listener and its client CA are
unchanged.

### Control RPCs between members

The control RPCs members send each other (append, vote, pre-vote, snapshot
install, frontier report and leadership transfer) are authorised by the
caller's member certificate and the membership alone. The certificate must
chain to the member CA, be within its validity period, and be valid for the
`tls_identity` recorded for the member the request names, and for no other
member's. No bearer credential is read or sent, and a presented one changes
nothing; the certificate grants no principal, role or permission. A request
past its deadline is refused `DEADLINE_EXCEEDED`, a certificate outside its
validity period `UNAUTHENTICATED`, and a caller that is not that member
`NOT_MEMBER`. A certificate that another member CA issued, or that a
configured `member_crl` revokes, is refused at the handshake. No refusal
names an identity. Control RPCs are not audited;
the process counts each `UNAUTHENTICATED` and `NOT_MEMBER` refusal in
`riffdb_control_rpc_refusals_total{refusal, method}` on its loopback metrics
listener (`refusal` is `unauthenticated` or `not_member`; `method` is
`append`, `vote`, `pre_vote`, `install_snapshot`, `transfer_leader` or
`frontier_report`). The counts belong to the process and survive restarts of
its database. To revoke a member, remove it
from the membership, let its certificate expire, revoke it in `member_crl`,
or rotate the member CA; revoking a capability does not affect control RPCs.

Every other surface keeps its credential checks: application requests, every
administrative command, member replication streams, bootstraps,
registrations and joins.

The process holds its control endpoint for as long as it runs, whatever its
database is doing. A member answers its peers while its database is in
offline maintenance, restarting, rebuilding, promoting or demoting. Only the
frontier report needs the database: while none serves, it is refused in band
as unavailable, and the leader counts it as no report. A member whose
database does not serve never stands for election and refuses a leadership
transfer; see [Cluster Administration](CLUSTER-ADMINISTRATION.md#elections-and-a-database-that-does-not-serve).

### Member replication streams

A member's replication stream is bound to that member. A follower that is a
member, learners included, streams from the primary's cluster listener and
presents its member certificate. The primary serves a stream that names a
member's registration hold only there, and only when the certificate is valid
for that member's `tls_identity` and for no other member's. It refuses every
other such stream with the replication refusal `NOT_MEMBER`: on the
application listener whatever certificate it presents, and on the cluster
listener with another member's certificate. A stream that names no hold, such
as the read-only tail a follower behind an epoch step opens, is served on the
cluster listener only under a certificate valid for exactly one member, and
never acknowledges. At each acknowledgement the primary
checks again that the certificate is within its validity period and still
bound to the member, and closes the stream with `NOT_MEMBER` when it is not.
Only these bound streams can count toward quorum acknowledgement. Streams that
name no member's hold, such as backup, export and tails, keep their existing
rules on the application listener.

A member that is not the designated primary its control plane has applied
answers a bound stream on its cluster listener with the replication refusal
`NOT_DESIGNEE`, naming the node id of the designee it has applied and no
endpoint. A member still starting, one whose plane has applied no designation
yet, or one that does not know its term's leader, answers `UNAVAILABLE`. A
follower that holds a store and receives `NOT_DESIGNEE` ignores the named node,
reads its applied designation again and streams from the member it names. A
node joining into an empty directory tries, in one round, the designee its
join file names and then every other member the file records, in node id
order, waiting 100 ms doubling to 2 s between rounds. When every
`NOT_DESIGNEE` answer of a round names the same member and the file records
it, the next round tries that member first. The node refuses to start with
`control_plane_join_file_stale` only when every other member the file records
answers `NOT_DESIGNEE` in one round naming the same node and the file records
no member with that id, or when the designee refuses the file's history as
`FOREIGN_LINEAGE` (see [Cluster Administration](CLUSTER-ADMINISTRATION.md)).
Answers that name different nodes, or any `UNAVAILABLE` answer, are retried,
so a join file whose designee is restarting stays current.

Replication streams carry protocol revision 3. Each bootstrap stream states
the sending member's current history with its manifest, and the receiver
checks that its control vote admits that member and that the artifact it is
sent, or the one it resumes, continues into that history; a bootstrap
interrupted across a leadership epoch step resumes rather than starting over.
Both ends refuse a peer of another revision as `UNSUPPORTED_FORMAT`, so every
member of a cluster must run a release with the same revision.
A join file written before a failover stays current while it records the new
designee and names the history that failover forked from.

## Member certificates

A member certificate must:

- chain to the member CA now;
- carry both the `clientAuth` and `serverAuth` extended key usages;
- be valid for at most 90 days, so a certificate that is never revoked still
  expires soon;
- have a subject alternative name equal to `tls_identity`.

The member CA must be kept apart from the application's certificates.
`riffdbd` refuses to start when a member CA certificate equals, shares a key
with, issued, or was issued by a certificate in any application listener's
client CA bundle (the gRPC, MCP and HTTP listeners), or when any application
listener's server certificate verifies against the member CA. Issue member
certificates from a dedicated CA.

Renew a member certificate before it expires, one member at a time. Never
give a new member the identity of a removed member.

### Revoking a member certificate

A compromised member key is revoked by rotating the member CA, or by listing
its certificate in a revocation list the member CA signs, as etcd's
`--peer-crl-file` does. Publish the list with your CA tooling (for example
`openssl ca -gencrl`) and name it as `member_crl` on every member.

- **What is checked.** Only the member certificate itself is checked against
  the list, by serial number, never the CA chain above it. A certificate whose
  issuer has no list in the file is accepted: the list revokes, it does not
  admit. An expired list (one past its `nextUpdate`) is still used, not
  refused.
- **Where.** The cluster listener refuses a revoked member certificate at the
  handshake, and so do this node's own connections to other members: control
  RPCs and member replication streams.
- **At start.** `riffdbd` reads the list before any listener opens. A list
  that cannot be read or parsed, holds more than 64 lists, is not issued by a
  member CA, or revokes this node's own member certificate refuses start.
- **Reload.** Replace the file in place; `riffdbd` needs no restart. A new
  list is read whole and used for every new connection, inbound at the next
  handshake and outbound within a second. Connections opened under the old
  list close within the listener's drain limit. A list that cannot be read
  or parsed is rejected, and the last valid one stays in use.

Revoking a certificate does not remove the member. Remove it from the
membership with `riffdb cluster member remove`, or issue its replacement
certificate and renew.

## Replication policy and automatic failover

Under a control plane, the acknowledgement mode, the acknowledgement count
and `auto_failover` are cluster state, set with `riffdb cluster init` and
`riffdb cluster policy`. Leave them out of `[server.replication]`. A node
whose `commit_acknowledgement`, `quorum_ack_followers` or `auto_failover`
disagrees with the cluster's policy refuses to start; set them to the
policy or remove them.

`auto_failover = true` is accepted only with a control plane and
`commit_acknowledgement = "quorum"`.

The `voters` list is removed. Voters and learners change only through
`riffdb cluster`.

## Refusals

Each refusal is printed as `RDB-CONFIG-0001` with its remedy, before any
listener opens or store is created.

| Configuration | Refusal |
| --- | --- |
| `voters` in `[server.replication]` | `voters` is removed; use `riffdb cluster init` and `riffdb cluster member add`. |
| `auto_failover = true` without a control plane and quorum acknowledgement | Configure both, or remove `auto_failover`. |
| No `listen` or `endpoint` | A control plane needs its cluster listener. |
| No `member_ca` | A control plane needs its member CA. |
| No `certificate_chain` or `private_key` | A control plane needs this member's certificate and key. |
| `max_clock_rate_error_ppm` outside 1,000 to 100,000 | Set it within that range. |
| A member CA that touches an application client CA | Issue member certificates from a dedicated CA. |
| An application server certificate under the member CA | Issue application certificates from another CA. |
| A member certificate not under the member CA now, without `clientAuth` or `serverAuth`, valid for more than 90 days, or not valid for `tls_identity` | Issue a member certificate that meets every rule above. |
| A `member_crl` that cannot be read or parsed, holds more than 64 lists, or is not issued by a member CA | Publish the member CA's revocation list as PEM. |
| A `member_crl` that revokes this node's own member certificate | Issue this member a new certificate. |

The certificate checks run when `riffdbd` starts. A follower also refuses to
start with this refusal when its member certificate is valid for another
recorded member's identity, as a wildcard can be, since no primary would
serve its stream.

## Helm

The chart configures a control plane with `server.replication.controlPlane`;
see [Helm Operations](HELM-OPERATIONS.md#control-plane).
