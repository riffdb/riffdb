# Cluster Administration

A node takes part in a Raft control plane only when its configuration names
one; see [Control-Plane Configuration](CONTROL-PLANE-CONFIGURATION.md).
Without one, every `riffdb cluster` command answers
`cluster_not_configured` and changes nothing.

A control plane's voters, learners and replication policy change only
through `riffdb cluster`. The commands call two administration RPCs,
`AdminService/GetClusterStatus` and `AdminService/ChangeCluster`. Both need
the operator capability, run on the primary, and are recorded in the
service audit like other administration. No MCP tool and no application SDK
call reaches them, and no request names an epoch, term, vote or
designation.

## Multi-database Raft clusters and Kubernetes orchestration

A single `riffdbd` process may host `1..=512` independent Raft databases
sharing one mTLS cluster listener with transport-level `AppendBatch` heartbeat
coalescing (`ADR-0444`). Pass `--database <alias>` (or configure `database =
"<alias>"` in `client.toml`) on every `riffdb cluster ...` command to target a
specific database's Raft group. Each database maintains its own
`<alias>.control.redb`, cluster ID, membership, policy, primary designation,
and switchover/failover lifecycle independently of sibling databases on the
same host.

- **Online Raft retirement:** After removing a member with `riffdb cluster
  member remove` and retiring its local control store to
  `<alias>.control.redb.retired`, removing `[databases.<alias>]` from
  `riffdbd.toml` releases that database online without restarting sibling Raft
  databases (`ADR-0445`).
- **Storage-only Raft hibernation:** Configuring `idle_hibernate_seconds` on a
  Raft database closes idle data `redb` storage and workers while keeping
  OpenRaft, `<alias>.control.redb`, vote fencing, and `AppendBatch` heartbeats
  resident (`ADR-0446`).
- **Kubernetes automation:** For automated 3- or 5-voter multi-database Raft
  provisioning, split primary balancing, TLS and digest-key rotation, rolling
  switchover upgrades, and S3-compatible backups on Kubernetes, use the
  first-party [Kubernetes Operator](KUBERNETES-OPERATOR.md).

## Creating the cluster

```bash
riffdb cluster init
```

`cluster init` runs on a primary that is configured for a control plane and
holds no control store yet. It samples a new random cluster id from the
operating system, creates the node's control store, and commits a cluster
of one voter, this node, with the policy given (local acknowledgement by
default). It names the database and takes the store's current leadership
epoch as the cluster's epoch base, and gives the node a random registration
hold (see [Registrations](#registrations)). It answers with the new cluster
in the `cluster status` form, with no designated primary yet.

Restart `riffdbd` after `cluster init`. The control plane starts on the
next start, designates this node, and continues its history: the
incarnation and every cursor stay valid. Until the restart the node keeps
serving as the standalone primary it was, and every other `riffdb cluster`
command answers `cluster_not_configured`.

A one-voter cluster has no follower to count, so `cluster init` refuses a
quorum policy: one whose count is 0 with `cluster_invalid_policy`, and any
other with `cluster_acknowledgement_out_of_range`. Add voters first, then
set a quorum policy with `cluster policy`. A node that already holds a
control store, or was initialised since it started, answers
`cluster_already_initialised`. A refused init creates nothing.

## Reading the cluster

```bash
riffdb cluster status
```

This prints the cluster id, the answering node, every member with its
endpoint, TLS identity, registration hold and role (`voter` or `learner`),
whether a
membership change is in progress, the designated primary's node id, and the
policy (`mode`, `acknowledgement_count`, `auto_failover`).

## Changing the membership

```bash
riffdb cluster member add --member-endpoint <url> --tls-identity <name> [--join-file <path>]
riffdb cluster member promote --node-id <id>
riffdb cluster member remove --node-id <id>
riffdb cluster member replace --voter <id> --learner <id>
```

A new node always joins as a learner. A learner becomes a voter only when
it has caught up. Each change answers with the membership it produced, or a
typed refusal that changed nothing. `member add` takes no node id: the
designated primary draws the learner's node id and registration hold from
its operating system, never one a member records, and registers the learner
under the hold, awaiting its bootstrap, before the command answers (see
[Registrations](#registrations)). If the registration cannot be written in
time, the command answers that its outcome is unknown; the learner may be
recorded, and the next designation registers it. Read `cluster status`
before retrying.

### Joining a node

`member add --join-file <path>` also writes the membership it produced as a
`riffdb.cluster-join/v1` file; `cluster status --join-file <path>` writes
the current one. The file is public data: the cluster id, each member's
node id, endpoint, TLS identity, registration hold and role,
`designated_node_id`, the member designated when the file was written, and
`database_id` and `history_incarnation`, read from the writing node's own
store.
`member add` runs on the designated primary, so its file names that node;
`cluster status --join-file` names the applied designee, and is refused
with `cluster_no_designee`, writing nothing, while no designation is
applied. The file grants nothing; a join is authorized by `member add` and
the joiner's member certificate.

Copy the file to the new node and name it as `join_file` in its control
plane (see [Control-Plane Configuration](CONTROL-PLANE-CONFIGURATION.md)).
On its first start, the node finds the one record whose endpoint and TLS
identity are its own, creates its control store under that node id with
the file's membership in the store's first transaction, and then writes a
join marker beside its database. It is started as a follower
(`mode = "follower"` or `--mode follower`) and configures no
`[server.replication_source]`: a control-plane node with one refuses to
start (`control_plane_with_replication_source`). With an empty data
directory it bootstraps from the member the file designates, under its own
registration hold and member certificate, naming the file's database id and
history incarnation; afterwards each stream follows the designated primary
its control plane applies, and a node with a store names its store's
lineage. A start killed at any step either finds nothing and starts again,
or finds the store and marker and continues; `join_file` is ignored once
the store governs. The node refuses to start, changing nothing, when:

| Condition | Refusal reason |
| --- | --- |
| The file is missing, over 64 KiB, or not a `riffdb.cluster-join/v1` document | `control_plane_join_file_unreadable` |
| No record, or more than one, has this node's endpoint and TLS identity | `control_plane_join_file_without_this_node` |
| The node is not started as a follower, or its database is a primary's | `control_plane_join_with_primary_store` |
| The file names another cluster or node than this node's control store or join marker | `control_plane_join_of_another_identity` |
| A join marker exists without its control store | `control_plane_join_marker_without_store` |
| The member's control store or data directory was rolled back out of band (or previously quarantined for rollback) | `control_plane_rollback_detected` |
| A control store records no membership | `control_store_without_membership` |
| The designated member refuses the file's history as `FOREIGN_LINEAGE` on the first bootstrap: another database, or a history that is neither the designee's own nor the one its last failover forked from | `control_plane_join_file_stale` |
| In one round of the first bootstrap, every other member the file records answers `NOT_DESIGNEE` naming the same node, which the file does not record: the file lacks the designated primary | `control_plane_join_file_stale` |

On its first bootstrap the joiner tries the designee the file names, then
every other member the file records in node id order, and repeats the round
after 100 ms doubling to 2 s until a member admits it as designee. A member
that is not the designated primary admits nothing. A file written before a
failover therefore stays usable while it records the new designated primary:
the designee accepts a bootstrap that names the history its own forked from.

A stale file's refusal keeps the control store and join marker its start
wrote; regenerate the file with `cluster status --join-file`, set
`join_file` to it, and start again.

`cluster init` writes the control store with its seed in the store's
first transaction and then the join marker, so an init killed before it
answers leaves either nothing or a complete one-voter cluster.

Before a change appends a configuration that changes the voters, the
primary settles any open contract cutover. A proposed cutover is withdrawn
with reason `MembershipChange`. An activating cutover must first be
quorum-acknowledged.

### The voter-drop barrier

When a change drops a voter, the primary first starts a barrier. From that
moment, every write release must satisfy the acknowledgement condition in
both the current and the proposed configuration. The change is appended
only after the proposed configuration alone covers the highest sequence
that was quorum-acknowledged before the barrier started. If it does not
within the quorum timeout, the change is refused with
`cluster_barrier_not_covered` and the membership is unchanged.

In practice, removing a live voter while another voter is down can fail.
For example, in a three-voter cluster with node 2 stopped, removing node 3
is refused: a write that only node 3 acknowledged would otherwise be lost.
Remove the dead voter first while a majority is still live.

## Registrations

Every member record carries a registration hold: a 16-byte id, shown as 32
hex characters in `cluster status`. The primary keeps one follower
registration per hold (`replication_source_holds/v1`), the same row an
operator's `follower register` writes, so it retains the history the member
resumes from.

The control plane writes these registrations itself; no command, RPC or
configuration value asks for one. When a node is designated, and before it
admits any application write or release at its epoch, it registers every
other member and learner at its own lineage. After a failover the hold sits
at the new primary's anchor. A learner added later is registered at the
current tail, awaiting its bootstrap. Each registration is written through
the coordinator under the fixed service principal `riffdb-control-plane`
(actor kind `Service`, ingress `ControlPlane`), with the hold, the
registration row and one administration audit record in one transaction.
The audit record names the designation's epoch. A registration is written
only while this node's latest applied designation names it at the store's
epoch, its vote maps to that epoch, and the applied membership records the
hold; anything else writes nothing and is retried. Registration is
idempotent by hold id: a restart, or a later designation of the same node,
finds the registration and writes nothing.

An operator `follower retire` of a current member's or learner's
registration is refused with `registration_conflict` and changes nothing.
Remove the member from the cluster first.

Until every member is registered at the designated epoch, the primary
admits nothing at that epoch, so a registration that cannot be written (the
4,096-entry hold limit, or a hold id an operator already retired) keeps the
primary closed.

## Re-attachment after a failover

Every member and learner follows the primary its control plane designates;
no follower names a source in its configuration. After a failover that
starts a new history incarnation (a `Fork` designation), a follower whose
store ends exactly where the new primary's history begins, which is the
usual case for a follower that was caught up, crosses into the new
incarnation in place: it asks the new primary for its first history entry,
checks that entry names its own last applied position, installs it in one
durable transaction, and resumes streaming. It needs no bootstrap and no
operator step, and its event and query cursors of the old incarnation fail
closed as they do on the new primary.

Under quorum acknowledgement a write the new primary retries after the
failover is released only once the policy's count of members acknowledge
it under the new primary's epoch, which they do as soon as they re-attach;
until then it answers `OutcomeUnknown`, like any unreleased write.

A member or learner whose database directory is still empty, such as a
learner whose first bootstrap had not finished when the primary died,
bootstraps from the new primary under the registration the new primary wrote
at its anchor. The primary decides from its own registration: one that has
acknowledged nothing past the anchor returns to awaiting its bootstrap in the
transaction that holds the bootstrap's history, and counts toward no release,
voter-removal barrier, cutover or learner catch-up check until it attaches;
`cluster member promote` and `cluster member replace` refuse the learner as
`cluster_learner_behind` until then. A member whose registration has already
acknowledged writes past the anchor is never bootstrapped again: its store
was lost, replaced or rewound, and its earlier acknowledgements may have
released commits. Its bootstrap is refused as `bootstrap_not_permitted`; it
logs `RDB-LOG-0309` once with `retry` `false` and stops. Remove it and add it
again (see [Troubleshooting](TROUBLESHOOTING.md)).

A new primary answers its members only once it is ready: its applied
designation names it, its promotion has succeeded, it serves the new
history, and it has registered every member. A member stream (a stream the
cluster listener bound to a recorded member, in any phase but fence
evidence) writes no service audit record; the primary logs its
establishment as `RDB-LOG-0313` and its end as `RDB-LOG-0314` (see
[Troubleshooting](TROUBLESHOOTING.md#member-stream-records)). Until then every member stream
is answered `unavailable`, and each member keeps its store and retries at
the bounded replication backoff; it neither crosses nor rebuilds. A ready
primary then answers each member from its own history:

- A member whose store ends exactly where the new history begins is sent
  that first entry alone, and crosses in place as described above.
- A member whose store ends earlier in the history the new primary forked
  from, such as a voter that was stopped behind its peers, is answered
  `behind_fork_anchor`. It logs `RDB-LOG-0309` once with `retry` `false`,
  then rebuilds itself from the new primary under the registration the
  primary wrote at its anchor, with no operator step: the rebuild is
  transferred into a sibling store and swapped in only after it validates
  and the member checks that its old store is a prefix of the new history.
  It logs `RDB-LOG-0310` once it re-attaches. A rebuild that is interrupted
  resumes at the next start.
- A member whose store holds writes past the point the new history forked
  from is answered from the policy that designated its epoch. When every
  epoch from the fork point to the member's own was designated under quorum
  acknowledgement, no write past the fork point was released, so the new
  primary first commits one audited suffix receipt naming the member, the
  fork point and the range, and then answers `truncate_suffix`. The member
  logs `RDB-LOG-0309` once with `retry` `false`, discards exactly that
  range, in place when the range holds no write and otherwise by a rebuild
  from the new primary under the receipt, and logs `RDB-LOG-0310` once it
  re-attaches. A start killed at any step resumes under the same receipt;
  a second open commits no second receipt. Otherwise, as under local
  acknowledgement, it is answered `history_diverged`: it keeps its store,
  writes nothing and reopens at the bounded replication backoff. Accept the
  loss with `riffdb follower rebootstrap` (see
  [Rejoining a diverged member](#rejoining-a-diverged-member)), or remove it
  and add it again.
- A member whose store is of another history of this database is answered `foreign_lineage`. (A store
  of another database is refused `authorization_denied` by the
  database-scoped replication credential, and one of another catalog
  `unsupported_catalog`, before any history is compared.) It keeps its store, stops replicating and logs
  `RDB-LOG-0309` at once with `retry` `false`; it neither crosses nor
  rebuilds. Remove it and add it again.

The primary that the failover replaced rejoins the same way. From the moment
its control plane applies the designation of another node, at start or while
it runs, it admits no write, releases no result and writes nothing to its
store. It closes its primary service and asks the new primary, under its own
membership registration, as any member does, retrying at a bounded backoff
while the new primary is not ready; until it re-attaches it serves no read.
At the fork point it converts its store in place into an attached follower,
keeping the store's identity, with no rebuild. Behind it, or past it, it is
rebuilt or discards its range as described above. Restarted later, it starts
as the follower it became, whatever its configuration's role.

Under a quorum policy with too few re-attached members, writes are admitted
but not released.

## Rejoining a diverged member

A member answered `history_diverged` holds writes past the fork point that
may have been acknowledged and that the new primary does not have. To keep
the member and accept the loss of those writes, run on the designated
primary:

```bash
riffdb follower rebootstrap 1
```

The argument is the member's node id from `riffdb cluster status`. The
primary records one audited accepted-loss permission for the node, under
your principal and request id, and answers the cluster status. A member has
at most one outstanding permission: a retry under the same request id
answers as done, another request is refused `cluster_change_in_progress`,
and a request id reused for another node is refused
as idempotency-key reuse (`RDB-COMMAND-0101`) with nothing written.
The member's next open past the fork point consumes the permission in the
same transaction as its suffix receipt, which records the accepted loss. The
member then discards its range, rebuilds whole from the designated primary
(in place when the range holds no write), and re-attaches. The permission
cannot discard anything by itself.

A permission survives a restart of the designated primary, and a switchover
that does not complete: the hand-off record keeps it, whether the primary
reverts the hand-off or is designated again. It lapses when it is consumed,
when another node is designated by a failover or a switchover, or when the
member leaves the membership. There is no revoke command: remove
the member to revoke it. A permission that lapsed at a switchover is not
carried to the target: run `follower rebootstrap` on the new primary. A retry
there under the original request id records the permission again and answers
as done; it never reports a permission the new primary does not hold.

It needs the same administrative authority as every cluster change, and is
refused to application roles. A follower answers `follower_mode`. The
designated primary itself is refused `cluster_removes_designated_primary`,
and a node id that is not a member `cluster_unknown_member`.

## Elections and a database that does not serve

A member stands for election only while its database serves. Offline
maintenance, a restart, a rebuild, a promotion or a demotion takes the
database out of service; until it serves again the member starts no election
and refuses a leadership transfer, but still votes, acknowledges the leader
and answers its peers. A restarted former leader starts as a follower and
leads again only at a higher term.

A leader transfers leadership only to a voter that answered a frontier
report in its term. A leader whose own database stops serving keeps its
term; if its database has not served again within the lease duration L, it
transfers to the most advanced voter that reports in its term, and with none
it keeps its term and asks again. So a node whose database does not serve
never becomes leader, and terms move only when a leader really fails.

## Designating a primary by hand

When the cluster cannot designate a primary on its own, for example because
automatic failover is off or the lost primary acknowledged writes under local
acknowledgement, the leader leaves the designation to an operator. Run
`cluster promote` on the control-plane leader:

```bash
riffdb cluster promote --target 2
riffdb cluster promote --target 2 --accept-loss
```

The target must be a voter, and its frontier must rank highest among the
reports of a live majority of every voter configuration. A leader that is not
the target hands leadership to it and answers `cluster_not_leader`: run the
command again on the target. When the designation could discard writes a
primary acknowledged under local acknowledgement, it is refused with
`cluster_loss_not_accepted` until you repeat it with `--accept-loss`. The
designation then records the accepted loss.

On the leader, whose database is still a follower, `cluster promote` is the
only `ChangeCluster` change served. It needs the same administrative
authority as every cluster change, and it appends no service audit there.
The promotion's own receipt in the store names your principal and the gRPC
ingress. Every other change, and `cluster status`, answers `follower_mode`
on a follower.

Once a primary is designated in the term, a repeat for the same target
returns the status unchanged, and any other target is refused with
`cluster_designated`. A refused promotion writes nothing.

## Handing the primary role to another voter

To move the primary role without losing a write, for example before
maintenance on the primary's machine, run `cluster switchover` on the
designated primary:

```bash
riffdb cluster switchover --target 2
```

The target must be another voter, and no membership change may be in
progress. The target must also be attached: the primary holds an
established member stream from it. A target that is not attached is refused
`cluster_target_behind` at once. For an attached target the primary first
waits at most the lease duration L, still serving writes and reads, until
the target has acknowledged the primary's durable tail as it stood when the
wait began, on any of its member streams; a target that does not catch up
within L is refused `cluster_target_behind`. Either way nothing has closed,
so writes and reads are never paused for a target that cannot catch up.
Once the target has caught up, the primary checks again that it leads, that
the target is still a voter and that no membership change is in progress,
and then:

1. closes writes and reads and drains its in-flight commits, so its
   history ends at a hand-off position;
2. waits at most the lease duration L until the target has acknowledged
   that position;
3. records the hand-off in its store, which writes no history;
4. transfers control-plane leadership to the target, and answers the status
   once the target's designation is applied, or after L as it stands.

The target, leading with a frontier equal to the primary's recorded
hand-off, designates itself and promotes in place: it continues the same
history incarnation, so every write released before the switchover is on it,
and no write is accepted as lost. The former primary admits no write from
the moment it closes, applies the target's designation, and rejoins as a
follower at the next position, converting its store in place with no
rebuild.

While writes and reads are closed for the hand-off, the primary still
serves its members' replication streams, so a target whose stream ends
during the wait reopens it and acknowledges. A target that has not
acknowledged the hand-off position within L is refused with
`cluster_target_behind`. Nothing is recorded, and the primary reopens writes
and reads before it answers; check the target's replication and retry. For L
after such a reopening, the primary closes for no switchover: one sent in
that window is refused `cluster_target_behind` at once, so retries cannot
keep writes paused. If the
leadership transfer fails after the hand-off is recorded, and the primary
still leads its term with no later designation, it reverts the hand-off in
one durable transaction, keeping any accepted-loss permissions, reopens
writes and reads, and answers `StorageUnavailable`; retry the switchover.
Once another designation is applied or observed it never reverts: it returns
to service only when a leader designates it again, or rejoins the target as a
follower. While the hand-off is recorded and not yet reverted,
`cluster status` and a switchover retry are still served. A member that opens
the former primary's history at a position past the hand-off is refused
`history_diverged`. The command is replayable by its request id;
a retry once the target is designated returns its status unchanged, and a
request id reused with another target, or for any other cluster change, is
refused as idempotency-key reuse (`RDB-COMMAND-0101`) with nothing written.

Run it with the same administrative authority as every cluster change.
Application roles are refused, and a member that is not the designated
primary answers `cluster_not_leader`. If the primary stops during the
command, the cluster recovers on its own: a primary that stopped before the
record is designated again, and one that stopped after it either is
designated again or rejoins the target as a follower.

## Changing the policy

```bash
riffdb cluster policy --mode quorum --acknowledgement-count 1 --auto-failover
riffdb cluster policy --mode local
```

The policy cannot change while a membership change is in progress.

## Out-of-band rollback detection

Restoring a live control-plane member's files from a filesystem, volume, or
virtual-machine snapshot breaks Raft safety: a rolled-back voter could forget a
vote it already cast or a write it already acknowledged. RiffDB detects this
out-of-band rollback on single-disk deployments with no second volume or
external coordinator, using two layers:

1. **Same-disk external counter (`<backup_root>/.maintenance/control-rollback.v1`):**
   every durable control-store mutation (vote, log append, or snapshot install)
   increments a monotonic counter inside the control store and mirrors it into
   `control-rollback.v1`, along with the member's durable acknowledged tail at
   frontier reports and clean shutdown. If the database directory is restored
   from an older copy while `<backup_root>/.maintenance/` remains intact, start
   is refused immediately with `control_plane_rollback_detected` even when peers
   are offline.
2. **Peer-held high-water marks (`RollbackCheck`):** every voter durably tracks,
   per cluster member, the highest rollback counter, vote term, and
   acknowledged data-plane position it has observed from that member, and
   propagates those marks on leader appends and snapshots. Before a multi-voter
   member votes, acknowledges, or serves, it checks with its peer voters via
   `RollbackCheck`. If a whole-node or VM snapshot rolled back both the data
   directory and `<backup_root>`, any peer holding a higher mark (or reporting
   the member removed) refuses the node. The member writes a durable quarantine
   marker (`<backup_root>/.maintenance/control-rollback-quarantine.v1`) and
   exits with `control_plane_rollback_detected`.

There is no command or configuration option to override a detected rollback.
To recover the host, provision an empty data directory and backup root, add the
new node as a learner, and replace the rolled-back voter:

```bash
riffdb cluster member add --member-endpoint <url> --tls-identity <name> --join-file <path>
riffdb cluster member replace --voter <rolled-back-id> --learner <new-id>
```

## Refusals

| Code | Meaning |
|---|---|
| `cluster_not_configured` | This node hosts no control plane. |
| `cluster_not_leader` | This node is not the control-plane leader. |
| `cluster_change_in_progress` | Another membership change is in progress. |
| `cluster_already_member` | The node is already a member. |
| `cluster_invalid_record` | The endpoint or TLS identity is not acceptable. |
| `cluster_unknown_member` | No member has that node id. |
| `cluster_not_learner` | Only a learner can be promoted. |
| `cluster_not_voter` | The node named as the voter is not one. |
| `cluster_learner_behind` | The learner has not caught up. |
| `cluster_removes_designated_primary` | The change would drop the designated primary. |
| `cluster_acknowledgement_out_of_range` | The acknowledgement count does not fit the voters. |
| `cluster_limit_exceeded` | The change exceeds the member limit. |
| `cluster_cutover_unsettled` | An open contract cutover could not be settled. |
| `cluster_barrier_not_covered` | The proposed voters did not cover the barrier target in time. |
| `cluster_invalid_policy` | The policy is malformed, such as quorum mode with a count of 0. |
| `cluster_already_initialised` | `cluster init` on a node that already holds a control store. |
| `cluster_no_designee` | `cluster status --join-file` while no primary is designated; retry once one is. |
| `cluster_designated` | A primary is already designated in this term. |
| `cluster_no_majority` | Frontier reports from a majority of every voter configuration could not be collected; nothing was written. |
| `cluster_target_not_frontier` | Another voter's frontier ranks above the target's; nothing was written. |
| `cluster_target_behind` | `cluster switchover`'s target was not attached by an established member stream, did not catch up with the primary's tail within the lease duration, or did not acknowledge the primary's drained position within the lease duration, or a switchover had reverted less than the lease duration before; nothing was written and the primary serves again. |
| `cluster_loss_not_accepted` | The promotion could lose writes acknowledged under local acknowledgement; repeat with `--accept-loss`. |

A change that runs out of time or loses its connection has an unknown
outcome. Read `riffdb cluster status` before you retry it.
