# Cluster Administration

A node takes part in a Raft control plane only when its configuration names
one; see [Control-Plane Configuration](CONTROL-PLANE-CONFIGURATION.md).
Without one, every `riffdb cluster` command answers
`cluster_not_configured` and changes nothing.

> **Release limit.** A joining node cannot yet be started from the output
> of `riffdb cluster member add`, so a production cluster has one voter.

A control plane's voters, learners and replication policy change only
through `riffdb cluster`. The commands call two administration RPCs,
`AdminService/GetClusterStatus` and `AdminService/ChangeCluster`. Both need
the operator capability, run on the primary, and are recorded in the
service audit like other administration. No MCP tool and no application SDK
call reaches them, and no request names an epoch, term, vote or
designation.

## Creating the cluster

```bash
riffdb cluster init
```

`cluster init` runs on a primary that is configured for a control plane and
holds no control store yet. It samples a new random cluster id from the
operating system, creates the node's control store, and commits a cluster
of one voter, this node, with the policy given (local acknowledgement by
default). It names the database and takes the store's current leadership
epoch as the cluster's epoch base. It answers with the new cluster in the
`cluster status` form, with no designated primary yet.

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
endpoint, TLS identity and role (`voter` or `learner`), whether a
membership change is in progress, the designated primary's node id, and the
policy (`mode`, `acknowledgement_count`, `auto_failover`).

## Changing the membership

```bash
riffdb cluster member add --node-id <id> --member-endpoint <url> --tls-identity <name>
riffdb cluster member promote --node-id <id>
riffdb cluster member remove --node-id <id>
riffdb cluster member replace --voter <id> --learner <id>
```

A new node always joins as a learner. A learner becomes a voter only when
it has caught up. Each change answers with the membership it produced, or a
typed refusal that changed nothing.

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

## Changing the policy

```bash
riffdb cluster policy --mode quorum --acknowledgement-count 1 --auto-failover
riffdb cluster policy --mode local
```

The policy cannot change while a membership change is in progress.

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

A change that runs out of time or loses its connection has an unknown
outcome. Read `riffdb cluster status` before you retry it.
