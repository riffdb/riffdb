# Control-Plane Promotion

> **Release status.** This release cannot configure a Raft control plane
> (see [Follower Registration and Retirement](FOLLOWER-ADMINISTRATION.md#primary-fencing-promotion-and-quorum-durability)).
> This page describes how promotion behaves once a control plane is
> configured. It is written for operators who read audit trails and error
> payloads. Without a control plane, nothing on this page applies:
> promotion is the operator-driven fence and `riffdb follower promote`.

## Who promotes

With a control plane configured, the control plane decides which follower
becomes primary. It commits a `Fork` designation that names that follower,
a new leadership epoch E, the follower's durable head as the anchor, and
every frontier report the decision used. The named follower then promotes
itself. It reads no fence record from the old primary, and no operator
capability is involved.

The follower promotes only when every one of these checks passes:

- The latest applied designation names this node, is a `Fork` at E, and
  accepts no loss.
- The database and cluster are the ones the control store was initialised
  for.
- The drained store's tail is exactly the designation's anchor.
- Its persisted vote still maps to E. This check runs under the lock that
  orders frontier reports. From that check until the cutover commits or
  fails closed, the node serves no frontier report.

The promoted primary publishes exactly epoch E with a new history
incarnation. Its application RPO is 0: the anchor is the drained head
itself.

## Projection sources and re-attachment

Across both `Fork` failovers and `Continue` switchovers, the promoted primary
preserves inherited authoritative V3 projection sources verbatim without
rewriting their source identifiers (`ADR-0392`). On a `Fork` promotion,
`<db>.derived` is rebound to the new `history_incarnation` and the promoted
primary's source worker allocates new projection sources starting at ordinal `1`
in the new incarnation; on a `Continue` switchover, it continues allocating
higher ordinals in the unchanged incarnation. After promotion and across
subsequent restarts, the promoted primary advances retention pruning on its own
and seeds fresh followers from its authoritative projection sources plus
retained tail. When a deposed primary re-attaches after a prune — whether by
switchover at `S_handoff + 1`, prefix resume across a `Fork` anchor, or suffix
truncation — it rebinds or rebuilds `<db>.derived` automatically without
re-bootstrapping its data volume and acknowledges replication once caught up.

## Audit provenance

A designation promotion is audited like an operator promotion. Its attempt
and receipt carry:

- **Principal:** the fixed service principal `riffdb-control-plane`, with
  actor kind `Service` and a capability id minted for that attempt.
- **Ingress:** `control_plane`. Operator requests never arrive with this
  ingress. Metrics show it as the `ingress="control_plane"` label.
- **Evidence:** the promotion record and the external promotion receipt
  (version 3) carry the cluster id, the designee, the epoch, and every
  frontier report the designation used.

Restart and recovery check this evidence against itself and against the
store. They never read the control store.

## Restart and idempotency

If a node restarts partway through a designation promotion, it decides
what to do before its control plane serves any report:

- **Before `CutoverPending`.** The attempt is closed as failed, and the
  follower starts at its anchor. A later control-plane term designates it
  again.
- **At `CutoverPending`.** The cutover is completed from the frozen record.
  A second restart reconciles the same single Promotion.
- **Partial facts.** The attempt is refused as corrupt, and the daemon does
  not start. This covers an attempt that shows only some of the
  control-plane facts: the request convention, the service principal, and
  the `control_plane` ingress. Such an attempt is never routed to the
  operator retry path.

A node runs one promotion attempt at a time, so one designation yields at
most one Promotion.

## Operator promotion under a control plane

While a control plane is configured, `riffdb follower promote` is refused
before drain unless it is a lossless switchover, and the follower stays
intact. The refusal is an `authorization_denied` error that also carries a
closed operator remedy. See
[Errors and Outcomes](../reference/ERRORS.md#operator-remedies):

```json
{"type":"public","code":"authorization_denied", "...": "...",
 "remedy":"use_control_plane_promotion","fix":"riffdb cluster promote --target"}
```

The human output ends with `fix: riffdb cluster promote --target`. That
command asks the control plane to designate a target. This release does
not ship it yet.

One more refusal applies with or without a control plane. A request whose
fence operation id equals its own operation id is denied and audited. That
pairing is reserved for control-plane designations.
