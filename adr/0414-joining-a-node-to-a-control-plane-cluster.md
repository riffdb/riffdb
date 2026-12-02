---
adr: "0414"
title: Joining A Node To A Control-Plane Cluster
status: accepted
tier: guarantee
date: 2026-11-30
accepted: 2026-11-30
acceptance: 'maintainer, in session, 2026-11-30: exact text accepted as it stands at bab144c02; Amendment 1 accepted in session, 2026-12-01, exact text as it stands at 049b20302; Amendment 2 accepted in session, 2026-12-01, exact text as it stands at b5c70bf27; Amendment 3 accepted in session, 2026-12-01, exact text as it stands at 7c412ae7e; Amendment 4 accepted in session, 2026-12-02, exact text as it stands at 5db490ea4'
requires: [ADR-0387, ADR-0393, ADR-0410]
amends:
  - ADR-0387 decision 11 and annex 4.5, by decisions 1, 4 and 5 here.
  - ADR-0393 decisions 5 and 12, by decisions 1 to 3 here.
  - ADR-0410 decision 4, by decision 2 here.
  - SPEC CPC-025, and new CPC-030 (decision 8).
  - ADR-0410 Amendment 4 decisions 4 and 6, Amendment 3 decision 1 here, and SPEC CPC-030 (Amendment 4 decisions 2, 4 and 7, proposed).
supersedes: []
requirements: [CPC-018, CPC-023, CPC-024, CPC-025, CPC-030]
packages: [WP-984]
# The planned proof is registered at acceptance as pending requirement CPC-030,
# owned by WP-984 and worded in decision 8, until it lands.
# Amendment 4's proofs, listed in its decision 9 and tagged CPC-030, become
# obligations once they exist:
# an_empty_joiner_retries_while_members_have_not_applied_the_new_designation and
# a_restarted_member_answers_unavailable_until_a_leader_reaches_it.
obligations: []
review_triggers:
  - A node id or registration hold is chosen by an operator, by the joiner, or from anything but operating-system entropy on the designated primary at `member add` (or the initialising node at `cluster init`).
  - A control store becomes visible at its final path without its identity and its seed or initial membership, or a node opens a store holding neither an applied nor an initial membership nor a seed.
  - A join file, token or any other secret grants membership, or a node is served as a member without a member leaf valid for the identity `member add` recorded.
  - A node with a primary store, or a store of another node or cluster id, starts with a join file, or a joining node admits an application write or serves a read before it is designated.
  - The member add command answers success before the learner's hold is registered by the control-plane registration intent, or that hold is registered through a capability-checked request.
  - A cluster join command, a membership-pull RPC or a join address list is added.
  - Under Amendment 4, a member answers a member stream as the designee or as `NOT_DESIGNEE` without a current leader contact in its vote's term or with a designation made in an earlier term, an OpenRaft type leaves riffdb-replication for the check, or a joiner treats a round with an `UNAVAILABLE` answer as showing its file stale.
---
# ADR-0414: Joining A Node To A Control-Plane Cluster

## Context

`riffdb cluster init` forms a one-voter cluster, but no production node can
join it. Read at 66ebae46f (`wp984-cont`, after b54a00ca5), paths under
`crates/riffdb-server/src/` unless named:

- `init` samples the cluster id (`control_plane_host.rs:326`); `cluster
  member add` requires `--node-id` (`crates/riffdb-cli/src/cli.rs:1633-1637`),
  which the joiner mints when it creates its control store
  (`control_plane_host.rs:231-241`, `:1006`); creating the store needs the
  cluster id (`crates/riffdb-storage-redb/src/maintenance/store.rs:594-598`,
  `control_plane_host.rs:1002-1005`), which only `member add` output carries.
- ADR-0393 decision 5 (`adr/0393-…md:99-100`) and SPEC `CPC-025`
  (`SPEC.md:1794`) fix that order. ADR-0393 decision 12 (`:176`) names an
  initial-membership configuration, but the public section has no such key
  (`config_control_plane.rs:113-123`) and production settings set
  `node_entropy`, `cluster_id` and `initial` to `None`
  (`control_plane_host.rs:906-910`). Only the fixture joins, presetting both
  from `RIFFDB_TEST_CONTROL_*` (`:1618-1628`, `:1654`); the handbook says "a
  production cluster has one voter" (`docs/operations/CONTROL-PLANE-CONFIGURATION.md:8-11`).
- The annex 4.5 join marker
  (`docs/architecture/CONTROL-PLANE-CONSENSUS-PENDING-REQUIREMENTS.md:479-481`)
  appears nowhere under `crates/`, `tests/`, `scripts/` or `clients/`, on
  `main` or `wp984-cont`.
- **No hold.** `member add` and `init` record no registration hold
  (`cluster_administration.rs:440`, `control_plane_host.rs:916`), and the
  quorum and registration paths skip holdless members (`:517`, `:792`), so
  ADR-0410 decision 4 and `CPC-024` have nothing to register or bind.
- **Empty-store hazard.** Store creation is atomic through a staging file
  (`crates/riffdb-storage-redb/src/control_store.rs:260-266`), but `init`
  seeds after publishing (`control_plane_host.rs:327`, `:343`). A crash
  between leaves an unseeded store that `init` refuses as
  `cluster_already_initialised` (`:299-300`, `:329-333`) and the next start
  opens as it stands (`:995-998`).

The maintainer asked for industry practice kept simple. In etcd, `member add`
assigns the member's id and prints the membership; the new member starts from
its configuration with an empty data directory and peer TLS, and no token.

## Decision

1. **The cluster mints the identity.** `member add` takes only
   `--member-endpoint` and `--tls-identity`, no `--node-id`. The designated
   primary draws the new member's node id (nonzero 64 bits) and registration
   hold (nonzero 16 bytes) from OS entropy through riffdb-server's ADR-0018
   `getrandom` ownership, redrawing (bounded) on zero or on a value a current
   member records, and writes both into the learner's `AddLearner` record.
   The joiner never mints an id. `cluster init` mints its node id, the
   cluster id and now its own hold.
2. **The learner's hold is registered before `member add` answers.** After
   applying the `AddLearner` entry, the designated primary registers the hold
   through ADR-0410 Amendment 1's control-plane registration intent, under
   that amendment's authorization, then answers. A refusal means it lost its
   designation or store: `member add` answers `OutcomeUnknown` and the next
   designation registers the hold under ADR-0410 decision 4. Operator
   `RegisterFollower` is not used.
3. **The join file.** `member add --join-file <path>` writes it, and
   `cluster status --join-file <path>` writes the same document for the
   current membership: versioned JSON `riffdb.cluster-join/v1` with the
   cluster id and every member's node id, endpoint, TLS identity, hold and
   role, at most 64 KiB and `MAX_CONTROL_MEMBERS_V1` records, no secret. The
   joiner names it as `join_file = "<absolute path>"` in
   `[server.replication.control_plane]`, ADR-0393 decision 12's initial
   membership; Helm mounts it from a values-named Secret or ConfigMap.
4. **Start order on a joiner.** Any failure refuses start as
   `RDB-CONFIG-0001` with a remedy and changes nothing.
   - (a) **Find this node in the file.** The file must parse and must record
     exactly one member whose TLS identity equals `tls_identity` and whose
     endpoint equals `endpoint`. That record gives this node's id and hold.
   - (b) **Check the data directory.** It must hold no database store, or a
     follower store. A primary store is refused: it may hold writes outside
     the cluster.
   - (c) **Create the control store.** If none exists, it is created with the
     file's node id and cluster id. Its first transaction also writes the file
     as `ControlInitialMembershipV1`. Both are written under the existing
     staging name and then published by a hard link, so a store never appears
     without its initial membership.
   - (d) **Write the join marker** `<backup_root>/.maintenance/control-join.v1`
     (node id, cluster id, CRC), fsynced, only after the store is durable.
   - (e) **Start the plane.** It binds under ADR-0393 decision 5. When the
     node first applies a membership that records it, that transaction deletes
     the initial membership.
   - (f) **Catch up.** The learner reads the designee from its applied state.
     Under its hold it bootstraps an empty directory from the designee, or
     re-attaches or rebuilds by ADR-0387 decision 10 and ADR-0410 decisions 1
     to 3, streaming as a member under ADR-0393 decisions 7 and 8. A learner
     never admits a write or serves a read, because it holds no designation
     (ADR-0387 decision 5).
   - (g) **Promote.** The operator runs `cluster member promote` after the
     learner catches up; until then promotion is refused as
     `cluster_learner_behind`.
5. **A crash at any step is safe or resumable.**
   - **Before (c) publishes:** only a staging file exists. The next start
     removes it and repeats (c) with the same ids from the same file, so a
     retry is deterministic.
   - **After (c), before (d):** a store with a valid identity and no marker.
     The next start writes the marker from the store's identity and continues.
   - **After (d), before the node applies membership:** a restart re-reads the
     file. If the file's cluster id and own node id equal the store's, the
     stored initial membership is replaced (ADR-0393 decision 5). Otherwise
     start is refused.
   - **After the node applies membership:** the store governs; `join_file`
     is not read and may be removed. A marker without a store, or a store of
     another identity, refuses start as annex 4.5 states.
   - **`cluster init`:** it writes its identity, membership and `ClusterInit`
     in the store's first transaction, through the same staging, then the
     marker. An unseeded store can therefore no longer exist, and the second
     seeding step is removed.
   - A store with no seed, initial or applied membership (only an earlier
     build makes one) is refused at start as corrupt; no conversion, pre-1.0.
6. **Membership authority.** The operator authorizes a join by running the
   audited `member add` under the operator capability. That command records
   the joiner's identity. The joiner proves it is that member only by peer
   mTLS: a leaf from the member CA that is valid for the recorded identity
   (ADR-0393 decisions 3 to 5), together with the replication credential
   (NET-004). The join file is public data. A node holding the file without
   that leaf is refused as `NOT_MEMBER`. A file for another cluster fails at
   (a) or (c). No join token exists.
7. **Text.** The acceptance commit changes SPEC `CPC-025` from "`member add`
   MUST take the node id the joiner's control store minted and MUST output"
   to "`member add` MUST mint the new member's node id and registration hold
   on the designated primary and MUST output". It adds `CPC-030` (decision
   8). It also rewrites the first sentence of annex 4.5 to: "`cluster init`,
   and a joiner's first start from its join file, write a join marker …
   after the control store, created with its seed or initial membership in
   its first transaction, is durable; a store without a marker gains one
   from its identity".
8. **`CPC-030`:** "A node MUST join a control-plane cluster only by starting
   with the join file that `member add` or `cluster status` wrote. `member
   add` MUST mint the joiner's node id and registration hold on the designated
   primary from operating-system entropy, and MUST register that hold through
   the control-plane registration intent before it answers. A control store
   MUST become visible only with its identity and its seed or initial
   membership. A joiner MUST complete or resume after a kill at any start
   step with the same identity, and MUST refuse start with a primary store or
   with a store or marker of another identity. A join MUST be authorized only
   by `member add` and the member leaf, never by the join file."
9. **Package.** WP-984 owns this record. Its acceptance commit adds
   `CPC-030` and these deliverables to WP-984 by a plan scope edit.

### Amendment 1: the join file names the designated primary (accepted 2026-12-01)

WP-984 found that step 4(f) cannot run as written on an empty directory. A
learner's control plane authenticates every incoming control RPC with a
bearer credential and the replication permission (ADR-0393 decision 4(c) and
(d)). Both are checked against the database's capability store, which an
empty directory does not have until it bootstraps. So the learner cannot apply
the leader's appends, and cannot learn the designee from applied state, before
its first bootstrap. Its first source has to come from somewhere else.

1. **The file names the designee.** `riffdb.cluster-join/v1` gains
   `designated_node_id`: the node designated when the file is written.
   `member add` runs on the designated primary, so it names itself;
   `cluster status --join-file` names the current designee, or refuses with
   `cluster_no_designee` if none is applied. No address list is added: the
   designee is one of the member records the file already carries.
2. **First bootstrap only.** Step 4(f), for an empty directory, bootstraps
   from the named member's endpoint and TLS identity, under the node's hold,
   streaming as a member (ADR-0393 decisions 7 and 8). A node that already
   holds a store resolves its source from that store's applied designation,
   as 4(f) states, and never reads the field.
3. **A stale file fails closed.** If the named node is no longer the
   designee, it refuses the member bootstrap as a non-primary already does.
   The joiner refuses start as `RDB-CONFIG-0001`, naming the remedy:
   regenerate the file with `cluster status --join-file` and start again.
   It changes nothing on disk beyond steps (c) and (d), which a retry with
   the new file reuses (decision 5).
4. **After bootstrap the plane governs.** Once the store exists the control
   plane authenticates as ADR-0393 states, applies the leader's appends, and
   the node follows the applied designation (ADR-0387 decision 10). A
   `[server.replication_source]` section on a control-plane node is refused
   at start as `RDB-CONFIG-0001`.
5. **Unchanged.** No control RPC is authenticated by leaf alone, no secret
   enters the file, and the file still grants nothing: the member leaf and
   the hold `member add` recorded are what the source checks.

### Amendment 2: the join file names the database lineage (accepted 2026-12-01)

An empty-directory joiner's first bootstrap must name the database id,
history incarnation and leadership epoch: the source refuses incarnation 0
and epoch 0 as `INVALID_POSITION`, and another database or incarnation as
`FOREIGN_LINEAGE`. ADR-0403 decision 6 already lets the epoch be low: the
source serves a request lineage that continues into its manifest's, and the
follower takes the real epoch from the manifest fence. Nothing on an empty
joiner holds the database id or the incarnation.

1. **The file carries them.** `riffdb.cluster-join/v1` gains `database_id`
   and `history_incarnation`, read from the writer's own store when the file
   is written. Neither is a secret, and neither grants anything.
2. **First bootstrap only.** An empty-directory joiner names them, with
   epoch 1, in its first bootstrap request to the designee Amendment 1
   names, and adopts the manifest fence's lineage (ADR-0403 decision 6). A
   node that holds a store uses its store's lineage and never reads them.
3. **A stale file fails closed.** A file whose incarnation the source no
   longer serves is refused as `FOREIGN_LINEAGE`. The joiner refuses start as
   `RDB-CONFIG-0001` with Amendment 1's remedy: regenerate the file and start
   again.
4. **Unchanged.** `StreamChangelogRequest` and its validation rules do not
   change; no lineage is configured.

### Amendment 3: a node that is not the designee says so (accepted 2026-12-01)

Amendment 1 decision 3 assumed a former designee refuses a member bootstrap
"as a non-primary already does". It does not: a node whose lifecycle admits no
replication answers `StreamChangelog` as `UNAVAILABLE` (`service_not_ready`),
which a joiner cannot tell from a primary that is down, so a joiner whose file
names a former designee retries forever. Raft followers answer a client with
"not leader"; this does the same.

1. **A typed refusal.** A control-plane member that is not the applied
   designee answers a `StreamChangelog` open on its cluster listener, after
   the member binding of ADR-0393 decision 4(e), with the new
   `ReplicationRefusal` value `NOT_DESIGNEE`. It names no other node and no
   endpoint. A node still starting, or one whose plane has applied no
   designation, keeps answering `UNAVAILABLE`.
2. **The joiner refuses start.** On its first bootstrap an empty-directory
   joiner that receives `NOT_DESIGNEE` refuses start as `RDB-CONFIG-0001`
   with Amendment 1 decision 3's remedy. `UNAVAILABLE` is still retried.
3. **A member re-resolves.** A member or learner that already holds a store
   and receives `NOT_DESIGNEE` re-reads its applied designation and opens to
   the designee it names (ADR-0387 decision 10); it never fails start for it.
4. **Encoding.** The new refusal value is the next free `ReplicationRefusal`
   number at implementation. Clients that do not know it treat it as an
   unknown refusal, which fails closed.

### Amendment 4: a member answers from its designation only while it knows the leader (accepted 2026-12-02)

WP-984 found on 2026-12-02 that an empty joiner refused start as
`JoinFileStale` (ADR-0410 Amendment 4 decision 6) from answers it got about
1.4 s after the designee restarted. The suspected cause is that members
answered from a designation they had not yet replaced. Amendment 3 decision 1
answers from the applied designation alone. A node can vote in a new term
before it applies that term's designation, and a restarted node holds its old
designation until a leader reaches it. A Raft follower names a leader to a
client only once that leader has contacted it in the current term; otherwise
it answers that no leader is known, and the client retries. etcd does the
same. This applies that rule.

1. **Knows the leader.** A member knows the current leader in its vote's term
   t when either of these holds:
   - It is that leader: OpenRaft state `Leader` with a committed vote of term
     t, and its data lease unexpired (ADR-0387 decision 7).
   - Its committed vote of term t names another node, and OpenRaft
     `last_leader_contact` [R] (0.10.1) is set. OpenRaft clears it at
     restart and on every vote change, and sets it when the node accepts an
     append or snapshot from that vote's leader. The contact is less than L
     old (`lease_duration_ms`, ADR-0387 decision 7). Heartbeats are at most
     L/4 apart.
   The binding publishes this from OpenRaft's metrics watch, as the authority
   cell does (ADR-0387 decision 5). It stores the leader's node id, t, and a
   deadline: contact time plus L on `CLOCK_BOOTTIME`, or its lease expiry
   for the leader itself. The check is atomic loads and one clock read.
2. **The rule.** A member answers a member stream on its cluster listener
   from its applied designation, as the designee or `NOT_DESIGNEE`, only
   while (a) it knows the current leader in its vote's term t, and (b) its
   applied latest `DesignatePrimary` was made in term t. ADR-0387 decision 4
   makes that designation's epoch the epoch base plus t, which its vote cell
   holds (decision 6a). Otherwise it answers `UNAVAILABLE`, as a member with
   no applied designation does: no leader is known, or its view is stale.
   This happens after the member binding of ADR-0393 decision 4(e). A node
   that fails the rule serves no tail, follower, bootstrap or attach stream,
   even if its view names itself. The answer writes nothing.
   `designee_standing` and the designee's member-stream readiness (ADR-0410
   Amendment 5 decision 1) both apply the rule at each open.
3. **Both cases are covered.** A member that voted in a new term but has not
   applied that term's designation fails (b). A restarted member has no
   leader contact until a leader reaches it, so it fails (a), even when its
   vote and designation are unchanged. A restarted former leader runs as a
   follower whose committed vote names itself. OpenRaft records no contact
   from itself, so it fails (a) until a new leader reaches it.
4. **`JoinFileStale`.** ADR-0410 Amendment 4 decision 6 keeps its form. A
   round shows the file stale only when every other member it records answers
   `NOT_DESIGNEE`, or the designee answers `FOREIGN_LINEAGE`. A round with any
   `UNAVAILABLE` answer is not such a round. The joiner moves on to the next
   member and retries after the round's backoff. A node that fails the rule
   never admits a joiner as designee, so it cannot give the `FOREIGN_LINEAGE`
   answer either.
5. **A member with a store.** Amendment 3 decision 3 is unchanged. On
   `UNAVAILABLE` such a member keeps its store and retries at its worker's
   backoff, re-reading its applied designation at each open (ADR-0410
   Amendment 5 decision 3).
6. **Liveness.** In a healthy cluster, (a) holds on every member within one
   heartbeat of an election or a restart, at most L/4. It keeps holding
   because each heartbeat renews the contact well inside L. (b) fails only
   from the new leader's election until it applies its own designation in its
   term. Without that designation no node admits writes (ADR-0387 decision
   5), and the designee would answer joiners `UNAVAILABLE` until it is ready
   anyway (ADR-0410 Amendment 5 decision 1). So the rule adds no window in
   which a joiner could otherwise proceed. It only replaces answers from an
   old view with retries. A member that keeps failing the rule answers
   `UNAVAILABLE` until it passes. That happens when it is partitioned from the
   leader or when there is no majority and so no designation. A joiner never
   concludes from that answer that its file is stale. It keeps retrying at the
   existing round backoff, 100 ms doubling to 2 s. After `STALL_PERIOD` (20 s)
   it writes `RDB-LOG-0309` with `retry=true` and reason `unavailable`,
   repeated every 60 s, which tells the operator to check `cluster status` and
   regenerate the file. No timer, count or give-up is added.
7. **Text.** The acceptance commit appends to SPEC `CPC-030`: "A member MUST
   answer a member stream as the designee or as `NOT_DESIGNEE` only while it
   knows the current leader in its persisted vote's term, as that leader
   while its data lease is unexpired or from that leader's contact within the
   lease duration since its last restart and vote change, and its applied latest designation was made in
   that term; otherwise it MUST answer `UNAVAILABLE`. A joiner MUST NOT treat
   a round with any `UNAVAILABLE` answer as showing its join file stale."
8. **Design tests.** Interface safety: no application, CLI, MCP, SDK,
   protocol or configuration surface changes, and no refusal value, field or
   setting is added. The answer is an existing retryable one. No caller or
   setting chooses it, and no node serves a member stream from a view it
   cannot confirm. No OpenRaft type leaves riffdb-replication (ADR-0387
   decision 2). Scale: atomic loads and one clock read per member-stream
   open, and one cell store per metrics update.
9. **Package and proofs.** WP-984 implements this amendment. Before the fix
   it confirms the cause with tracing. The proofs are real-daemon tests in
   `tests/replication_control_plane/`, RED on the unpatched build first and
   tagged `CPC-030`:
   - `an_empty_joiner_retries_while_members_have_not_applied_the_new_designation`.
     Three voters run, and a join file is written naming the designee. The
     designee is killed. A test hook holds the survivors' apply of the new
     `DesignatePrimary` entry, so their votes move to the new term while
     their applied designation still names the dead node. An empty joiner
     starts from the file. While the hold lasts past `STALL_PERIOD`, both
     survivors answer it `UNAVAILABLE`. The joiner does not refuse start, and
     it writes `RDB-LOG-0309` with `retry=true` and reason `unavailable`.
     After release it bootstraps from the new designee and attaches. RED:
     both survivors answer `NOT_DESIGNEE`, and the joiner refuses start as
     `JoinFileStale`.
   - `a_restarted_member_answers_unavailable_until_a_leader_reaches_it`.
     Three voters run. A non-designee voter is restarted while a test hook
     holds the leader's appends to it. Its member-stream opens are then
     answered `UNAVAILABLE` and never `NOT_DESIGNEE`, though its vote and
     applied designation are unchanged. After release it answers
     `NOT_DESIGNEE` within one heartbeat. RED: it answers `NOT_DESIGNEE`
     while held.

## Options considered

1. **Primary mints, joiner starts from a join file (chosen).** This is
   etcd's `member add` followed by `--initial-cluster-state existing`. It
   reuses the start-time initial-membership path the fixture already
   exercises. There is one operator step per side, and a retry is
   deterministic.
2. **The joiner mints its id first.** A store without a cluster, or a
   pending-identity file, plus a third step to read the id back. This adds a
   new crash state for no gain. Rejected.
3. **`riffdb cluster join <bundle>` sent to a running joiner.** The joiner
   would first run unjoined, as a standalone primary that admits writes
   (`control_plane_host.rs:983-988`), and need a restart afterwards. Rejected.
4. **A join token.** It is a copyable bearer secret (ADR-0393 option 5)
   that adds issuance, expiry and revocation. The member leaf already proves
   membership, so it adds no authority. Rejected.
5. **Join by address (Consul, CockroachDB).** This needs a membership-pull
   RPC, which ADR-0393 option 3 rejected. Rejected.

## Consequences

- A production cluster can grow past one voter. Every member added by
  command carries a hold that a new primary registers.
- `member add` loses `--node-id`, which changes the CLI and the
  `ChangeCluster` request. Nothing is converted, pre-1.0.
- Two nodes started from one join file with copies of one leaf share an
  identity, like a cloned data directory; the handbook forbids it, and
  ADR-0393's binding confines it to holders of that leaf.
- Deferred: starting the plane at `init` without a restart; automatic
  promotion.

## Standing design tests

- **Interface safety:** No application surface changes. No operator command
  or configuration names a node id, hold, epoch, term, vote or designation
  for a new member. No secret or token is introduced, and no path grants
  membership without the audited `member add` and a member leaf. Neither a
  join file nor a crash can produce an unseeded store, a second identity for
  one store, or a joiner that admits writes.
- **Scale:** The join file is bounded by 64 KiB and `MAX_CONTROL_MEMBERS_V1`.
  A join performs one store creation, one marker and one registration row
  per member.

## Checks

Real-daemon tests through the public configuration and CLI, with no
`RIFFDB_TEST_CONTROL_*` variable, each RED on the unpatched build first:

- `init`, then two `member add --join-file`, two joiners started from their
  files, then promote. The result is three voters that survive the loss of
  the primary.
- A kill at each joiner start step, and between `init`'s staging and
  publication, recovers to the same identity with no unseeded store.
- A joiner with a primary store, a foreign file or a foreign leaf is
  refused.
- Before the first write, every learner added by command has an audited
  control-plane registration.
