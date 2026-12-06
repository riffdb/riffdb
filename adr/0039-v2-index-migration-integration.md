# ADR-0039: V2 Index Migration Integration

- **Status:** Accepted
- **Obligations (WP-758):**
  - `OBL-0039-1` Source: `83b5de716e8dda5ae79b2f854c1594c1afe6dca9262743bfbabe07d5ea4aacd5`. Proof: `one_maximum_valid_row_and_replacement_fit_the_migration_page_bound`.
  - `OBL-0039-2` Source: `7f8639b9289fa53b0d79d83a4b237d7977a89754fd33b5bdab3709cd3462b194`. Proof: `service_comparison_matches_the_shared_semantic_oracle`, `service_comparison_preflight_proves_replay_mismatch_and_shared_authorization`.
  - `OBL-0039-4` Source: `8986cc3924eac55e745365b3c1532d38c98464a8da74093095fb3dc14c91456a`. Proof: `service_comparison_matches_the_shared_semantic_oracle`, `service_comparison_preflight_proves_replay_mismatch_and_shared_authorization`.

- **Struck obligations (WP-758):**
  - Source: `a847f8704188e3a6887eb0c046c55c7b7bf6611507f79d061a61fe12a62790fa`. Reason: The original catalog dependency exception has been superseded by ADR-0180 dependency inversion; retaining a proof of the retired edge would be misleading.
  - Source: `fd99a19a3a06bc56199a65b74c3fbd0144cd7c0b2543e5ed190ccda91b828950`. Reason: Historical WP-075 nested benchmark consumer reconciliation, completed before current V2 startup fixtures; it is not a new storage interface or a pending backend qualification.
  - Source: `7fa886ef56deeb83c4dbb5eaa6ec6be0856c62ef8034e3aedc924ac1a8767d2e`. Reason: Historical WP-075 nested benchmark consumer reconciliation, completed before current V2 startup fixtures; it is not a new storage interface or a pending backend qualification.
  - Source: `1a1732528bb9f61f08ca47bd7adf2c252f95f70ef8d51de3265647e61492e27b`. Reason: The extractor joined package cross-references to a decision-deadline or adjacent section; this is record-navigation or acceptance-order text, not an unimplemented obligation.
  - Source: `7f05cee9dee8703d2dabe4d5ef304c89b1c66278ad27f613cd4c7cae36c4602b`. Reason: Historical prerequisite or allocation checkpoint for an already implemented package; the original ordering instruction remains in the decision history and is not unfinished implementation work. Current identity and scope rules remain mandatory.
  - Source: `d7bce30af0eba3ca916e0dfa4395093e8f52b40138f27dc0b0606ec894eb4187`. Reason: Historical prerequisite or allocation checkpoint for an already implemented package; the original ordering instruction remains in the decision history and is not unfinished implementation work. Current identity and scope rules remain mandatory.
  - Source: `d8155e3692467a96eb879b069a1ce14ac67f5c54760891f112b3b5d2807faf16`. Reason: Withdrawn by ADR-0400: open-time index migration removed by ADR-0399.

- **Direction approved:** 2026-07-22
- **Exact text accepted:** 2026-07-22
- **Accepted:** 2026-07-22
- **Acceptance reference:** `21a8cfb`
- **Amendment 1 accepted:** maintainer, in session, 2026-12-05: exact text accepted as it stands at 6ec212f2e.
- **Amendment 2 accepted:** maintainer, in session, 2026-12-05: exact text accepted as it stands at 4871f6a35.
- **Amendment 3 accepted:** maintainer, in session, 2026-12-06: exact text accepted as it stands at 5b368e5fc.
- **Requires:** ADR-0004, ADR-0006, ADR-0007, ADR-0011, ADR-0016,
  ADR-0022, ADR-0023, ADR-0030, ADR-0035, and ADR-0038
- **Amends:** ADR-0004 pre-sequence capacity reservation,
  startup storage type-state, and crate ownership/dependency diagram for the
  narrow catalog-to-invariant edge; ADR-0006 and ADR-0022 durable schema-source
  and registry inventory; ADR-0023 checked derived-index capacity classification;
  ADR-0030 historical-evidence variant, ordering, charge, and coverage;
  ADR-0038 descriptor placement, startup migration integration, historical
  partition derivation, page-bound wording, and pre-sequence capacity-failure
  classification; SPEC Sections 5.2 and 5.3 crate dependency direction,
  Section 9.6 coordinator ordering and capacity result, Sections 10.1 and 10.6
  startup storage/recovery type-state, and Section 10.3 durable registry;
  and the affected WP-050 through WP-130 work-package deliverables
- **Decision deadline:** Before the `StoredIndexEntryV2` durable schema, codec,
  catalog migration derivation, or concrete-engine migration path merges, and
  before WP-130 completion and the P1 gate
- **Amended by:** ADR-0042, which seals catalog-owned migration instructions,
  completion, and the consuming driver; reduces storage API to semantic
  evidence and identity-only startup values; and gives each concrete backend
  one narrow migration-only catalog dependency

The human maintainer accepted this exact text and its ADR-only companion
reconciliation on 2026-07-22, with revision `21a8cfb` as the acceptance
reference.

## Context

ADR-0038 accepted the semantic destination: new writes use
`StoredIndexEntryV2`, V1 is a migration-only source, startup performs an
exclusive restartable migration, catalog derives exact historical partitions,
and storage owns exact compare-and-rewrite. Implementation exposed five details
that must be reconciled before those packages can merge independently.

First, adding `StoredIndexEntryV2` to the existing `application.proto` source
would change that file's descriptor. Because a durable record's schema hash is
computed from its source-info-stripped transitive descriptor closure, that
would change schema hashes for existing records whose closures contain
`application.proto`. Existing databases would then present tuples that the new
binary no longer recognizes even though those records did not change.

Second, migration needs each semantic V1 or V2 index row to remain inseparably
paired with its physical table key and exact canonical `StoredEnvelope` bytes.
A public constructor accepting those three independently would let an engine or
test accidentally authorize a rewrite using evidence that the durable codec
never proved belonged together.

Third, the exact historical partition is not encoded in a V1 row. Catalog must
select the row's retained historical bundle, decode the embedded entity key
under that bundle, and evaluate the owning aggregate's accepted
input-computable `partition_expression`. `riffdb-invariant` is the sole shared
implementation of checked expression semantics, while SPEC Section 5.2
currently lists only IR and storage API as `riffdb-catalog` dependencies.
Duplicating expression evaluation in catalog or moving IR interpretation into
storage would violate existing ownership.

Fourth, ADR-0038's phrase "each evidence or migration batch" can be read as
placing a 4 MiB ceiling on general historical evidence containing a contract
bundle. Existing bounds deliberately permit an individual immutable bundle to
exceed 4 MiB and give the general historical-evidence stream its separate
bound. The new 4 MiB ceiling is needed for complete index-row evidence and
migration batches, not as an implicit reduction of the accepted bundle bound.

Fifth, the V2 partition increases real envelope charges. One concrete aggregate
write-set limit can therefore be discovered by the WP-065 codec while the
candidate is still sequence-free. Its caller-visible classification must be
fixed without converting malformed durable data, a noncanonical encoding, a
schema mismatch, or an impossible retained-plan mismatch into transient
availability.

## Decision

### Isolate the V2 descriptor and split readable from writable registries

The new message is defined in exactly:

```text
proto/riffdb/storage/v1/index_v2.proto
```

The source uses package `riffdb.storage.v1`, imports the unchanged
`riffdb/storage/v1/application.proto`, and defines only the accepted
`StoredIndexEntryV2` payload:

```protobuf
message StoredIndexEntryV2 {
  bytes index_entry_key = 1;
  DurableKeySchemaBindingV1 schema_binding = 2;
  bytes canonical_covered_values = 3;
  bytes partition_key = 4;
}
```

`application.proto` and the other eight existing durable source files remain
byte-identical. The canonical descriptor closure and schema hash of every
existing registered payload, including `StoredIndexEntryV1`, must therefore be
byte-identical to the accepted 26-record fixtures. Only
`riffdb.storage.v1.StoredIndexEntryV2` receives a new closure and schema hash.

During migration the readable durable registry contains exactly 27 tuples: the
accepted 26 plus V2. The writable role registry contains exactly 26 entries:
the unchanged 25 non-index roles plus V2 in the current index-entry role. V1 is
readable only and has no current encoder or normal-write lookup. A registry
count is not allowed to stand in for these role assertions; tests must prove
the exact ordered FQNs, hashes, and readable/writable membership.

The outer `StoredEnvelope`, storage format version, physical secondary-index
table, and complete physical `IndexEntryKey` are unchanged.

### Bind migration row evidence at the durable codec boundary

WP-065 owns a process-local evidence value for one migration-scan row. It binds
all of the following as one checked unit:

- the exact physical secondary-index table key;
- the semantically decoded `StoredIndexEntryV1` or `StoredIndexEntryV2`; and
- the exact canonical registered `StoredEnvelope` bytes from which that row was
  decoded.

Its production constructor or factory is available only to the storage-owned
durable codec path. Construction proves the registered tuple, checksum, schema
hash, canonical wire form, semantic bounds, physical-key/record-key equality,
and V1-or-V2 variant before returning evidence. General storage consumers,
catalog, concrete engines, and tests cannot assemble production evidence from
independent values or substitute a re-encoding for the observed envelope.

This codec evidence proves only the canonical association among the physical
key bytes presented to the codec, the exact envelope bytes presented with that
key, and the decoded semantic row. It does not by itself claim that either byte
string came from a filesystem, table, transaction, or particular backend. The
sealed concrete-backend startup session owns that provenance: it reads the row
under its short transaction, invokes the private codec factory, and wraps the
result in a page bound to that backend, `DatabaseId`, `OpenSessionId`, and
continuation. No caller can attach that session origin after the fact.

The initial historical-evidence scan and the startup migration port both
produce this same codec evidence inside backend/session-bound pages. The
concrete backend may move it through its exclusive startup implementation, but
it does not interpret the row's contract IR. Catalog may inspect the checked
semantic fields needed for historical derivation and consume the canonical
association into one bounded migration instruction. The instruction is one of
exactly two closed variants:

- `V1Rewrite` binds the complete codec-checked expected V1 evidence (physical
  key, semantic row, and exact canonical envelope) and the exact derived
  semantic V2 post-image. The storage-owned codec remains the only producer of
  the canonical V2 replacement envelope.
- `V2Confirm` binds the complete codec-checked expected V2 evidence after
  catalog has proved its stored partition equals the historical derived
  partition. It authorizes no write.

There is no untyped instruction, catch-all variant, independently constructible
expected value, or instruction that omits the observed envelope association.
Both variants are process-local, session-bound, move-only values, not durable
proofs or general mutation requests.

The initial scan carries one checked row only as the new closed
`HistoricalSemanticEvidence::IndexMigrationRow` variant. That variant replaces,
and never accompanies, the former
`PersistedKey(IrOpaquePersistedKeyV1::IndexEntry)` item for the same physical
row. After this amendment a `PersistedKey` stream item is valid only for an
entity key or index-range prefix; the public index-entry evidence constructors
are removed or made codec-private. A backend emits exactly one migration-row
item for every physical V1 or V2 index row, and catalog counts and consumes it
exactly once while applying both the existing historical `KeySchema` check and
the format/derived-partition check. This initial pass records only whether any
V1 row was observed; it produces and retains no migration instruction or row
evidence after that item is consumed. Only the bounded migration rescan in the
linear port below produces a fresh checked row and exactly one instruction for
it. Catalog never consumes a second synthesized persisted-key item in either
pass.

The new variant remains in the existing `0x04` ordering domain. Its exact order
key is byte-for-byte the former persisted-index-key order key:

```text
0x04
|| u32_be(lineage_length) || lineage
|| u64_be(contract_version) || 32-byte bundle_hash
|| 0x02 || u32_be(index_id)
|| u32_be(index_entry_key_length) || index_entry_key
```

Physical-key/record-key equality makes that final key the checked physical key.
The capability-partition tag remains `0x05`; every entity, range-prefix, and
index-migration `0x04` item still precedes every capability-partition item. The
new item's checked general-page semantic charge is exactly
`1 + 4 + physical_key_length + 4 + canonical_envelope_length`, with every
addition checked. Its simultaneously enforced migration-row sub-bound counts
that same charge toward the independent 500-row/4-MiB ceiling. The semantic row
is a checked interpretation of those charged envelope bytes, not a second
chargeable stream item. Ordering, pagination, exact-end coverage, and charge
fixtures must reject an old-plus-new duplicate, a missing row, either version's
wrong discriminator, and any `0x04` item after `0x05`.

### Permit one narrow catalog-to-invariant dependency

`riffdb-catalog` may depend directly on `riffdb-invariant` only for pure,
bounded evaluation of the owning aggregate's historical
`partition_expression` while validating or migrating a checked historical
index row. Catalog remains responsible for exact historical bundle and schema
selection. `riffdb-invariant` remains responsible for expression semantics.

The evaluator receives only the selected immutable checked IR and already
schema-decoded canonical root-key values. This use performs no storage access,
network or filesystem I/O, clock read, entropy, process-global mutation,
callback, transaction access, command execution, or asynchronous operation. It
does not give catalog a runtime, commit-check, or storage-mutation role. There
is no reverse `riffdb-invariant` dependency on catalog and no new storage-to-IR
dependency.

For a retained entity key, catalog resolves the exact entity and its one
historical aggregate owner. It validates and decodes the complete entity key
under the retained `KeySchema`. The aggregate root's complete primary-key
schema supplies the required prefix length and types:

- for a root entity, that prefix is the complete root key;
- for a child entity, it is exactly the first root-key-component-count decoded
  child-key values; and
- for an index row, the same rule is applied to the complete embedded entity
  key after the outer index components and embedded key have both been consumed
  exactly.

Root component position `i` is bound to decoded prefix value `i`. Derivation
does not search child fields by name, read the entity payload or covered values,
use the active bundle, infer a join, or accept an incomplete/trailing key. The
accepted ADR-0016 compiler rule that child keys begin with the exact root schema
already proves matching names, types, and order; startup revalidates that rule
against the selected historical bundle. Catalog evaluates the aggregate key
plan's exact historical `partition_expression`, encodes its result under the
exact historical partition schema, and constructs the complete exact
`PartitionKey` for that aggregate.

For V1, the derived key becomes field 4 of the exact expected V2 post-image. For
V2, it must equal the stored field 4. A wrong owner, root prefix, schema,
lineage, version, bundle hash, expression result, stored partition, incomplete
consumption, or trailing byte is fatal historical corruption; it is never
repaired by guessing from current catalog state.

### Use a linear, session-bound migration port

The migration path remains an exclusive startup-only capability and is linear
by construction. It is not added to any operational storage trait.

1. One normal startup session completes the full structural and historical
   evidence streams to their backend-owned exact-end tokens. Storage and
   catalog independently record whether any checked V1 index row was observed.
   No operational or mutation port is released.
2. Consuming catalog validation returns exactly
   `CatalogHistoryOutcome::Ready(ValidatedCatalogHistory)` when the complete
   stream is V2-only, or
   `CatalogHistoryOutcome::MigrationRequired(CatalogIndexMigrationContext)`
   when at least one V1 was observed. The latter context is deliberately a
   non-readiness type: it has no conversion to `ValidatedCatalogHistory`, no
   current-recheck operation, and no operational accessor.
3. Consuming the storage session and both exact-end tokens returns exactly
   `StructuralOpenOutcome::Clean(StructurallyOpened)` when the backend observed
   no V1, or
   `StructuralOpenOutcome::MigrationRequired(ConcreteStartupIndexMigrationPort)`
   when it observed at least one V1. The concrete port privately implements the
   storage-API-owned identity-only `StartupIndexMigrationPort` contract, is
   bound to the same `DatabaseId` and `OpenSessionId`, and exposes no public
   page-read, point-read, apply, exact-end, or finish operation. The server may join only `Ready` with
   `Clean`, or consume both `MigrationRequired` values into the catalog-owned
   migration driver. Either crossed pair is an integrity failure. There is no
   public constructor, reusable authority, generic callback, fallback
   conversion, or parallel migration handle.
4. Inside the catalog-owned driver, the concrete backend scans V1 and V2
   physical index rows in strict physical-key order through short-lived read
   transactions. Each backend-private page binds codec evidence to the session
   and an explicit, strictly advancing continuation or exact end. Before
   admitting each row, the backend checked-adds both that row's exact
   evidence-page charge and its codec-proved conservative instruction/write-
   batch charge to separate page ledgers. It stops before the first row that
   would make either ledger exceed 500 rows or 4 MiB and uses a strictly
   advancing continuation whose next page begins with that unconsumed row. When rows remain,
   the one-maximum-row proof below requires every emitted page to contain at
   least one row; a backend may not paginate only against the smaller evidence
   charge and strand the required instruction batch. The sealed composition
   also provides a same-session bounded historical-bundle point-read path for
   the exact retained bundle reference of the current checked row; neither the
   catalog context nor the storage port alone gains the other layer's authority.
   The point-read consumes the linear driver into a one-bundle state. The backend
   opens a short read transaction,
   reads that one immutable bundle, closes the transaction, and only then
   passes its owned, canonically checked bytes to catalog. Catalog must consume
   that state into the row's instruction before the driver advances; dropping
   it aborts migration. No caller can name an unvalidated reference or a
   row outside the current page, and one response is bounded by the accepted
   15 MiB bundle limit. The context may retain only its accepted bounded
   reference/digest proof, never an unbounded collection of bundle bytes. No
   storage transaction is held while catalog decodes a key, evaluates an
   expression, or retains an instruction batch.
5. Catalog consumes each row with its exact same-session bundle and produces
   exactly one `V1Rewrite` or `V2Confirm` instruction. It cannot skip a row,
   issue two instructions for one row, revisit a consumed row, or complete the
   page until every row has one instruction. The instruction, batch, pending
   state, and completion are catalog-owned, fields-private, move-only values.
   The backend-private apply state consumes the page and its closed instruction
   batch together; stale, reordered, repeated, cross-page, cross-database, or
   cross-session values fail closed.
6. The concrete backend opens one short write transaction for the whole
   instruction batch.
   It constructs every canonical V2 replacement through the durable codec,
   compares every current table value, and commits all authorized replacements
   once or none. For `V1Rewrite`, exact expected V1 is replaced by the exact
   derived V2 envelope, while that exact V2 envelope is an idempotent replay
   success. For `V2Confirm`, only the exact expected V2 envelope succeeds and
   no write occurs. Absence or any other key, envelope, binding, covered value,
   partition, or schema hash aborts the whole batch as corruption. A crash
   cannot expose a proper subset of one batch's committed replacements.
7. The concrete port can reach its backend-private exact end only after each page and
   batch has been consumed once and the complete physical range has been
   visited. Only consuming the catalog context after its last row can produce
   the catalog-owned `CatalogIndexMigrationCompletion`; that fields-private type
   is not catalog readiness. The driver alone may consume the concrete port,
   backend-private exact end, and that exact same-session completion and return
   only a dormant unopened backend state.
   It cannot return `StructurallyOpened`, `ValidatedCatalogHistory`, operational
   ports, or readiness.
8. The server discards all pre-migration evidence, contexts, and proofs, begins
   a new startup session with a fresh `OpenSessionId`, and repeats the complete
   structural and catalog historical validation to exact end. Only a V2-only
   `Ready` plus `Clean` pair from that fresh session may participate in the
   existing readiness join. A second `MigrationRequired` result immediately
   after an in-process completed migration is an integrity failure; after a
   crash, restart normally begins again at step 1.

A crash or cancellation drops the linear port and releases no operational
authority. Restart begins again at step 1. There is no migration marker, new
metadata category, retained process-local continuation, online migration, or
readiness concurrent with migration.

Complete encoded V1/V2 index-row evidence pages and migration instruction/write
batches each retain independent ceilings of 500 rows and 4 MiB, and page
construction enforces both ledgers simultaneously before releasing a linear
page. The evidence
page's checked charge is the length-framed physical key plus exact observed
canonical envelope for every row, including fixed per-item framing. The
instruction/write batch's checked charge is the length-framed physical key,
exact expected canonical envelope, closed instruction discriminator/framing,
and the codec's conservative complete canonical V2 replacement-envelope charge
for every row. `V2Confirm` reserves that replacement slot even though it cannot
write. Every addition is checked; neither decoded allocations nor a smaller
actual replacement may erase one of these charged components.

WP-065 must prove from the accepted key, value, binding, payload, envelope, and
framing maxima that one maximum valid row plus its conservative V2 replacement
fits in 4 MiB. A semantic row is never split. Failure of that proof is an
authoritative-bound conflict requiring human review, not permission to raise a
limit or loop without progress. The 500-row and 4-MiB ceilings cannot be raised
by a caller. They do not reduce the existing immutable contract-bundle bound or
the separately bounded general historical-evidence stream. In particular, a
valid historical bundle is not rejected merely because it exceeds 4 MiB while
remaining within its already accepted bundle and historical-page bounds.

### Classify one sequence-free concrete aggregate limit narrowly

The durable codec must compute every conservative complete V2 envelope
upper-bound charge and their aggregate for the exact frozen
`CommandWriteSetPlanV1` before application-sequence assignment. The accepted
reservation and retained-plan equality checks still run; after sequence
assignment the codec still checks every final actual canonical envelope against
that reservation before staging. This decision does not move capacity work
after sequence assignment or relax any bound.

The codec boundary does not expose one undifferentiated `LimitExceeded` for this
decision. It first computes and validates each complete per-record charge, then
checked-adds every charge, and only after those operations succeed compares the
final aggregate with the accepted 16 MiB staged-write cap.
`riffdb-storage-api` owns a fields-private closed result whose public variants
distinguish `Fits(EncodedWriteSetUpperBound)` from
`ExceedsAcceptedAggregateCap`; `riffdb-commit` is its only production consumer.
Every failure while encoding or charging a record, every per-record limit
failure, and every checked-sum overflow remains the existing typed codec error
and cannot produce the aggregate-cap variant. The aggregate-cap variant is
constructible only inside the codec at that one final comparison.

The commit candidate privately converts only
`ExceedsAcceptedAggregateCap` into its origin-specific
`CapacityUnavailable` decision. Only that decision makes the command executor
return the existing public `StorageUnavailable`. The backend has proved that no
authoritative write was attempted or committed: the durable Pending row remains
byte-identical, no sequence is assigned, no terminal
outcome/event/provenance/outbox/commit graph is written, the coordinator is not
fenced or stopped, and authoritative readiness remains true. The response
exposes no calculated size or record content and retains the existing safe
retry guidance.

This is not a general mapping from semantic limits or codec failures to
availability. Generic or per-record `LimitExceeded`, checked-charge overflow,
malformed or noncanonical encoding, unknown type/hash/version,
key/envelope mismatch, reservation undercharge, retained-plan substitution, and
every other codec or integrity error are fatal internal integrity failures.
They write no sequence or partial graph, stop authoritative command processing,
and keep readiness false under the existing coordinator lifecycle. Exhaustive
matching on the private origin-specific result is required; code may not inspect
an error string or map `DurableCodecErrorKind::LimitExceeded` by itself. A write
error after sequence assignment or commit attempt continues to use the accepted
proven-rollback or uncertain-outcome rules; this ADR does not reclassify it.

## Options Considered

1. **Isolated V2 source, split registries, codec-bound evidence, catalog's
   narrow shared evaluator use, and linear offline migration:** Accepted. This
   preserves old schema hashes and existing ownership while making the first
   production migration executable and restartable.
2. **Append V2 to `application.proto`:** Rejected. It changes descriptor
   closures and hashes for unchanged existing durable records.
3. **Treat both V1 and V2 as current writable records:** Rejected. It permits
   normal writes to recreate the migration source and prevents a clean
   post-migration invariant.
4. **Let an engine or catalog assemble row evidence from separate semantic and
   envelope values:** Rejected. Exact compare-and-rewrite would rely on a
   forgeable association outside the canonical decoder.
5. **Duplicate expression evaluation in catalog or evaluate IR in storage:**
   Rejected. Either creates semantic drift or violates the IR-blind storage
   boundary.
6. **Derive child partitions through field-name lookup, covered values, or the
   active bundle:** Rejected. Historical ownership is the exact positional root
   key prefix under the row's retained bundle.
7. **Hold one storage transaction across catalog derivation or retain all rows
   in memory:** Rejected. It expands lock duration and loses the bounded
   page-by-page separation between evidence, pure derivation, and mutation.
8. **Allow migrated state to become ready without a fresh full pass:** Rejected.
   Pre-migration evidence cannot prove the complete post-migration durable
   state.
9. **Apply 4 MiB to every historical page or bundle:** Rejected. It silently
   weakens the accepted contract-bundle boundary and strands valid histories.
10. **Map every codec failure to `StorageUnavailable` or every aggregate limit
    to a fatal stop:** Rejected. The former hides corruption as retryable; the
    latter unnecessarily disables a database after a proven sequence-free
    capacity refusal.

## Consequences

- Generated durable-source inventory grows from nine to ten files, while all
  existing per-record descriptor closures, schema hashes, payload goldens, and
  envelope goldens remain stable.
- Durable APIs must name readable and writable role registries explicitly.
  Existing ambiguous `current` naming may be retained only where its semantics
  are exactly the 26 writable roles; migration decoding uses the 27-entry
  readable registry.
- `riffdb-catalog` gains one direct dependency on `riffdb-invariant`. If this
  ADR is accepted, SPEC Sections 5.2 and 5.3 and WP-050 architecture checks must
  record the exact exception before the dependency merges.
- Startup migration performs at least two complete validation passes when V1
  exists and may scan the index range again for bounded rewrite. This startup
  cost is accepted for the POC in exchange for no online mixed-format path.
- Migration remains restartable without new durable metadata. Repeated V2
  observations are exact idempotent replay, not silent overwrite.
- General historical bundle/page limits remain unchanged. Index migration adds
  its own independently tested 500-row/4-MiB boundaries.
- One narrowly proven pre-sequence aggregate capacity refusal remains
  retryable without making malformed or contradictory codec state retryable.
- No public gRPC or MCP message, cursor, URI, contract grammar, executable IR,
  plan hash, storage table key, or outer envelope changes.

## Compatibility

The existing 26 durable record tuples are compatibility fixtures and remain
readable under their exact accepted schema hashes. V2 is an additive registered
FQN in a new source file. During migration, V1 and V2 may coexist physically;
after the clean post-migration validation, V1 is forbidden and all normal index
puts encode V2.

An older binary presented with V2 continues to refuse the unknown tuple.
Rollback to that binary after migration is unsupported. Backup and restore
preserve exact envelope bytes; opening a restored mixed or V1 database invokes
the same exclusive migration and fresh-validation sequence. No new backup
format or online backup behavior is decided here.

The accepted catalog dependency is process-local and changes no durable or
public format. Positional root-prefix derivation implements the already accepted
ADR-0016 key convention; it does not add a child-to-root mapping or language
construct.

The existing `StorageUnavailable` public kind, code, safe message, recovery
action, and transport mapping are reused unchanged. No new public error kind or
durable failure record is added.

## Security

Exact partition keys, index keys, covered values, envelope bytes, and migration
instructions are authorization-sensitive process-local data. They remain
redacted from public errors, logs, metrics, traces, health text, and incident
narratives. Safe diagnostics expose only closed classifications and opaque
incident IDs where already supported.

Codec-bound evidence prevents downstream storage consumers, catalog, and tests
from recombining a valid semantic row with different canonical bytes. The
sealed concrete-backend session, not the codec value alone, binds that checked
association to the row actually visited in the session's ordered scan. Exact
compare-and-rewrite prevents migration from becoming a general startup mutation
path. Catalog sees only already checked row material needed for historical
derivation; storage receives exact expected bytes and never receives IR, a
policy decision, credential, principal, capability, or semantic callback.

Unknown historical owners, bindings, schemas, descriptor tuples, V2 partition
mismatches, noncanonical keys, stale migration instructions, and post-migration
V1 rows fail closed before readiness. The narrow capacity mapping discloses no
size oracle and cannot convert corrupt or attacker-crafted durable input into a
retryable public response.

### Corrective ownership and sequencing

This decision is a coordinated correction across packages that have already
started. ADR-0042 adds WP-050 as a hard dependency of WP-070 so the declared DAG
records the sealed catalog-to-concrete-backend integration order. Ownership and
merge sequencing are exact:

1. WP-060 first owns the fields-private process-local migration-row evidence
   wrapper, the new `HistoricalSemanticEvidence` variant, its `0x04` ordering and
   charge rules, the identity-only `StartupIndexMigrationPort`, and the ordinary
   memory structural-session outcome in `crates/riffdb-storage-api/src/startup.rs`
   and the existing memory paths. Storage API owns no catalog authority,
   instruction, page/batch transition, completion, or public migration read.
   That interface alone grants no constructor capable of asserting codec
   evidence.
2. WP-065, which already depends on WP-060, owns `index_v2.proto`, generated
   descriptors, readable/writable registries, the fields-private storage-API
   aggregate-cap result, and the `proto_codec` factories that are the sole
   production constructors of that result and the migration-row wrapper. Its
   generation, codec, architecture, and durable-decoder fuzz checks merge before
   any consumer claims migration integration complete.
3. WP-050, already dependent on WP-060, owns historical catalog validation,
   partition derivation, the fields-private instruction/batch/pending/completion
   chain, and the consuming migration driver. Only after both that interface and
   the WP-065 codec factory are fixed may WP-070 integrate the named memory and
   redb ports, their backend-private page/read/apply/end states, compare-and-
   rewrite, shared conformance, and process recovery. WP-070 therefore depends
   on WP-050 in addition to WP-060 and WP-065. The concrete crates may depend on
   catalog only for this startup migration composition; no storage-to-IR edge or
   WP-050/WP-060 cycle is introduced.
4. WP-100 owns only the commit-side conversion of WP-065's checked sequence-free
   aggregate-cap result into the accepted capacity decision and public mapping.
   It does not define or construct the storage-API result. WP-120 and WP-130
   consume the completed startup/read-filter behavior and add no migration
   constructor or semantic owner. WP-130 may only join the matching outcomes
   and invoke the catalog-owned driver; it cannot see an instruction or backend
   intermediate.
5. WP-075 is a future nested-workspace storage-interface/conformance consumer
   and must compile against and exercise the accepted V2/migration outcome
   rather than freezing the pre-ADR startup shape; its existing exit gate may
   record an explicit conformance failure instead of claiming a pass. WP-125's
   existing service-comparison fixture directly
   calls `validate_catalog_history` and `StructuralEvidenceSession::finish`; it
   must match `Ready` with `Clean` for its V2-only setup and reject either
   migration or crossed outcome without gaining a migration owner. Both packages
   edit only their already declared nested-workspace/example paths and preserve
   their acceptance commands.

The authoritative reconciliation adds ADR-0039, and ADR-0042 adds itself, to the `required_adrs` of
exactly WP-050, WP-060, WP-065, WP-070, WP-075, WP-100, WP-120, WP-125, WP-130,
WP-190, and WP-200, records the exact package-owned edits within the existing
allowed paths described above, and preserves every existing acceptance command.
The first nine packages own or consume the implementation; WP-190 and WP-200
own its declared final recovery and exit evidence. It additionally retains
WP-065's
`generate-proto --check` and `proto_durable` fuzz command; no package may treat a
different owner's passing tests as a substitute for its own acceptance evidence.

## Testing

- WP-065 generation checks freeze `application.proto` and all prior descriptor
  closures/hashes byte-for-byte, add exactly `index_v2.proto`, and prove the V2
  FQN, fields, closure, schema hash, payload/envelope goldens, and conservative
  bound.
- WP-065 registry tests prove exact 27-readable/26-writable membership and
  ordering, V1 decode-only behavior, V2-only normal encoding, unknown tuples,
  and no ambiguous FQN/hash pair. Decoder fuzzing includes both versions.
- WP-065 codec tests prove the migration evidence factory accepts only a
  canonical envelope whose decoded record key equals the presented physical
  key. Wrong key, changed payload, CRC, hash, version, noncanonical encoding,
  variant, and any replacement with different bytes fail. Separate WP-060 and
  WP-070 tests prove only a sealed backend session can attach the exact bytes
  observed by its short read transaction and that a page cannot be rebound to
  another database, session, or continuation. A byte-identical canonical
  re-encoding is intentionally indistinguishable at the codec boundary.
- WP-060/WP-065/WP-050 fixtures freeze the replacement-only
  `IndexMigrationRow` variant, byte-exact retained `0x04` order key, exact charge,
  V1/V2 coverage, single catalog consumption, and unchanged `0x05` capability
  ordering. They reject duplicate old-plus-new index evidence, omission,
  reordering, pagination gaps, and a migration row after capability evidence.
- WP-050 tests derive the same partition for root and child keys using exact
  positional root prefixes, deterministic constants, and retained historical
  bundles. Index fixtures cover exact outer-index and embedded-entity-key
  consumption. Wrong owner, prefix length/order/type, lineage, version, bundle
  hash, aggregate, schema, stored V2 partition, and trailing bytes fail closed.
- Architecture tests permit only the declared `riffdb-catalog` to
  `riffdb-invariant` edge and the ADR-0042 concrete-backend-to-catalog startup
  migration edges. They prove no inverse invariant edge, direct storage-to-IR
  edge, callback, storage handle, clock, entropy, async type, or runtime command
  API crosses the pure evaluator boundary. Compile-fail tests prove storage API
  cannot construct catalog progress and server cannot name instructions or
  backend intermediates.
- WP-060 storage-API and WP-070 memory type-state tests prove migration entry
  requires the same session's two exact-end authorities; handles are linear;
  stale, skipped, repeated, reordered, cross-database, and cross-session pages/
  instructions reject; `Ready` joins only `Clean`; the two
  `MigrationRequired` values are non-readiness types and must be consumed
  together; crossed outcomes reject; and no operational port is available
  during or after migration.
- WP-070 memory and redb tests prove the migration bundle point-read accepts only the
  current row's exact same-session retained reference, holds no transaction
  during catalog evaluation, returns at most one bounded owned bundle at a
  time, and rejects stale, arbitrary, cross-page, and cross-session requests.
- WP-060 and WP-070 boundary tests cover 500/501 rows and 4 MiB/equal-plus-one
  for complete index-row evidence and migration batches. They assert the exact
  physical-key, expected-envelope, discriminator/framing, and conservative V2
  replacement charges; exercise pages where the evidence ledger still fits but
  the next instruction charge does not; prove the next row becomes the exact
  continuation with no skip or dead end; and prove one maximum valid row fits
  without chunking,
  while a valid greater-than-4-MiB historical bundle remains accepted under its
  unchanged separate bounds.
- WP-070 memory/redb conformance covers fresh V2 databases, all-V1 and mixed
  V1/V2 databases, strict physical order, short read transactions, exact V1-to-
  V2 replacement, exact V2 replay, `V2Confirm` no-write behavior, mismatch
  refusal, whole-batch all-or-none commit, no marker, cancellation, and a final
  database containing no V1.
- WP-070 process failpoints before and after each bounded compare-and-rewrite
  commit prove restart from step 1. Tests prove migration completion returns
  only dormant unopened state, the next pass has a fresh `OpenSessionId`, and
  readiness requires complete post-migration structural and catalog exact ends.
- WP-100 tests recompute conservative complete V2 envelope upper-bound charges
  and their aggregate before sequence assignment, then check final actual
  canonical envelopes against the reservation before staging. Only the
  origin-specific final
  `ExceedsAcceptedAggregateCap` comparison returns existing
  `StorageUnavailable` with byte-identical Pending, no sequence/graph, no
  fence/stop, and readiness preserved. Exhaustive tests prove per-record limits,
  checked-sum overflow, and every generic codec error stop command readiness as
  an internal defect with no partial write.
- WP-120 and WP-130 tests prove migrated V2 rows participate in the accepted
  lower partition filter and return-time reauthorization without a
  transport/storage bypass, including restart from a V1 fixture.
- WP-075's unchanged nested conformance suite must exercise and report pass or
  explicit failure for the accepted V2 startup outcome and dual-ledger migration
  pagination. WP-125's service-comparison
  fixture must prove its V2-only setup joins only `Ready` with `Clean` and fails
  closed on a migration or crossed outcome.
- WP-190 supplies process-kill coverage throughout migration. WP-200 supplies
  final generated-artifact, recovery, authorization, cross-transport, and POC
  exit evidence.

No correctness test uses sleeps. Session identities, explicit barriers,
failpoints, deterministic schedules, golden fixtures, fuzzing, and process
reopen checks provide the evidence.

## Requirements and Work Packages

- **Requirements:** `SYS-004`, `STO-001`, `STO-002`, `STO-012`, `STO-020`,
  `STO-021`, `STO-022`, `REC-001`, `REC-002`, `TXN-041`, `TXN-043`,
  `API-001`, `SEC-001`, `VAL-003`, `POC-008`, and `POC-009`
- **Interfaces corrected or blocked:** `WP-050`, `WP-060`, `WP-065`, `WP-070`,
  `WP-075`, `WP-100`, `WP-120`, `WP-125`, and `WP-130`
- **Final recovery and exit evidence:** `WP-190` and `WP-200`

Under this accepted decision, the affected work-package ADR dependencies, allowed dependency
statements, deliverable text, and acceptance fixtures must be reconciled before
implementation is claimed complete. This ADR does not remove any declared hard
dependency or acceptance command.

## Decision Deadline

The exact text must be accepted or rejected before the V2 durable source and
codec, catalog-to-invariant dependency, concrete migration port, or narrow
capacity-error mapping merges. The production pieces and P1 fixtures owned by
WP-050, WP-060, WP-065, WP-070, WP-100, WP-120, and WP-130 must be implemented
before WP-130 completion and the P1 gate. WP-125's compatibility fixture must
land before WP-135 consumes that comparison package. WP-075 exercises and
reports the interface under its existing package schedule and no later than
WP-200; it is not a P1 prerequisite. Until the production set is complete, V1
migration and explicit-scope completion remain incomplete. The accepted
decision authorizes only the exact interfaces and package reconciliation stated
here; it waives no dependency, acceptance command, or later human-review
trigger.

## Amendment 1 — a write set over the cap on its own is a resource limit (accepted 2026-12-05; exact text accepted in session at 6ec212f2e)

- **Status:** Accepted 2026-12-05. Exact text accepted in session at 6ec212f2e.
- **Amends:** the capacity-result mapping in Decision and SPEC Section 9.6.
- **Package:** WP-1022 implements it after acceptance.

### Context

The commit candidate maps every `ExceedsAcceptedAggregateCap` to the public,
retryable `StorageUnavailable`. That answer is right for backpressure, where a
later attempt can fit. ADR-0424 Amendment 2 found a case where no retry can
fit: a `bulk` cascade delete whose visible children's prior images, charged
twice in the conservative envelope bound, pass the 16 MiB cap. The command's
evaluation does not change while its read set does not, so it fails the same
way on every attempt, even on an idle system. A caller following the retry
guidance retries forever.

### Decision

1. "Alone exceeds" is decided from the command's own write set only. It is the
   result of `command_write_set_upper_bound_with_vector_evidence_v1` over the
   one command's frozen sequence-free write plan: its intent, its index entry
   mutations, its epoch advances and its vector evidence. That value is the
   command's own reserved bytes compared with the accepted cap, and it is
   deterministic. It reads no other command's reservation, no group or batch
   occupancy, and no storage capacity state. The per-command sizing in
   `riffdb-commit` is today the only production producer of
   `ExceedsAcceptedAggregateCap`.
2. When that per-command result is `ExceedsAcceptedAggregateCap`, the command
   executor answers the existing public, non-retryable `ResourceLimit`. The
   guarantees stay those this ADR already gives the branch:
   - no sequence is assigned and nothing is written;
   - the pending admission row stays byte-identical;
   - the coordinator is neither stopped nor fenced;
   - readiness stays true;
   - the response exposes no size or record content.
   The terminal answer is not stored: a retry under the same idempotency key
   evaluates again and gets the same answer while its read set is unchanged.
3. Every other capacity result keeps today's retryable answer:
   - group or batch capacity (`BatchFull`), where other commands contribute;
   - storage capacity refusals (`StorageCapacity`);
   - any `ExceedsAcceptedAggregateCap` a future producer computes over more
     than one command.
   A new producer of `ExceedsAcceptedAggregateCap` maps through this decision
   only if it sizes the one command's own write set.
4. Nothing else changes. These stay fatal integrity failures, never mapped
   through either answer: per-record limit failures, checked-sum overflow,
   encoding and compatibility errors, under-reservation and retained-plan
   substitution. Code still matches the closed result exhaustively and never
   classifies an error string or a generic `LimitExceeded`.

### Interface safety

No request field, option or tool argument selects the answer. It follows from
the command's own write set alone, so a caller cannot turn a deterministic
refusal into a retry loop, nor backpressure into a permanent refusal.

### Proof

- Public boundary: `a_write_set_over_the_cap_on_its_own_answers_resource_limit`
  in `crates/riffdb-commit/tests/command_observation_recheck.rs`. It runs
  through the production coordinator under group durability. A `bulk` cascade
  delete of a visible parent whose children's write set alone passes the cap
  answers `ResourceLimit`, twice under one idempotency key on an otherwise
  idle store, with no commit, outcome or sequence written. It is RED first
  with today's `StorageUnavailable`.
- Unit: `accepted_aggregate_capacity_refusal_is_redacted_and_keeps_readiness_live`
  in `riffdb-commit` keeps proving the retryable mapping for `BatchFull` and
  that neither answer stops or fences the coordinator.

## Amendment 2 — one command writes at most 4 MiB, and its frame is admitted before its sequence (accepted 2026-12-05; exact text accepted in session at 4871f6a35)

- **Status:** Accepted 2026-12-05. Exact text accepted in session at 4871f6a35.
- **Amends:** Amendment 1 items 1 and 3, and Decision's comparison of "the
  final aggregate with the accepted 16 MiB staged-write cap"; SPEC §9.6 and
  §10.1; `BLK-017`, `BLK-058`, `BLK-069` and `DEL-004`; ADR-0098's epoch list;
  ADR-0107; ADR-0147's `<= 16 MiB` formula; the 16 MiB graph text of
  ADR-0126, ADR-0176 and ADR-0177; ADR-0317's Compact profile; ADR-0424
  Amendment 7's margins; the storage-api `CandidateCapacityResult` contract.
- **Package:** WP-1030 after acceptance; the cascade remainder stays in WP-1022.

### Context

Amendment 1 compares one command's write set with the 16 MiB staged cap, but
the seal admits an epoch's journal frame only if recovery can hold it in the
64 MiB window (`admit_native_layout`): the largest nested recovery window
(55,741,344 bytes), a fixed 512 KiB margin, and the frame's payload (its
mutations' keys and values) twice, decoded and in the fold or canonical copy.
So `payload <= (64 MiB - 55,741,344 - 512 KiB - frame overhead - per-mutation
charges) / 2`: on x86-64, 5,421,078 bytes at one mutation, falling exactly 84
bytes per mutation (5,077,200 at 4,096; 4,045,008 at 16,384; nothing at about
64,500). Compact's logical frame is 4,194,304 bytes less 252 of header and
footer and 44 per mutation.

Nothing checks this before the sequence. A command whose own write set lies
between about 5.4 MB and 16 MiB fails the seal, as does an epoch of several
2–3 MB commands. The seal reports an unknown commit status, so every command
in the epoch answers `OutcomeUnknown` and the coordinator is fenced. Six
padded events with no hidden row reproduce it at pad 903,000. Released
versions have the same defect.

### Decision

1. **One command writes at most 4 MiB (4,194,304 bytes).** The cap applies to
   its semantic class breakdown and to its conservative encoded upper bound
   over the frozen sequence-free plan, each compared separately. A command
   over it gets a closed, typed per-command origin, never a generic
   `LimitExceeded`, answering `ResourceLimit` with Amendment 1 item 2's
   guarantees. Amendment 1's "alone exceeds" now compares with this cap.
   - Entity post-images, index entries and epochs are charged twice, as the
     physical row and the command-prefix copy. So the cap is about 2 MiB of
     persisted entity data, and it also limits how much of ADR-0176's 4 MiB
     input a command can persist.
   - On x86-64, 4 MiB leaves 1,226,774 bytes of headroom under the
     one-mutation frame limit and stays admissible up to 14,606 journal
     mutations. One command can stage far more (8,192 entity rows plus chain
     heads, 4,096 index deltas, up to 65,535 affected-prefix epochs, vector
     rows, cascade reserves), so above 14,606 a command under 4 MiB may still
     answer `ResourceLimit`. Item 3's frame admission is the guarantee; the
     cap is the documented typical bound.
   - The 4,096 mutation-instance ceiling (ADR-0177) stays. The count and the
     cap both apply, and whichever binds first refuses. `BLK-069`'s 4,096
     boundary at its maximum key (4,093 key-only creates, 32-byte key:
     encoded 4,880,197 bytes, frame 5,260,518 at 8,190 mutations) is already
     broken on main, answering `StorageUnavailable`; here it answers
     `ResourceLimit`.
   - The 256-command and 16 MiB per-transaction ceilings remain; on journaled
     profiles, frame admission makes the 16 MiB aggregate unreachable.
2. **A frame bound by construction.** `CommandWriteSetChargeV1` gains the
   command's journal-mutation count bound and its frame bound. The count
   bound is the command's command-prefix item count (one per independent
   entity row, chain head, index entry, index epoch, vector row and
   pending-admission delete) plus one segment row; the epoch base counts its
   own rows.
   - The frame bound is the command's encoded upper bound plus, at their
     declared maxima, its capsule framing, its manifest entries, and its
     service-audit records (started and terminal, up to 64 KiB each).
   - Each epoch carries a fixed base, charged once: the segment header, the
     application and administration allocator rows, and the changelog
     allocator row added at seal.
   - Both bounds are computed by construction, not measured. Staging more
     than was reserved is an under-reservation integrity failure.
3. **Frame admission before the sequence.** At redb `reserve_capacity`, the
   engine adds this command's frame bound and count bound to a per-epoch frame
   ledger: the epoch base plus the reserved bounds of every command already
   reserved in the epoch, whether staged or detached.
   - It applies the profile's maximum logical frame bytes and
     `admit_native_layout` to the ledger, as `fits_saga_put` does.
   - When the command's frame bound plus the epoch base fails an empty frame,
     the engine returns `CandidateCapacityResult::ExceedsEmptyFrame`, which
     only the redb backend constructs and which answers `ResourceLimit` under
     Amendment 1 item 2, with nothing written.
   - Otherwise a ledger that does not fit returns `BatchFull` and abandons
     the candidate before its sequence. `BatchFull` arises only when the epoch
     already holds a reserved command; on an empty epoch a frame refusal is
     always `ExceedsEmptyFrame`.
   - A command that fits alone is retried first in a fresh epoch, so each
     retry round commits at least one command.
4. **Seal refusals stay defects.** A frame-size or recovery-window refusal at
   seal still reports an unknown commit status; items 2 and 3 make it
   unreachable.
5. **The paths it covers.**
   - Standard and Compact both take item 3. On Compact the frame is the
     tighter gate below about 30,675 mutations: a command is refused there
     when `4,194,304 - 252 - 44 × mutations - epoch base` is below its frame
     bound.
   - Hardened has no journal; its 16 MiB batch cap and 64-byte floor bound
     the receipt. Followers apply receipts directly. Neither takes frame
     admission. Recovery replay re-admits each frame with the same
     `admit_native_layout`. Saga puts already use `fits_saga_put`.
6. **Compile-time agreement.**
   - The compiler refuses, with a source-spanned diagnostic, any command
     whose declared maximum write graph can pass 4 MiB. The graph counts each
     entity post-image twice and each event once, each record at the lesser
     of its declared maxima and 1 MiB, or within a declared aggregate bound
     where the contract declares one (`aggregate_bytes`, as
     `WritePolicyMutations` does). Outbox entries count as references, and a
     cascade's declared deletes are included. This applies to every command,
     so a 4,096-element collection compiles only if its declared fields fit.
   - `MAX_COLLECTION_COMMAND_GRAPH_BYTES_V1` becomes 8 MiB: `BLK-058`'s
     4 MiB input plus the 4 MiB write graph. It stays one constant, enforced
     at compilation and at bundle decode and validation, with no V1 decode
     exception.
   - The runtime bound also charges index entries, epochs and envelopes, so
     a command that compiles can still answer `ResourceLimit`, and the runtime
     check stays the authority.
7. **Writer identity.** This amendment advances the store writer identity
   (ADR-0399 decision 2). Earlier stores are refused before engine open with
   `RDB-FORMAT-0101`, as ADR-0429 does. Pre-1.0, nothing is converted.

### SPEC text

- §9.6: "alone exceeded the accepted 16 MiB aggregate cap" becomes "alone
  exceeded the accepted 4 MiB per-command cap". After Amendment 1's
  parenthetical, add: "(ADR-0039 Amendment 2: a command whose own semantic or
  encoded write set exceeds 4 MiB, or whose frame bound cannot fit an empty
  journal frame (`ExceedsEmptyFrame`), answers `ResourceLimit` with the same
  guarantees; `BatchFull` arises only in a non-empty epoch and is retried by
  the coordinator.)"
- §10.1: "256 commands and 16 MiB aggregate staged write set per write
  transaction;" becomes "256 commands and 16 MiB aggregate staged write set
  per write transaction, 4 MiB per command, and one admitted journal frame
  per durability epoch;".
- `BLK-017`: "within the unchanged 16 MiB complete canonical input and write-
  graph ceiling" becomes "within the 8 MiB complete canonical input and
  write-graph ceiling and the 4 MiB write graph".
- `BLK-058`: "the complete canonical input-and-write graph MUST retain the
  independent 16 MiB ceiling" becomes "the complete canonical
  input-and-write graph MUST fit 8 MiB and its write graph 4 MiB".
- `BLK-069`: "256/257 and 4,096/4,097 complete mutation boundaries" becomes
  "256/257 and 4,096/4,097 complete mutation boundaries with a fixture whose
  declared maxima fit the 4 MiB write graph, and a maximum-key 4,096-mutation
  shape refused at compilation whose runtime counterpart answers
  `ResourceLimit`; the count and byte ceilings both apply".
- `DEL-004`: "charge the complete possible graph against the existing 16 MiB
  ceiling" becomes "charge the complete possible graph against the 4 MiB
  write graph".

### What else changes

- **Handbook:** `docs/contracts/BOUNDED-COMMANDS.md` (the graph bound, the
  cascade predecessor graph, the staged-write cap, the aggregate-bytes
  coefficient, the large envelope list, and that post-images count twice);
  `docs/reference/ERRORS.md` (`ResourceLimit` for a command over 4 MiB or one
  that cannot fit an empty frame); `docs/getting-started/COMMAND-BATCHES.md`
  (frame admission beside the group ceilings); the release notes.
- **Code:** `MAX_COMMAND_WRITE_BYTES` in the storage-api bounds; the ADR-0424
  write-margin fixtures recalibrate to the new cap; test contracts that declare
  several 1 MB fields in one command shrink to fit; the compiler fixture of
  `four_thousand_ninety_six_mutations_are_admitted` takes a small key.
- **Breaking:** a contract that compiled before may be refused; `riffdb
  application check` runs across downstream adapters first, naming any broken.

### Interface safety

No request field, option, profile setting or contract clause raises the cap,
selects the answer, or skips frame admission. A command over the cap is
refused the same way on every attempt; one that only meets a full epoch is
retried by the coordinator within its deadline. No admitted command reaches
the seal refusal that fences the coordinator. On Compact, the frame lowers
the effective bound at high mutation counts, through the published formula.

### Proof

These are at the commit crate's public boundary under group durability, and
RED first against the current code:
- `concurrent_large_commands_never_fence_the_coordinator`: several 2–3 MB
  commands in one epoch each commit, some after `BatchFull` and a retry. None
  answers `OutcomeUnknown`, and a following command commits.
- `a_detached_group_never_overfills_its_frame`: the same, detached group.
- `a_command_over_four_mib_answers_resource_limit`: just over the cap answers
  `ResourceLimit`, nothing written, coordinator serving; at the cap it commits.
- `a_command_past_the_frame_mutation_bound_answers_resource_limit`: over
  14,606 journal mutations and under 4 MiB, it answers `ResourceLimit`. Today
  it answers `OutcomeUnknown`.
- `a_frame_refusal_replays_its_answer_under_its_key`: a retry answers the same.
- `a_compact_store_refuses_a_command_its_frame_cannot_hold`: Compact at the cap.

These are not public-boundary proofs and are not RED first:
- `hidden_cascade_children_never_tip_the_write_bound`, at the new margin.
- A redb unit test proves that item 2's bounds dominate the staged frame at
  each record class's maximum shape.
- A const assertion proves that `admit_native_layout` admits the 4 MiB cap
  plus the epoch base at one mutation, on Standard and Compact.
- A compiler snapshot proves item 6's diagnostic.
- A `riffdbd` kill-and-restart test proves recovery of a frame near the limit.
- `BLK-069`: a small-key fixture compiles and commits at 4,096 mutations; a
  maximum-key 4,096 shape is refused at compilation, and its runtime
  counterpart answers `ResourceLimit`. `BLK-070`'s 1,000-entity test passes
  unchanged (encoded 1,086,213 bytes, frame 1,154,045 at 2,006 mutations).

## Amendment 3 — bounded vector observation rows, one put each, and service audits at their size (accepted 2026-12-06; exact text accepted in session at 5b368e5fc)

- **Status:** Accepted 2026-12-06. Exact text accepted in session at 5b368e5fc.
- **Amends:**
  - Amendment 2 decision 2: its service-audit term ("up to 64 KiB each") and
    its "computed by construction, not measured", since the audit charge now
    uses the command's own audit records;
  - the encoded upper bound's charge of one maximal observation row per vector
    transition and one health row per command;
  - ADR-0424 Amendment 7 item 3, for vector productions;
  - ADR-0091 and SPEC `VEC-002` and `VEC-012`, and ADR-0136's maintained
    observation rows. The two vector limits were stated only in code
    (`MAX_MODEL_STRING_LEN`, `MAX_VECTOR_MODELS_PER_OBSERVATION`).
- **Package:** WP-1030, before its closure.

### Context

redb rewrites the partition's observation row and the lineage's health row
once per vector transition, and the journal frame keeps every put. So the
encoded bound charges each transition one observation row at its maximum
(256 models with two 256-byte names each, about 138 KB), doubled by the prefix
copy. `CreateTag` (32 vector productions) is bounded at 9,070,946 bytes and
answers `ResourceLimit` under the 4 MiB cap. Charging a stored row's size
instead would depend on rows the caller may not see, which ADR-0427 forbids.
Amendment 2's 64 KiB per service audit also limits an epoch to about 40
typical commands, not 256.

### Decision

1. **Row maximum.**
   - One observation row holds at most 32 live model revisions
     (`MAX_VECTOR_MODELS_PER_OBSERVATION`, down from 256).
   - A model identity and a model version are each at most 128 bytes
     (`MAX_MODEL_STRING_LEN`, down from 256).
   - The health row keeps its 256-field ceiling, bounded by item 5.
   - Maximum observation row: each model entry is `2 x (1 + 2 + 128) + 11 =
     273` bytes, 276 framed; the fixed part is the lineage (259), partition
     key (4,099), two `u32` (6 each) and three `u64` (11 each), 4,403 bytes.
     Payload `4,403 + 32 x 276 = 13,235`; envelope 13,251 with the 16-byte
     compact header.
   - Maximum health row. Each field entry is two `u32` (6 each) and three
     `u64` (11 each), so 45 bytes, or 47 framed. The payload is
     `259 + 256 x 47 + 11 = 12,302` bytes, and the envelope is 12,318 bytes.
2. **One put per row per command.**
   - redb folds a command's vector transitions, visible and withheld, into one
     post-image for each distinct observation row and one for the lineage
     health row.
   - It puts each row once, after the command's last transition on it,
     proven against the value it first read.
   - The journal frame then holds the same net row as the command prefix,
     the receipt and the prefix validator, and recovery replays it with the
     same expected hash. Amendment 2 decision 2's one mutation per vector
     row becomes exact.
3. **Each row is charged at its type maximum.**
   - Each distinct observation row the command's visible transitions touch is
     charged one 13,251-byte envelope.
   - The health row is charged one 12,318-byte envelope, once per command,
     when the command has any visible vector transition or any reserve under
     item 4. A command touches one contract lineage, so it has one health
     row.
   - The command-prefix copy is charged once more, as for every item.
   - The charge reads no stored row: there is no base read and no ledger
     entry for these rows. It depends only on the command's plan and types,
     so a hidden row changes no answer through it. That keeps ADR-0427's
     guarantee without a new accepted inference.
4. **Withheld reserve.**
   - A held hidden child's evidence is not read, counted or charged where it
     is discovered (ADR-0424 Amendment 7).
   - Cascade children share the root's exact partition (`DEL-003`). So each
     cascade range over child type `C` reserves one observation row at its
     maximum for each vector field of `C`, plus the health row. This replaces
     the per-production reserve of Amendment 7 item 3.
   - The set of rows is fixed by the plan. A reserved row that is also a
     visible row is charged once.
   - A hidden delete never adds a model, so it cannot reach item 5's refusal.
5. **Model revisions are bounded by the contract.**
   - A command's embedding model must equal its field's declared production
     model (ADR-0136 decision 4), so a row's models are revisions the field
     has declared.
   - Contract activation refuses, with a source-spanned diagnostic, a
     revision that would give one vector field a 33rd declared model
     revision over its lineage's activated history, or give one lineage a
     257th declared (entity type, vector field) pair.
   - The compiler refuses a model identity or version over 128 bytes, and
     bundle decode refuses one.
   - No command reads a row to apply these limits. A row past either maximum
     at staging is an integrity defect.
   - Activation history: the catalog already keeps every activated bundle of
     a lineage (`ValidatedCatalogHistory::active_lineage_bundles`), and each
     bundle carries its fields' production specs. So activation counts a
     field's distinct declared (identity, version) pairs across them, and the
     activation record gains nothing.
6. **Service audits are charged at their size.**
   - Command audits travel in the command capsule (`capsulate_command_rows`).
     The started record is fully known before the reservation and commits in
     the same frame as the terminal record (ADR-0382 decision 9). It is
     charged at its capsule encoding, with its administration sequence and
     timestamp at maximum width.
   - The terminal record copies the started record's request, operation,
     principal, ingress, targets and approval. It differs in phase, timestamp
     and the `Command` link. Its charge is the started payload plus the type's
     maximum for those three fields, recomputed through
     `maximum_encoded_compact_record_bytes`. The timestamp is then charged
     twice, which only over-reserves.
   - `MAX_SERVICE_AUDIT_BYTES` remains the per-record validation ceiling.
7. **Epoch capacity for a typical command.** Take a command whose frame bound
   is 3,882 bytes besides its audits, at three mutations, with two audits of
   about 300 bytes. Over 1,000 such commands fit one Standard frame, and
   about 900 fit on Compact, so the 256-command ceiling binds first. Today
   about 40 fit.
8. **Fit.** The figures are encoded bytes and include the prefix copy.
   - `CreateTag`, 32 vector fields: 32 observation rows and one health row
     come to `2 x (32 x 13,251 + 12,318) = 872,700` bytes. Its evidence rows
     and one small post-image add well under 100 KB, so it fits 4,194,304.
   - The `BLK-070` shape: 1,000 entities in one partition, each with one
     4-dimension `f32` embedding. The sum, about 2.09 MB, is:
     - 1,086,213 bytes without vectors;
     - the embedding values in the post-images, at most 24 bytes each,
       charged twice (48,000);
     - one observation row and the health row (`2 x 25,569 = 51,138`);
     - two evidence rows per entity of about 450 bytes at its key and lineage
       sizes, charged twice (about 900,000).
   - That command has 1,001 authoritative mutation instances, the count
     ADR-0177's 4,096 ceiling applies to. Its about 4,008 journal mutations
     (2,005 today, plus two evidence rows per entity and the two maintained
     rows) are journal items, and the 4,096 ceiling does not count them.
     Amendment 2's frame admission bounds them, which admits 4 MiB up to
     14,606 mutations.
9. **Breaking change.**
   - A store holding a row with more than 32 models or longer names was
     written by an earlier writer. Amendment 2 decision 7's writer identity
     already refuses that store before open, so nothing is converted.
   - A contract naming a model over 128 bytes stops compiling. One whose
     field has declared more than 32 model revisions stops activating. Each
     field therefore has 32 model revisions for its lineage's life before
     1.0. `riffdb application check` runs across the downstream adapters
     during implementation, naming any that break.
10. **Fixtures.** `StoredVectorObservationV1` and
    `StoredVectorHealthObservationV1` register the generic `max-payload-bytes`
    of 2,097,152 (`fixtures/proto/durable-readable-registry.txt`), not a
    row-specific bound. The new maxima are enforced in code and charged by
    item 3, so no registry or record-bound fixture is regenerated.

### SPEC text

- `VEC-002`: "a model identity string, and a model version string" becomes "a
  model identity string and a model version string of at most 128 bytes each".
- `VEC-012`: append "One vector field declares at most 32 model revisions over
  its lineage; activation refuses a 33rd."

### What else changes

- **Code:**
  - Lower the two constants.
  - Fold the observation rows in `apply_vector_observation`.
  - Replace the per-transition maxima in the encoded bound with item 3's
    per-row charge and item 4's reserve.
  - Add the activation and compiler refusals.
  - Give `command_frame_bound` the two audit charges.
- **Handbook:** `docs/contracts/BOUNDED-COMMANDS.md` and the vector pages
  state the two limits and where they are refused.

### Interface safety

No request field, option or contract clause raises a limit, picks the
answer, or skips a charge. The row charges are fixed by the plan and the
types. The model limits are contract limits, refused at compilation and
activation. Frame admission applies to every command alike, and staging past
the reservation remains an integrity failure before the seal.

### Proof

RED against Amendment 2 as implemented in WP-1030, at the commit crate's
public boundary under group durability:
- `a_tag_with_thirty_two_vector_fields_commits`, on a fresh store and again
  over its own rows.
- `a_thousand_embedded_entities_commit_in_one_command`: the `BLK-070` shape
  with small embeddings.
- `hidden_cascade_vector_evidence_never_tips_a_bound`, re-asserted at the new
  margin, with hidden children carrying evidence.
- `a_detached_group_sharing_an_observation_row_commits`: detached commands
  sharing one observation row and the health row each commit.
- `typical_commands_fill_an_epoch_to_the_command_ceiling`: 256 commands queued
  behind a held writer commit as one group.

At compilation and activation, each with a source-span snapshot:
- `a_thirty_third_model_revision_is_refused_at_activation`, by the compiler
  and by activation.
- `a_two_hundred_fifty_seventh_vector_field_pair_is_refused_at_activation`.
- `an_overlong_model_name_is_refused_as_invalid`, by the compiler.

These are not public-boundary proofs:
- A redb unit test shows one put per row per command, including with
  interleaved withheld transitions, and each put within its row's maximum.
- A redb unit test shows that a 33rd model reaching staging is an integrity
  failure.
- A storage-api unit test shows, at the maximum principal, target and approval
  shapes, that the started charge equals its capsule encoding and that the
  terminal charge dominates its own.
