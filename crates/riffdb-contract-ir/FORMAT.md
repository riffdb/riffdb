# RiffDB Contract IR Formats v1 and v2

Status: **Accepted**

This generated review artifact is derived from the production tag and ordered-layout registries. It does not accept or freeze the durable format.

## Bundle Version Selection

A bundle carries one version three times: `bundle_format_version`, `grammar_version`, and `executable_ir_version` are equal, and the readable values are 1 through 27.

- **Writing.** The writer selects the least version able to represent the contract. Each section below that is marked `IR vN+` is present exactly when the version is at least `N`. A contract that uses none of a version's features keeps its earlier bytes and identity.
- **Reading.** A decoder reads the version a bundle was stored with and keeps it. A stored bundle is never re-encoded or re-versioned, so its canonical bytes and `ContractBundleHash` do not change.

Version 27 changes no field layout. It is selected for a successor bundle whose compatibility report carries at least one `role:<name>` or `row_policy:<name>` finding, and for nothing else. Such a finding is reported when a successor removes, changes, or adds a role, or removes or changes a row policy, or adds one over an entity its parent already defines. These two affected-path forms are name-keyed and stand outside the stable-ID path grammar below. A genesis bundle is never version 27.

Version 27 marks the edge from the parent as one that changes authority or row visibility. Readers hold such an edge to rules they do not apply to an earlier bundle:

1. **Deployment.** A successor whose recomputed difference from its parent changes a role or row policy must be version 27 and must report exactly those findings. It cannot be activated directly; it is admitted only with a migration bundle that acknowledges each one.
2. **Catalog load.** A stored version 27 edge must report exactly the recomputed `role:` and `row_policy:` findings, and a migrated edge must have retained a migration bundle that acknowledges each one. An edge stored below version 27 predates these findings and loads without them.

Workflow-lease validation, like every other instruction rule, is the same at every version.

### Migration Acknowledgement Steps

`MigrationBundleV1` step tags `0x10` (`acknowledge role`) and `0x11` (`acknowledge row policy`) each carry one payload after the tag: the acknowledged declaration name as a `u32`-length-prefixed ASCII source identifier of at most 256 bytes. They transform no rows. A migration between two contract bundles must carry exactly one such step for each role and row policy the compatibility report names, and no other. The migration bundle format version stays 1; a reader that predates these tags rejects a bundle that contains one.

## Scalar Framing

- Unsigned integers are big-endian `u8`, `u32`, or `u64`; signed integers are two's-complement big-endian.
- Boolean is `0x00` or `0x01`.
- Bytes and UTF-8 strings are `u32 byte_length || exact_bytes`.
- Optional values are `Boolean present || payload when present`.
- Collections are `u32 count || elements`; checked decoders validate bounds before allocation.
- Stable semantic IDs are nonzero. `ExprId`, `BindingId`, and `RootValidationReadId` are dense zero-based plan-local `u32` values.
- Full input consumption and canonical re-encoding are mandatory.

### Canonical Value Reference

Expression constants use exactly `u32 canonical_document_byte_length || canonical_document_bytes`. `canonical_document_bytes` is one complete [ADR-0011 canonical value encoding v1](../../adr/0011-canonical-values-keys-and-hashing.md#canonical-value-encoding-v1), owned by `riffdb-types::encode_canonical_value`: its first byte is `riffdb_types::CANONICAL_VALUE_VERSION` (`0x01`), its second byte is the ADR-0011 value tag, and recursive list/record children are complete version-and-tag-prefixed documents. The outer IR length is not part of the inner canonical document. Empty, truncated, trailing, unsupported-version, and unknown-tag documents reject.

## Closed Tags

### Write evidence location

| Tag | Variant |
|---:|---|
| `0x01` | instruction |
| `0x02` | decision arm instruction |

### Write evidence

| Tag | Variant |
|---:|---|
| `0x01` | initialization |
| `0x02` | state derived |
| `0x03` | associated business check |
| `0x04` | caller version fence |
| `0x05` | explicit overwrite |

### Stable ID namespace

| Tag | Variant |
|---:|---|
| `0x01` | entity |
| `0x02` | event |
| `0x03` | enum |
| `0x04` | aggregate |
| `0x05` | command |
| `0x06` | projection |
| `0x07` | index |
| `0x08` | invariant |
| `0x09` | field |
| `0x0a` | outcome |
| `0x0b` | enum variant |

### Lineage entry state

| Tag | Variant |
|---:|---|
| `0x01` | active |
| `0x02` | tombstone |

### Record reference

| Tag | Variant |
|---:|---|
| `0x01` | entity |
| `0x02` | event |
| `0x03` | command input |
| `0x04` | command outcome |
| `0x05` | projection result |

### Value type

| Tag | Variant |
|---:|---|
| `0x01` | bool |
| `0x02` | i64 |
| `0x03` | u64 |
| `0x04` | decimal |
| `0x05` | money |
| `0x06` | string |
| `0x07` | bytes |
| `0x08` | timestamp |
| `0x09` | date |
| `0x0a` | uuid |
| `0x0b` | enum |
| `0x0c` | optional |
| `0x0d` | list |
| `0x0e` | record |
| `0x0f` | vector |
| `0x10` | patch |

### Expression

| Tag | Variant |
|---:|---|
| `0x01` | constant |
| `0x02` | input field |
| `0x03` | complete binding |
| `0x04` | bound field |
| `0x05` | schema field |
| `0x06` | source-event field |
| `0x07` | tx.time |
| `0x08` | tx.date |
| `0x09` | unary |
| `0x0a` | binary |
| `0x0b` | root-validation field |
| `0x0c` | service-owned command value |
| `0x0d` | collection element |
| `0x0e` | collection element field |

### Unary operator

| Tag | Variant |
|---:|---|
| `0x01` | not |
| `0x02` | negate |
| `0x03` | hour |
| `0x04` | day |
| `0x05` | week |
| `0x06` | month |
| `0x07` | year |

### Binary operator

| Tag | Variant |
|---:|---|
| `0x01` | multiply |
| `0x02` | divide |
| `0x03` | add |
| `0x04` | subtract |
| `0x05` | equal |
| `0x06` | not-equal |
| `0x07` | less |
| `0x08` | less-equal |
| `0x09` | greater |
| `0x0a` | greater-equal |
| `0x0b` | and |
| `0x0c` | or |
| `0x0d` | coalesce |
| `0x0e` | apply-patch |

### Key purpose

| Tag | Variant |
|---:|---|
| `0x01` | entity |
| `0x02` | partition |
| `0x03` | conflict |
| `0x04` | index |

### Binding mode

| Tag | Variant |
|---:|---|
| `0x01` | read |
| `0x02` | mutate |
| `0x03` | create |
| `0x04` | delete |
| `0x05` | initialize or mutate |
| `0x06` | observe or initialize |

### Command decision action

| Tag | Variant |
|---:|---|
| `0x01` | apply |
| `0x02` | no effect |
| `0x03` | reject command |

### Delete policy mode

| Tag | Variant |
|---:|---|
| `0x01` | no inbound relationship |
| `0x02` | indexed restrict |
| `0x03` | bounded one-hop cascade |

### Delete check mode

| Tag | Variant |
|---:|---|
| `0x01` | no inbound relationship |
| `0x02` | transaction-current indexed restrict |
| `0x03` | transaction-current bounded one-hop cascade |

### Instruction

| Tag | Variant |
|---:|---|
| `0x01` | require |
| `0x02` | set field |
| `0x03` | emit event |
| `0x04` | return |
| `0x05` | workflow transition |
| `0x06` | workflow lease |
| `0x07` | set production embedding |
| `0x08` | overwrite field |

### Service-owned command value

| Tag | Variant |
|---:|---|
| `0x01` | uuid v7 |
| `0x02` | transaction time |

### Execution class

| Tag | Variant |
|---:|---|
| `0x01` | read-only |
| `0x02` | idempotent mutation |

### Command invocation class

| Tag | Variant |
|---:|---|
| `0x01` | application |
| `0x02` | operator-only reimport |

### Secret reveal destination

| Tag | Variant |
|---:|---|
| `0x01` | entity field |
| `0x02` | event field |
| `0x03` | outcome field |

### Retry policy

| Tag | Variant |
|---:|---|
| `0x01` | bounded full reevaluation |

### Capability requirement

| Tag | Variant |
|---:|---|
| `0x01` | invoke command |

### Projection aggregation

| Tag | Variant |
|---:|---|
| `0x01` | count |
| `0x02` | sum |
| `0x03` | min |
| `0x04` | max |
| `0x05` | mean |

### Projection frontier

| Tag | Variant |
|---:|---|
| `0x01` | transactionally ordered |

### Compatibility class

| Tag | Variant |
|---:|---|
| `0x01` | compatible |
| `0x02` | explicit version |
| `0x03` | incompatible |
| `0x04` | migration required |

### Migration step

| Tag | Variant |
|---:|---|
| `0x01` | rename identity |
| `0x02` | retire identity |
| `0x03` | set field |
| `0x04` | replace field |
| `0x05` | require entity |
| `0x06` | rekey entity |
| `0x07` | map enum |
| `0x08` | rebuild index |
| `0x09` | validate relationship |
| `0x0a` | validate unique |
| `0x0b` | validate invariant |
| `0x0c` | rebuild projection |
| `0x0d` | acknowledge repartition |
| `0x0e` | acknowledge aggregate |
| `0x0f` | acknowledge conflict |
| `0x10` | acknowledge role |
| `0x11` | acknowledge row policy |

### Migration conversion

| Tag | Variant |
|---:|---|
| `0x01` | identity |
| `0x02` | wrap optional |
| `0x03` | assert unwrap optional |
| `0x04` | checked i64 to u64 |
| `0x05` | checked u64 to i64 |
| `0x06` | exact decimal |
| `0x07` | assert bounded narrow |
| `0x08` | list elements |
| `0x09` | UUID to string |
| `0x0a` | string to UUID |

### Schema artifact

| Tag | Variant |
|---:|---|
| `0x01` | entity record |
| `0x02` | durable event payload |
| `0x03` | command input |
| `0x04` | command outcome union |
| `0x05` | projection result row |

### Record allocation owner

| Tag | Variant |
|---:|---|
| `0x01` | entity |
| `0x02` | event |
| `0x03` | command input |
| `0x04` | command outcome |
| `0x05` | projection result |
| `0x06` | command service value |

### Invariant identity owner

| Tag | Variant |
|---:|---|
| `0x01` | entity |
| `0x02` | aggregate |

### Index identity owner

| Tag | Variant |
|---:|---|
| `0x01` | entity |

### Outcome allocation owner

| Tag | Variant |
|---:|---|
| `0x01` | command |

### Enum-variant allocation owner

| Tag | Variant |
|---:|---|
| `0x01` | enum |

## Exact Tagged Variant Payloads

Each row lists all bytes immediately following the tag, in byte order. `empty` means the tag has no payload bytes.

### RecordTypeRef

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | entity | `entity_type`: EntityTypeId as u32 |
| `0x02` | event | `event_type`: EventTypeId as u32 |
| `0x03` | command input | `command_id`: CommandId as u32 |
| `0x04` | command outcome | `command_id`: CommandId as u32; `outcome_id`: OutcomeId as u32 |
| `0x05` | projection result | `projection_id`: ProjectionId as u32 |

### ValueType

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | bool | empty |
| `0x02` | i64 | empty |
| `0x03` | u64 | empty |
| `0x04` | decimal | `precision`: u8 in 1..=38; `scale`: u8 in 0..=precision |
| `0x05` | money | `currency`: exactly 3 uppercase ASCII bytes |
| `0x06` | string | `maximum_utf8_bytes`: u32 |
| `0x07` | bytes | `maximum_bytes`: u32 |
| `0x08` | timestamp | empty |
| `0x09` | date | empty |
| `0x0a` | uuid | empty |
| `0x0b` | enum | `enum_type`: EnumTypeId as u32 |
| `0x0c` | optional | `inner_type`: recursive ValueType |
| `0x0d` | list | `element_type`: recursive ValueType; `maximum_entries`: u32 |
| `0x0e` | record | `record_type`: RecordTypeRef tag plus exact selected payload |
| `0x0f` | vector | `dimension`: u32 in 1..=4096 |
| `0x10` | patch | `inner_type`: recursive ValueType |

### KeyPurpose

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | entity | `entity_type`: EntityTypeId as u32 |
| `0x02` | partition | `aggregate_id`: AggregateTypeId as u32 |
| `0x03` | conflict | `aggregate_id`: AggregateTypeId as u32 |
| `0x04` | index | `index_id`: IndexId as u32; `entity_type`: EntityTypeId as u32 |

### TypedExpression

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | constant | `result_type`: ValueType tag plus exact selected payload; `canonical_value`: u32 byte length + one complete ADR-0011 canonical-value v1 document |
| `0x02` | input field | `result_type`: ValueType tag plus exact selected payload; `field`: FieldId as u32 |
| `0x03` | complete binding | `result_type`: ValueType tag plus exact selected payload; `binding`: BindingId as u32 |
| `0x04` | bound field | `result_type`: ValueType tag plus exact selected payload; `binding`: BindingId as u32; `field`: FieldId as u32 |
| `0x05` | schema field | `result_type`: ValueType tag plus exact selected payload; `entity_type`: EntityTypeId as u32; `field`: FieldId as u32 |
| `0x06` | source-event field | `result_type`: ValueType tag plus exact selected payload; `field`: FieldId as u32 |
| `0x07` | tx.time | `result_type`: ValueType tag plus exact selected payload |
| `0x08` | tx.date | `result_type`: ValueType tag plus exact selected payload |
| `0x09` | unary | `result_type`: ValueType tag plus exact selected payload; `operator`: Unary operator tag as u8; `operand`: ExprId as u32 |
| `0x0a` | binary | `result_type`: ValueType tag plus exact selected payload; `operator`: Binary operator tag as u8; `left`: ExprId as u32; `right`: ExprId as u32 |
| `0x0b` | root-validation field | `result_type`: ValueType tag plus exact selected payload; `read`: RootValidationReadId as u32; `field`: FieldId as u32 |
| `0x0c` | service-owned command value | `result_type`: ValueType tag plus exact selected payload; `field`: FieldId as u32 |
| `0x0d` | collection element | `result_type`: ValueType tag plus exact selected payload |
| `0x0e` | collection element field | `result_type`: ValueType tag plus exact selected payload; `field`: FieldId as u32 |

### Instruction

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | require | `requirement_index`: u32; `predicate`: ExprId as u32; `reject`: OutcomeConstruction |
| `0x02` | set field | `binding`: BindingId as u32; `field`: FieldId as u32; `value`: ExprId as u32 |
| `0x03` | emit event | `event`: EventConstruction |
| `0x04` | return | `outcome`: OutcomeConstruction |
| `0x05` | workflow transition | `binding`: BindingId as u32; `state_field`: FieldId as u32; `source_states`: u32 count + EnumVariantId[]; `destination`: EnumVariantId as u32; `expected_revision`: ExprId as u32; `stale`: OutcomeConstruction; `illegal`: OutcomeConstruction |
| `0x06` | workflow lease | `binding`: BindingId as u32; `fields`: WorkflowLeaseFields; `operation`: tagged WorkflowLeaseOperation |
| `0x07` | set production embedding | `binding`: BindingId as u32; `field`: FieldId as u32; `value`: ExprId as u32; `model_identity`: ExprId as u32; `model_version`: ExprId as u32 |
| `0x08` | overwrite field | `binding`: BindingId as u32; `field`: FieldId as u32; `value`: ExprId as u32 |

### CommandDecisionActionV1

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | apply | `bindings`: u32 count + canonical BindingId[]; `instructions`: u32 count + Instruction[] |
| `0x02` | no effect | empty |
| `0x03` | reject command | `outcome`: OutcomeConstruction |

### WorkflowLeaseOperation

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | claim | `owner`: ExprId; `duration_seconds`: ExprId; `expected_revision`: ExprId; `stale`: OutcomeConstruction; `unavailable`: OutcomeConstruction; `invalid`: OutcomeConstruction; `exhausted`: OutcomeConstruction |
| `0x02` | renew | `owner`: ExprId; `fencing_token`: ExprId; `duration_seconds`: ExprId; `expected_revision`: ExprId; `stale`: OutcomeConstruction; `invalid`: OutcomeConstruction; `expired`: OutcomeConstruction; `exhausted`: OutcomeConstruction |
| `0x03` | release | `owner`: ExprId; `fencing_token`: ExprId; `expected_revision`: ExprId; `stale`: OutcomeConstruction; `invalid`: OutcomeConstruction |
| `0x04` | expire | `expected_revision`: ExprId; `stale`: OutcomeConstruction; `active`: OutcomeConstruction |
| `0x05` | fence | `owner`: ExprId; `fencing_token`: ExprId; `expected_revision`: ExprId; `stale`: OutcomeConstruction; `invalid`: OutcomeConstruction; `expired`: OutcomeConstruction |

### CapabilityRequirement

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | invoke command | `lineage`: string; `command_id`: CommandId as u32 |

### ProjectionAggregation

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | count | `expression_present`: Boolean = 0x00 |
| `0x02` | sum | `expression_present`: Boolean = 0x01; `expression`: ExprId as u32 |
| `0x03` | min | `expression_present`: Boolean = 0x01; `expression`: ExprId as u32 |
| `0x04` | max | `expression_present`: Boolean = 0x01; `expression`: ExprId as u32 |
| `0x05` | mean | `expression_present`: Boolean = 0x01; `expression`: ExprId as u32 |

### SchemaArtifactKey

| Tag | Variant | Ordered payload after tag |
|---:|---|---|
| `0x01` | entity record | `entity_type`: EntityTypeId as u32 |
| `0x02` | durable event payload | `event_type`: EventTypeId as u32 |
| `0x03` | command input | `command_id`: CommandId as u32 |
| `0x04` | command outcome union | `command_id`: CommandId as u32 |
| `0x05` | projection result row | `projection_id`: ProjectionId as u32 |

## Lineage Owner Matrix

Owner kind `0x00` and count `0` encode no owner. Index and invariant allocation states are global even though their identity keys carry the contextual owner shown. Scoped field, outcome, and enum-variant allocation paths equal their identity owner paths.

| Namespace | Allocation owner kind/count | Identity owner | Identity owner kind/count |
|---|---:|---|---:|
| `0x01` entity | `0x00` / 0 | none | `0x00` / 0 |
| `0x02` event | `0x00` / 0 | none | `0x00` / 0 |
| `0x03` enum | `0x00` / 0 | none | `0x00` / 0 |
| `0x04` aggregate | `0x00` / 0 | none | `0x00` / 0 |
| `0x05` command | `0x00` / 0 | none | `0x00` / 0 |
| `0x06` projection | `0x00` / 0 | none | `0x00` / 0 |
| `0x07` index | `0x00` / 0 | entity | `0x01` / 1 |
| `0x08` invariant | `0x00` / 0 | entity | `0x01` / 1 |
| `0x08` invariant | `0x00` / 0 | aggregate | `0x02` / 1 |
| `0x09` field | `0x01` / 1 | entity | `0x01` / 1 |
| `0x09` field | `0x02` / 1 | event | `0x02` / 1 |
| `0x09` field | `0x03` / 1 | command input | `0x03` / 1 |
| `0x09` field | `0x06` / 1 | command service value | `0x06` / 1 |
| `0x09` field | `0x04` / 2 | command outcome | `0x04` / 2 |
| `0x09` field | `0x05` / 1 | projection result | `0x05` / 1 |
| `0x0a` outcome | `0x01` / 1 | command | `0x01` / 1 |
| `0x0b` enum variant | `0x01` / 1 | enum | `0x01` / 1 |

## Compatibility Code Registry

Each compatibility entry encodes its exact eight-byte ASCII code through normal string framing, followed by the affected-path string. The code fixes the entry class; the report overall is the maximum class.

| Code | Required class tag | Meaning |
|---|---:|---|
| `RDB-K001` | `0x01` | no semantic change |
| `RDB-K010` | `0x01` | added command |
| `RDB-K011` | `0x01` | added event |
| `RDB-K012` | `0x01` | added projection |
| `RDB-K013` | `0x01` | added optional field |
| `RDB-K014` | `0x01` | added enum |
| `RDB-K015` | `0x01` | added entity |
| `RDB-K016` | `0x01` | added aggregate containing only newly added entities |
| `RDB-K020` | `0x02` | added outcome |
| `RDB-K021` | `0x02` | added optional outcome field |
| `RDB-K022` | `0x02` | added enum variant |
| `RDB-K023` | `0x02` | added checked deletion policy |
| `RDB-K030` | `0x04` | added required field |
| `RDB-K031` | `0x04` | added index over existing state |
| `RDB-K032` | `0x04` | added relationship over existing state |
| `RDB-K033` | `0x04` | added uniqueness rule over existing state |
| `RDB-K034` | `0x04` | added invariant over existing state |
| `RDB-K035` | `0x04` | added projection requiring historical backfill |
| `RDB-K036` | `0x04` | semantic rename retaining stable ID |
| `RDB-K100` | `0x03` | removed identity |
| `RDB-K101` | `0x03` | tombstone resurrection |
| `RDB-K102` | `0x03` | stable ID reuse |
| `RDB-K103` | `0x03` | type change |
| `RDB-K104` | `0x03` | key-layout change |
| `RDB-K105` | `0x03` | idempotency change |
| `RDB-K106` | `0x03` | partition/conflict change |
| `RDB-K107` | `0x03` | invariant change |
| `RDB-K108` | `0x03` | outcome change |
| `RDB-K109` | `0x03` | event change |
| `RDB-K110` | `0x03` | existing plan change |
| `RDB-K111` | `0x03` | unsupported addition |
| `RDB-K112` | `0x03` | executable IR version change |

## Stable Affected-Path Grammar and Order

Every path is either `contract` or starts with one root stable ID: `aggregate:<id>`, `command:<id>`, `entity:<id>`, `enum:<id>`, `event:<id>`, or `projection:<id>`. Allowed descendants are `aggregate:<id>/invariant:<id>`; `entity:<id>/{field|index|invariant}:<id>`; `enum:<id>/variant:<id>`; `{event|projection}:<id>/field:<id>`; `command:<id>/input/field:<id>`; and `command:<id>/outcome:<id>[/field:<id>]`. Every `<id>` is a one-based `u32` in shortest decimal spelling, with no leading zero. No other root, literal, descendant, or empty segment is valid.

Compatibility entries order first by the exact eight-byte code, then by structured affected path. Path segments compare their listed ASCII kind/literal, then numeric stable ID; a path prefix precedes its descendants. Numeric comparison therefore places ID 2 before IDs 10 and 11 at every nesting level. Duplicate code/path pairs reject.

## Ordered Nested Layouts

Fields below are listed in exact byte order. A collection field includes its count immediately before its listed elements.

### ContractBundle

| # | Field | Encoding |
|---:|---|---|
| 1 | `magic` | ASCII `RIFFDB-BUNDLE\0` |
| 2 | `bundle_format_version` | u32 in 1..=27 |
| 3 | `grammar_version` | u32 in 1..=27; must equal the bundle version |
| 4 | `executable_ir_version` | u32 in 1..=27; must equal the bundle version |
| 5 | `compiler_version` | nonempty ASCII compiler semantic-version identity string, <=64 bytes |
| 6 | `contract_lineage` | string |
| 7 | `contract_version` | u64 |
| 8 | `parent` | optional ParentBundleRef |
| 9 | `source_hash` | 32 bytes |
| 10 | `plan_root_hash` | 32 bytes |
| 11 | `ledger` | LineageLedgerV1 |
| 12 | `schema` | StructuralSchema |
| 13 | `workflows` | IR v2+: u32 count + WorkflowSchema[]; omitted in v1 |
| 14 | `row_policies` | IR v4+: RowPolicyCatalogV1; omitted in v1-v3 |
| 15 | `commands` | u32 count + CommandBundleEntry[] |
| 16 | `projections` | u32 count + ProjectionBundleEntry[] |
| 17 | `schema_artifacts` | u32 count + GeneratedSchemaArtifact[] |
| 18 | `mcp_names` | McpCommandNameRegistryV2 |
| 19 | `compatibility` | CompatibilityReport |

### ParentBundleRef

| # | Field | Encoding |
|---:|---|---|
| 1 | `contract_version` | u64 |
| 2 | `bundle_hash` | 32 bytes |

### LineageLedgerV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `version` | u32 = 1 or 2 |
| 2 | `allocations` | u32 count + LineageAllocation[] |
| 3 | `aliases` | ledger v2 only: u32 count + LineageAlias[] |

### LineageAllocation

| # | Field | Encoding |
|---:|---|---|
| 1 | `namespace_tag` | Stable ID namespace tag |
| 2 | `owner_kind` | contextual owner tag |
| 3 | `owner_ids` | u8 count + u32[] |
| 4 | `max_allocated` | u32 |
| 5 | `entries` | u32 count + LineageEntry[] |

### LineageEntry

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | u32 |
| 2 | `identity_owner_kind` | contextual owner tag |
| 3 | `identity_owner_ids` | u8 count + u32[] |
| 4 | `name` | string |
| 5 | `state` | Lineage entry state tag |

### LineageAlias

| # | Field | Encoding |
|---:|---|---|
| 1 | `namespace_tag` | Stable ID namespace tag |
| 2 | `identity_owner_kind` | contextual owner tag |
| 3 | `identity_owner_ids` | u8 count + u32[] |
| 4 | `name` | string |
| 5 | `id` | u32 existing allocation ID |

### StructuralSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `entities` | u32 count + EntitySchema[] |
| 2 | `events` | u32 count + EventSchema[] |
| 3 | `enums` | u32 count + EnumSchema[] |
| 4 | `aggregates` | u32 count + AggregateSchema[] |
| 5 | `relationships` | optional u32 marker 0xfffffffe + u32 count + RelationshipSchema[]; omitted when empty |
| 6 | `unique_keys` | optional u32 marker 0xfffffffd + u32 count + UniqueKeySchema[]; omitted when empty |
| 7 | `delete_policies` | IR v5+: optional u32 marker 0xfffffffc + u32 count + DeletePolicySchemaV1[]; omitted when empty |
| 8 | `vector_field_specs` | IR v6+: optional u32 marker 0xfffffffb (0xffffffef with ADR-0339 limits) + u32 count + VectorFieldSpecV1[]; omitted when empty |
| 9 | `secret_field_specs` | IR v8+: optional u32 marker 0xfffffff8 + u32 count + SecretFieldSpecV1[]; omitted when empty |
| 10 | `vector_ann_specs` | IR v12+: optional u32 marker 0xfffffff7 + u32 count + VectorAnnSpecV1[]; omitted when empty |
| 11 | `vector_production_specs` | IR v15+: optional u32 marker 0xfffffff5 + u32 count + VectorProductionSpecV1[]; omitted when empty |
| 12 | `text_index_specs` | IR v20+: optional u32 marker 0xfffffff4 + u32 count + TextIndexSpecV1[]; omitted when empty |

### RelationshipSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `name` | string |
| 2 | `source_entity` | EntityTypeId |
| 3 | `source_fields` | u32 count + FieldId[] |
| 4 | `target_entity` | EntityTypeId |
| 5 | `target_fields` | u32 count + FieldId[] |

### UniqueKeySchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `name` | string |
| 2 | `source_entity` | EntityTypeId |
| 3 | `index_id` | IndexId |
| 4 | `fields` | u32 count + FieldId[] |

### DeletePolicySchemaV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `target_entity` | EntityTypeId |
| 2 | `mode` | delete policy mode tag |
| 3 | `restrict_payload` | for restrict only: source EntityTypeId + reverse IndexId |
| 4 | `cascade_payload` | for cascade only: u32 count + canonical (source EntityTypeId, relationship string, reverse IndexId, u32 maximum)[] |

### VectorFieldSpecV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `entity` | EntityTypeId |
| 2 | `field` | FieldId |
| 3 | `metric` | distance metric tag (0x01 cosine, 0x02 euclidean, 0x03 dot_product) |
| 4 | `source_fields` | u32 count + FieldId[] |
| 5 | `stale_entity_count_threshold` | u64 declared stale-entity count threshold |
| 6 | `staleness_max_lag_commits` | only under marker 0xffffffef: bool + optional u64 |
| 7 | `staleness_max_age_ms` | only under marker 0xffffffef: bool + optional u64 |

### SecretFieldSpecV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `entity` | EntityTypeId |
| 2 | `field` | FieldId |

### VectorAnnSpecV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `entity` | EntityTypeId |
| 2 | `field` | FieldId |
| 3 | `row_threshold` | u32 rows per organization (1..=1048576) |
| 4 | `recall_target_bps` | u32 basis points (1..=10000) |

### VectorProductionSpecV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `entity` | EntityTypeId |
| 2 | `field` | FieldId |
| 3 | `model_identity` | string (1..=256 bytes) |
| 4 | `current_model_version` | string (1..=256 bytes) |
| 5 | `replay_age_seconds` | u64 (1..=31536000) |
| 6 | `replay_bytes` | u64 (1..=1099511627776) |
| 7 | `replay_backlog` | u64 (1..=100000000) |

### TextIndexSpecV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `entity` | EntityTypeId |
| 2 | `index` | IndexId |
| 3 | `analyzer` | u8 (0x01 keyword_v1, 0x02 standard_v1, 0x03 english_stem_v1, 0x04 english_stem_v2) |
| 4 | `source_fields` | u32 count + canonical (FieldId, u32 weight)[] |
| 5 | `stale_entity_count_threshold` | u32 positive stale-entity count threshold |
| 6 | `replay_age_seconds` | u64 (1..=31536000) |
| 7 | `replay_bytes` | u64 (1..=1099511627776) |
| 8 | `replay_backlog` | u64 (1..=100000000) |
| 9 | `result_model` | u8 (0x01 boolean_v1) |
| 10 | `max_terms` | u32 (1..=1024) |
| 11 | `max_candidates` | u32 (1..=1000000) |
| 12 | `max_results` | u32 (1..=65536 and <= max_candidates) |

### EntitySchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | u32 |
| 2 | `name` | string |
| 3 | `record` | RecordSchema |
| 4 | `primary_key_fields` | u32 count + FieldId[] |
| 5 | `primary_key` | KeySchema |
| 6 | `invariants` | u32 count + InvariantPlan[] |
| 7 | `indexes` | u32 count + IndexSchema[] |

### EventSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | u32 |
| 2 | `name` | string |
| 3 | `payload` | RecordSchema |
| 4 | `partition` | optional u64 magic 0xfffffffcffffffff + EventPartitionSchema; omitted when absent |

### EventPartitionSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `fields` | u32 count + FieldId[] |
| 2 | `key_schema` | aggregate-namespaced partition KeySchema |

### EnumSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | u32 |
| 2 | `name` | string |
| 3 | `variants` | u32 count + EnumVariantSchema[] |

### EnumVariantSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | u32 |
| 2 | `name` | string |

### AggregateSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | u32 |
| 2 | `name` | string |
| 3 | `root` | EntityTypeId |
| 4 | `children` | u32 count + EntityTypeId[] |
| 5 | `keys` | AggregateKeyPlan |
| 6 | `invariants` | u32 count + InvariantPlan[] |

### AggregateKeyPlan

| # | Field | Encoding |
|---:|---|---|
| 1 | `expressions` | ExpressionArena |
| 2 | `partition_expression` | ExprId |
| 3 | `conflict_expressions` | u32 count + ExprId[] |
| 4 | `partition_schema` | KeySchema |
| 5 | `conflict_schema` | KeySchema |

### InvariantPlan

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | InvariantId |
| 2 | `name` | string |
| 3 | `expressions` | ExpressionArena |
| 4 | `predicate` | ExprId |

### IndexSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | IndexId |
| 2 | `name` | string |
| 3 | `fields` | u32 count + FieldId[] |
| 4 | `key_schema` | KeySchema |
| 5 | `cover_fields` | IR v14+: extension marker + u32 count + FieldId[]; omitted in v1-v13 |

### RecordSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `owner` | RecordTypeRef |
| 2 | `fields` | u32 count + FieldSchema[] |

### FieldSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | FieldId |
| 2 | `name` | string |
| 3 | `value_type` | ValueType |

### KeySchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `codec_version` | u32 = 1 |
| 2 | `purpose` | KeyPurpose tag plus exact selected payload |
| 3 | `components` | u32 count + KeyComponentSchema[] |
| 4 | `maximum_encoded_bytes` | u32 |
| 5 | `entity_key_schema` | optional nested KeySchema |

### KeyComponentSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `value_type` | ValueType |
| 2 | `enum_variants` | u32 count + EnumVariantId[] |
| 3 | `maximum_payload_bytes` | u32 |

### ExpressionArena

| # | Field | Encoding |
|---:|---|---|
| 1 | `nodes` | u32 count + TypedExpression[] |

### WorkflowSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `name` | string |
| 2 | `entity` | EntityTypeId |
| 3 | `state_field` | FieldId |
| 4 | `state_enum` | EnumTypeId |
| 5 | `initial_state` | IR v9+: optional EnumVariantId; omitted in v2-v8 |
| 6 | `transitions` | u32 count + WorkflowTransitionSchema[] |
| 7 | `lease` | optional WorkflowLeaseSchema |

### WorkflowTransitionSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `name` | string |
| 2 | `source_states` | nonempty u32 count + canonical EnumVariantId[] |
| 3 | `destination` | EnumVariantId |

### WorkflowLeaseSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `name` | string |
| 2 | `owner_field` | FieldId of optional UUID |
| 3 | `expiry_field` | FieldId of optional timestamp |
| 4 | `fencing_token_field` | FieldId of u64 |
| 5 | `attempt_field` | optional FieldId of u64 |
| 6 | `minimum_duration_seconds` | nonzero u64 |
| 7 | `maximum_duration_seconds` | u64 <= 86400 and >= minimum |

### WorkflowLeaseFields

| # | Field | Encoding |
|---:|---|---|
| 1 | `owner_field` | FieldId of optional UUID |
| 2 | `expiry_field` | FieldId of optional timestamp |
| 3 | `fencing_token_field` | FieldId of u64 |
| 4 | `attempt_field` | optional FieldId of u64 |
| 5 | `minimum_duration_seconds` | nonzero u64 |
| 6 | `maximum_duration_seconds` | u64 <= 86400 and >= minimum |

### CommandBundleEntry

| # | Field | Encoding |
|---:|---|---|
| 1 | `command_id` | CommandId |
| 2 | `name` | string |
| 3 | `contract_version` | u64 |
| 4 | `plan_hash` | 32 bytes |
| 5 | `semantics` | CommandSemantics with display names |

### CommandSemantics

| # | Field | Encoding |
|---:|---|---|
| 1 | `input` | RecordSchema |
| 2 | `service_values` | IR v2+: u32 count + (FieldId, optional display name, ValueType, ServiceValueKind tag)[]; omitted in v1 |
| 3 | `outcomes` | u32 count + OutcomeSchema[] |
| 4 | `success_outcome` | OutcomeId |
| 5 | `idempotency_input` | optional FieldId |
| 6 | `input_schema_hash` | 32 bytes |
| 7 | `output_schema_hash` | 32 bytes |
| 8 | `collection_expansion` | IR v5+: optional CollectionExpansionPlanV1; omitted in v1-v4 |
| 9 | `expressions` | ExpressionArena |
| 10 | `bindings` | u32 count + BindingPlan[] |
| 11 | `root_validation_reads` | u32 count + RootValidationReadPlan[] |
| 12 | `relationship_checks` | u32 count + RelationshipCheckPlan[] when StructuralSchema declares any relationship; otherwise omitted |
| 13 | `delete_checks` | IR v5+: u32 count + DeleteCheckPlanV1[]; omitted in v1-v4 |
| 14 | `locality` | LocalityPlan |
| 15 | `commit_checks` | u32 count + CommitCheckPlan[] |
| 16 | `instructions` | u32 count + Instruction[] |
| 17 | `decisions` | IR v18+: u32 count + CommandDecisionPlanV1[]; omitted in v1-v17 |
| 18 | `secret_reveals` | IR v11+: u32 count + SecretRevealSpecV1[]; omitted in v1-v10 |
| 19 | `write_proofs` | IR v25+: u32 count <=4096 in assignment-location order. Location u8 1 + instruction u32, or u8 2 + decision/arm/instruction u32. Each has u32 evidence count (total <=4096), sorted unique: u8 1 initialization, 2 state-derived, 3 business check + requirement u32, 4 caller-version fence + requirement/advancement u32, 5 overwrite. Derived evidence is revalidated; absent in v1-v24 |
| 20 | `invocation_class` | IR v10+: Command invocation class tag; application in v1-v9 |
| 21 | `execution_class` | Execution class tag |
| 22 | `retry_policy` | Retry policy tag |
| 23 | `required_capability` | CapabilityRequirement tag plus exact selected payload |
| 24 | `entity_closure` | u32 count + EntitySchema[] |
| 25 | `aggregate_closure` | AggregateSchema |
| 26 | `event_closure` | u32 count + EventSchema[] |

### SecretRevealSpecV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `source_binding` | BindingId |
| 2 | `source_field` | FieldId |
| 3 | `expression` | ExprId |
| 4 | `destination` | Secret reveal destination tag plus two u32 IDs |

### CollectionExpansionPlanV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `input_field` | FieldId of one bounded list command input |
| 2 | `minimum_elements` | u32 in 1..=maximum_elements |
| 3 | `maximum_elements` | u32 <= 256 in IR V5-V22 or <= 1024 in IR V23+, equal to the input list maximum |
| 4 | `element_type` | exact ValueType of the list element |
| 5 | `first_binding` | dense BindingId |
| 6 | `binding_count` | nonzero u32 consecutive template bindings |
| 7 | `first_instruction` | dense zero-based u32 instruction position |
| 8 | `instruction_count` | u32 consecutive template instructions; zero is valid for delete-only expansion |
| 9 | `duplicate_policy` | u8 = 0x01 (reject) |
| 10 | `maximum_aggregate_element_bytes` | IR v16+: Boolean presence followed by u32 in 1..=8 MiB when present; omitted in IR v5-v15 |
| 11 | `maximum_copy_coefficient` | IR v16+: u32 in 1..=4096 exactly when maximum_aggregate_element_bytes is present; compiler-derived and revalidated on decode; omitted in IR v5-v15 |

### CommandDecisionPlanV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `binding` | BindingId of one deferred initialized observation |
| 2 | `collection_local` | Boolean |
| 3 | `when_arms` | u32 count in 1..=8 + CommandDecisionArmV1[] in source order |
| 4 | `else_action` | CommandDecisionActionV1 tag plus exact selected payload |

### CommandDecisionArmV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `predicate` | ExprId of total Boolean expression |
| 2 | `action` | CommandDecisionActionV1 tag plus exact selected payload |

### OutcomeSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | OutcomeId |
| 2 | `name` | string |
| 3 | `payload` | RecordSchema |

### BindingPlan

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | BindingId |
| 2 | `name` | string |
| 3 | `mode` | Binding mode tag |
| 4 | `entity_type` | EntityTypeId |
| 5 | `key_schema` | KeySchema |
| 6 | `key_expressions` | u32 count + ExprId[] |
| 7 | `accessed_fields` | u32 count + FieldId[] |
| 8 | `complete_record_access` | Boolean |
| 9 | `failure` | OutcomeConstruction |
| 10 | `restriction_failure` | IR v6+: Boolean + optional OutcomeConstruction; omitted in v1-v5 |
| 11 | `cascade_failure` | IR v13+: Boolean + optional OutcomeConstruction; omitted in v1-v12 |
| 12 | `indexed_selection` | IR v26+: Boolean + optional (IndexId u32, prefix expression count u32 in 1..=1024, ExprId u32[]). Only one ordinary mutate binding; input-only canonical equality prefix proves partition and complete conflict ownership. Omitted in v1-v25 |

### RootValidationReadPlan

| # | Field | Encoding |
|---:|---|---|
| 1 | `id` | RootValidationReadId |
| 2 | `source_binding` | BindingId |
| 3 | `root_entity` | EntityTypeId |
| 4 | `key_schema` | KeySchema |
| 5 | `key_expressions` | u32 count + ExprId[] |
| 6 | `accessed_fields` | u32 count + FieldId[] |

### RelationshipCheckPlan

| # | Field | Encoding |
|---:|---|---|
| 1 | `relationship_name` | string |
| 2 | `source_binding` | BindingId |
| 3 | `target_binding` | BindingId |

### DeleteCheckPlanV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `binding` | BindingId of one delete binding |
| 2 | `mode` | Delete check mode tag |
| 3 | `restrict_source_entity` | EntityTypeId only for indexed restrict |
| 4 | `restrict_index` | IndexId only for indexed restrict |
| 5 | `cascade_payload` | for cascade only: u32 count + canonical (source EntityTypeId, relationship string, reverse IndexId, u32 maximum)[] |

### LocalityPlan

| # | Field | Encoding |
|---:|---|---|
| 1 | `aggregate_id` | AggregateTypeId |
| 2 | `partition_schema` | KeySchema |
| 3 | `partition_expression` | ExprId |
| 4 | `conflict_derivations` | u32 count + ConflictDerivationPlan[] |

### ConflictDerivationPlan

| # | Field | Encoding |
|---:|---|---|
| 1 | `schema` | KeySchema |
| 2 | `expressions` | u32 count + ExprId[] |

### CommitCheckPlan

| # | Field | Encoding |
|---:|---|---|
| 1 | `invariant_id` | InvariantId |
| 2 | `predicate` | ExprId |
| 3 | `source_bindings` | u32 count + BindingId[] |
| 4 | `root_validation_reads` | u32 count + RootValidationReadId[] |

### ObjectConstruction

| # | Field | Encoding |
|---:|---|---|
| 1 | `record` | RecordTypeRef |
| 2 | `fields` | u32 count + (FieldId, ExprId)[] |

### OutcomeConstruction

| # | Field | Encoding |
|---:|---|---|
| 1 | `outcome_id` | OutcomeId |
| 2 | `payload` | ObjectConstruction |

### EventConstruction

| # | Field | Encoding |
|---:|---|---|
| 1 | `event_type` | EventTypeId |
| 2 | `payload` | ObjectConstruction |

### ProjectionBundleEntry

| # | Field | Encoding |
|---:|---|---|
| 1 | `projection_id` | ProjectionId |
| 2 | `name` | string |
| 3 | `plan_hash` | 32 bytes |
| 4 | `semantics` | ProjectionSemantics |

### ProjectionSemantics

| # | Field | Encoding |
|---:|---|---|
| 1 | `source_event` | EventTypeId |
| 2 | `expressions` | ExpressionArena |
| 3 | `filter` | optional ExprId |
| 4 | `key_expressions` | u32 count + ExprId[] |
| 5 | `measures` | u32 count + ProjectionMeasurePlan[] |
| 6 | `frontier` | Projection frontier tag |
| 7 | `group_schema` | ProjectionGroupSchema |

### ProjectionMeasurePlan

| # | Field | Encoding |
|---:|---|---|
| 1 | `field` | FieldSchema |
| 2 | `aggregation` | ProjectionAggregation tag plus exact selected payload |

### ProjectionGroupSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `projection_id` | ProjectionId |
| 2 | `codec_version` | u32 = 1 |
| 3 | `components` | u32 count + ProjectionGroupComponentSchema[] |
| 4 | `measures` | RecordSchema |
| 5 | `maximum_complete_key_bytes` | u32 |
| 6 | `maximum_stored_state_bytes` | u32 |

### ProjectionGroupComponentSchema

| # | Field | Encoding |
|---:|---|---|
| 1 | `value_type` | ValueType |
| 2 | `enum_variants` | u32 count + EnumVariantId[] |
| 3 | `maximum_framed_bytes` | u32 |

### RowPolicyCatalogV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `version` | u32 = 1 |
| 2 | `facts` | u32 count + PrincipalFactSchemaV1[] in symbolic-name order |
| 3 | `policies` | u32 count + RowPolicyPlanV1[] in symbolic-name order |

### PrincipalFactSchemaV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `name` | string |
| 2 | `value_type` | scalar ValueType or list<scalar, maximum <= 64> |

### RowPolicyPlanV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `name` | string |
| 2 | `entity` | EntityTypeId |
| 3 | `rules` | u32 count + RowPolicyRuleV1[] in operation-tag order |

### RowPolicyRuleV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `operation` | row-policy operation tag |
| 2 | `root` | u32 topologically ordered node index |
| 3 | `nodes` | u32 count + RowPolicyExpressionNodeV1[] |

### RowPolicyExpressionNodeV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `tag` | closed row-policy expression tag |
| 2 | `payload` | exact selected operand, node references, or indexed-exists payload |

### RowPolicyOperandV1

| # | Field | Encoding |
|---:|---|---|
| 1 | `source` | closed row-field/principal-id/principal-kind/principal-fact/constant tag and payload |
| 2 | `value_type` | ValueType |

### GeneratedSchemaArtifact

| # | Field | Encoding |
|---:|---|---|
| 1 | `key` | SchemaArtifactKey tag plus exact selected payload |
| 2 | `canonical_json` | bytes |
| 3 | `schema_hash` | 32 bytes |

### McpCommandNameRegistryV2

| # | Field | Encoding |
|---:|---|---|
| 1 | `version` | u32 = 1 |
| 2 | `lineage` | string |
| 3 | `source_contract_name` | string |
| 4 | `entries` | u32 count + McpCommandNameEntryV2[] |

### McpCommandNameEntryV2

| # | Field | Encoding |
|---:|---|---|
| 1 | `command_id` | CommandId |
| 2 | `source_command_name` | string |
| 3 | `tool_name` | string |

### CompatibilityReport

| # | Field | Encoding |
|---:|---|---|
| 1 | `overall` | Compatibility class tag |
| 2 | `entries` | u32 count + CompatibilityEntry[] |

### CompatibilityEntry

| # | Field | Encoding |
|---:|---|---|
| 1 | `code` | string containing one exact closed CompatibilityCode |
| 2 | `affected_path` | canonical StableAffectedPath string |

## Canonical Ordering and Bounds

- Stable-ID declarations and field registries are increasing and duplicate-free. Source identifiers and contract lineage names are at most 256 ASCII bytes; `compiler_version` is nonempty ASCII at most 64 bytes.
- Expression arenas are forward-only in dense `ExprId` order; unreachable nodes reject; expression and `ValueType` nesting depths are each at most 32.
- Root-validation reads are dense and ordered by the lowest source child `BindingId` in each structurally identical root-key derivation group.
- Commit checks order by invariant ID, source subjects, then root-validation subjects.
- Complete bundle size is at most 15 MiB; one generated JSON Schema artifact is at most 1 MiB and its exact byte size is checked before allocating the JSON tree; the artifact inventory is at most 20,480.
- Lineage entries and allocation states are each at most 262,144; total expression nodes are at most 131,072; declaration and command-item collections are at most 4,096; object/tuple constructions are at most 1,024 fields.
- `ValueType::string` and `ValueType::bytes` bounds are each 1..=1,048,576 bytes; `ValueType::list` bounds are 1..=65,535 entries. Irrespective of ADR-0011's general canonical-value collection limit, every list or record nested anywhere inside an executable-IR `Constant` is limited to 1,024 entries before allocation.
- Only currently required empty lineage allocation states are encoded; nonempty historical states persist.
- Repeated maps and sets are encoded in their declared canonical order. Stored hashes, schema artifacts, registry contents, and computed maxima are revalidated on decode.

## Root Validation Boundary

For a mutable child whose aggregate invariant needs the root and has no exact source root binding, the compiler emits one `RootValidationReadPlan`. The table occurs immediately after source bindings. Reads group only structurally identical checked root-key derivations and carry the lowest requiring source binding, exact root key schema, key expressions, and duplicate-free influential root fields. Empty fields are valid for a constant invariant because root presence and invariant application still matter. `RootValidationField` (`0x0b`) is legal only in commit-check predicates. Commit checks encode source and root subjects separately. Missing internal roots are integrity faults, never business outcomes.

## Typed Hash Payloads

The sequences below are canonical payloads supplied to the accepted [ADR-0011 typed SHA-256 frame](../../adr/0011-canonical-values-keys-and-hashing.md): `RIFFDB-HASH\0 || 0x01 || u16 domain_byte_length || domain_bytes || u64 payload_byte_length || payload_bytes`. They are not complete SHA-256 preimages by themselves. Every ordered durable layout above includes its listed name strings unconditionally. Name omission applies only to the hash payload helpers described here.

- Command domain payload: `RIFFDB-COMMAND-PLAN\0 || ir_version || CommandId || CommandSemantics || ReferencedEnumClosure`. It omits the command name, binding aliases, and declaration display names for entity, aggregate, invariant, index, event, and enum closures. Input, outcome-payload, nested record field, enum-variant, and outcome names remain encoded.
- Projection domain payload: `RIFFDB-PROJECTION-PLAN\0 || ir_version || ProjectionId || source EventSchema || ProjectionSemantics || ReferencedEnumClosure`. It omits the projection name, source-event declaration name, and enum declaration names; source payload, projection-group, measure field, and enum-variant names remain encoded.
- `ReferencedEnumClosure` contains every enum reached through the encoded command/projection value types or their referenced entity/event records, sorted by `EnumTypeId`; each entry encodes its stable `EnumTypeId` and complete variants in `EnumVariantId` order but omits the display-only enum declaration name. An unrelated enum is absent.
- Schema domain payload: `RIFFDB-SCHEMA-IR\0 || ir_version || StructuralSchema`; schema declaration, field, and enum-variant names are all encoded.
- Contract-root domain payload: `RIFFDB-CONTRACT-PLAN-ROOT\0 || ir_version || schema_hash || ordered (CommandId, PlanHash) pairs || ordered (ProjectionId, ProjectionPlanHash) pairs`.
- `ContractBundleHash` uses the bundle hash domain over complete `ContractBundle` bytes and is not embedded in its own payload.

### Hash-Only Ordered Layouts

#### ReferencedEnumClosure

| # | Field | Encoding |
|---:|---|---|
| 1 | `enums` | u32 count + entries in EnumTypeId order |
| 2 | `enum_id` | EnumTypeId |
| 3 | `variants` | u32 count + (EnumVariantId, string name)[] in EnumVariantId order |

## Projection Framing Review

Projection group codec version is `1`. The stored-state calculation includes exactly one 32-byte v1 stored-record framing reserve under accepted ADR-0017. It is sizing headroom, not persisted padding or an extension field. WP-065 must prove the reviewed generated `StoredProjectionStateV1` payload fits the computed maximum and the real `StoredEnvelope` fits the 16 MiB ceiling before any projection row is persisted; otherwise implementation stops for human review before changing this format.
