# Values and Identifiers

Generated schemas and clients preserve RiffDB values exactly. Do not substitute
JSON floating-point values for exact decimals or infer internal numeric
identities.

| Value | Public representation | Notes |
|---|---|---|
| UUID | Canonical lowercase UUID string | Any 128-bit value; no version or variant check (see [UUID values](#uuid-values)). Generated clients use native UUID types where available |
| Decimal | Exact generated decimal value/object | Never a JSON float |
| Money | Currency plus fixed-scale amount | Currency and scale are checked |
| Signed/unsigned integer | Checked integer | Low-level CLI tagged `i64`/`u64` values use decimal strings; generated schema-directed inputs may accept JSON integers |
| Vector | Finite binary32 component array | Length and declared field dimension are checked; no bytes alias is accepted |
| Timestamp | Nanosecond-precision value | No implicit operating-system clock in command evaluation |
| Date | Exact epoch-day domain | Python supports values outside `datetime.date` |
| Bytes | Generated binary representation | Bounded before decoding or persistence |
| Enum | Declared variant name | Internal enum and variant IDs are compiler-owned |
| Record/list/map | Immutable generated structure | Maps and sets are canonically ordered before hashing or persistence |

## UUID values

An application `uuid` value is any 128 bits, carried on the wire as exactly 16
bytes. Its only text form, in input and output, is 36 lowercase hexadecimal
characters in the 8-4-4-4-12 grouping, for example
`018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10`.

No generated binding, MCP, the CLI or the server checks a `uuid` value's version
or variant bits. The nil UUID `00000000-0000-0000-0000-000000000000`,
`ffffffff-ffff-ffff-ffff-ffffffffffff` and values with any variant bits are
accepted as input and decoded from stored data in Rust, Go, TypeScript and
Python. Uppercase, braced (`{...}`), URN (`urn:uuid:...`) and unhyphenated text
is refused as invalid input. Python carries the value as `uuid.UUID`, whose
string form is already canonical, and refuses any other input type.

Identifiers RiffDB issues itself, such as request, capability, provenance and
database IDs, are UUIDv7 values and keep their version 7 and RFC 9562 variant
checks.

## Public names and internal IDs

Applications select contract lineages, commands, queries, outcomes, and fields
by generated symbolic names. The compiler assigns nonzero internal IDs and pins
them in the exact bundle. Application source must not copy or override those
values.

## Canonical input

Command input is materialized under the selected contract schema and encoded in
a canonical order before hashing. The hash is part of idempotency identity: the
same key with a different canonical input is rejected.

## Vector transport shapes

The low-level typed Protobuf value branch is
`Value.vector_value = 15`, containing `VectorValue.components = 1` as repeated
binary32 values. CLI output uses the exact JSON shape:

```json
{"type":"vector","components":[0.0,1.5,-2.25]}
```

Hosted MCP uses its existing tagged-value convention:

```json
{"kind":"vector","components":[0.0,1.5,-2.25]}
```

Every transport accepts 1 to 4,096 finite components, converts each value to
IEEE-754 binary32, and canonicalizes negative zero to positive zero. Command
materialization additionally requires the component count to equal the selected
contract field's declared dimension. A vector is never represented as bytes or
another value kind. Canonical durable value encoding uses the internal tag
`0x0e`; that tag is not an application-facing spelling.

A production vector field can be mutated only by a compiled `embed` effect.
That effect binds the canonical vector to exact compiler-declared model
identity/version evidence in the same authoritative commit; ordinary `set`
cannot target the field. Generated application facades expose vectors as
`CanonicalVector` in Rust, `[]float32` in Go, `ReadonlyArray<number>` in
TypeScript, and an exact-dimension annotated tuple in Python. Field-specific
generated constructors supply the declared model identity/version and expose
those values for inspection. The shared driver registry carries exact binary32
component bits rather than relying on ambiguous JSON floating-point spelling.
See [Vector Search](../getting-started/VECTOR-SEARCH.md).

## Limits

All values, collections, recursion, input and output messages, scans, waits, and
diagnostics have explicit bounds. The generated schema is the authoritative
public shape; an adapter must reject rather than truncate an out-of-range value.
