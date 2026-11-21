# A stored edge to a V27 contract bundle

`BUNDLE_FORMAT_VERSION_V27` is written only for a successor that removes,
changes, or adds a role or row policy. These canonical bundles are one such
edge, copied from `fixtures/migrations/policy-acknowledgement/role-row-policy`
when V27 was introduced: the parent (which keeps its least-sufficient
version), the V27 successor, and the migration bundle that acknowledges each
change with `acknowledge role` and `acknowledge row_policy` steps (migration
step tags `0x10` and `0x11`).

They are durable protocol fixtures, not compiler output pins: do not recompile
or regenerate them. If a later compiler writes different bytes for the same
source, the generated fixture changes; these do not, and they must keep
decoding.

`inventory-v1.txt` records each file's kind, bundle format version, and
canonical hash. `crates/riffdb-contract-ir/tests/stored_bundle_compatibility.rs`
decodes every file and requires the exact bytes, hash, and version back.
