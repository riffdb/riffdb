# Contract and migration bundles written before the V27 cutoff

These canonical bundles were copied from the generated fixture inventory
(`fixtures/compiler/**/bundle.bin`, `fixtures/migrations/**/*.bundle`, and the
operational-access corpus) immediately before every newly compiled contract
bundle began to be written as `BUNDLE_FORMAT_VERSION_V27`. They are durable
protocol fixtures standing for bundles a database already stores. Do not
recompile or regenerate them.

`inventory-v1.txt` records each file's kind, bundle format version, and
canonical hash. `crates/riffdb-contract-ir/tests/pre_v27_bundle_compatibility.rs`
decodes every file and requires the exact bytes, hash, and original version
back. A stored bundle is never re-encoded or re-versioned: V26 and earlier
remain readable under the rules they were written with.

`fixtures/compatibility/write-evidence-legacy/` holds the earlier freeze taken
before V25 and covers versions 9, 10, 13, 16, 17, 18, and 24.
