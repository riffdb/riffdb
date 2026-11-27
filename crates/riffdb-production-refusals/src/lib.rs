#![forbid(unsafe_code)]

//! Refusal tests that run against the production feature set.
//!
//! The library is empty. Its integration tests link `riffdb-storage-api`
//! without `test-fixtures`, the way `riffdbd`, `riffdb` and `riffdb-mcp` link
//! it, so they observe the shipped refusals rather than the frozen-vector
//! decoders that every other storage test build compiles in. A workspace
//! test run unifies `test-fixtures` into this package too; the tests detect
//! that and defer to `scripts/check-production-refusals`, which builds the
//! package alone and requires the production set.
