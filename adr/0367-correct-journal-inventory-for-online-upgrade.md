---
adr: "0367"
title: Checked Store Inventory for Online Format Upgrade
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: Maintainer delegated implementation and acceptance in the review session. Exact text remains available for human pre-merge review.
requires: [ADR-0353]
amends: []
supersedes: []
requirements: [AFC-014]
packages: []
obligations: []
review_triggers:
  - An installed successor can consume or reclaim a predecessor journal extent.
  - The swap proceeds with malformed reserved journal names or nonregular store files.
---
# ADR-0367: Checked Store Inventory for Online Format Upgrade

## Context

The online upgrade CLI used a fixed list of sidecar suffixes. It could leave
predecessor journal extents at the configured database path and move a
successor whose extent generations reused those names.

## Decision

Use the storage-owned file inventory from offline upgrade admission for both
stopped stores before any swap mutation. Include current and legacy format
artifacts, active, checkpointed, sealed, sealing, spare and recycled journals,
and the locator snapshot files. Refuse malformed reserved names, symlinks
and other nonregular store files, incomplete inventories, and collisions
with retained files. Move predecessor files into its retained directory and
then move the successor's files to the configured namespace. Sync both source
and destination directories after installation.

## Consequences

Inventory errors stop the swap before it copies the promotion receipt or
moves store files. This decision establishes file custody for a completed
swap. Durable resumption after an interrupted series of renames is specified
separately in ADR-0359.

## Standing design tests

- **Interface safety.** An operator supplies the configured database path and
  cannot omit or substitute particular journal files in the swap.
- **Scale.** Directory admission and the maximum count of retained extents
  reuse the existing storage bounds.

## Checks

The public systemd user and system online upgrade test leaves an interrupted
spare workspace at the stopped predecessor and verifies its original bytes
in the retained store after the successor starts and accepts new writes.
