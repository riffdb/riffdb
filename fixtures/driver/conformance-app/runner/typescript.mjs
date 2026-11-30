import { readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";

const runtime = await import(pathToFileURL(process.env.RIFFDB_CONFORMANCE_TYPESCRIPT_RUNTIME));
const generated = await import(pathToFileURL(process.env.RIFFDB_CONFORMANCE_TYPESCRIPT_GENERATED));
const {
  DriverApplicationError,
  DriverApplicationTransport,
  DriverGeneratedApplicationTransport,
} = runtime;
const { DriverConformanceClient } = generated;

// ADR-0409 Checks: the shared saga corpus gives the same closed error class in
// every binding; this is the generated TypeScript facade's cell.
{
  const corpus = JSON.parse(await readFile(new URL("../saga-corpus-v1.json", import.meta.url), "utf8"));
  if (corpus.schema !== "riffdb.saga-drift-corpus/v1") throw new Error("invalid saga corpus");
  const classify = (run, refused) => {
    try { return run(); } catch { return refused; }
  };
  for (const wait of corpus.waits) {
    const observed = classify(() => { generated.bookSlotOperationRequest("await", "id", BigInt(wait.millis)); return "none"; }, "invalid_input");
    if (observed !== wait.expected_error_class) throw new Error(`TypeScript saga wait ${wait.millis} classified ${observed}`);
  }
  const wire = (value) => (typeof value === "number" ? BigInt(value) : value);
  for (const view of corpus.views) {
    const record = Object.fromEntries(Object.entries({ outcome: "SagaStatus", ...corpus.base_view, ...view.overrides }).map(([name, value]) => [name, wire(value)]));
    const observed = classify(() => (generated.decodeSagaView(record) === null ? "absent" : "none"), "invalid_response");
    if (observed !== view.expected_error_class) throw new Error(`TypeScript saga view ${JSON.stringify(view.overrides)} classified ${observed}`);
  }
  // ADR-0409 Amendment 1: a start facade refuses a view that names another
  // contract version or saga plan than its own.
  if (corpus.start_identity.views.length === 0) throw new Error("the saga corpus has no start-identity cases");
  for (const view of corpus.start_identity.views) {
    const record = Object.fromEntries(Object.entries({ outcome: "SagaStatus", ...corpus.base_view, ...view.overrides }).map(([name, value]) => [name, wire(value)]));
    const observed = classify(() => { generated.decodeSagaStart(record, corpus.start_identity.contract_version, corpus.start_identity.plan_hash); return "none"; }, "invalid_response");
    if (observed !== view.expected_error_class) throw new Error(`TypeScript saga start ${JSON.stringify(view.overrides)} classified ${observed}`);
  }
}

async function loadIdentity(filePath) {
  const doc = JSON.parse(await readFile(filePath, "utf8"));
  return { ...doc, contractVersion: BigInt(doc.contractVersion) };
}

const identity = await loadIdentity(process.env.RIFFDB_CONFORMANCE_IDENTITY);
const organizationId = "018f0f8b-7c6d-7e31-8a4f-000000000300";
const itemId = "018f0f8b-7c6d-7e31-8a4f-000000000301";

if (process.env.RIFFDB_CONFORMANCE_EXPECT_STORED === "1") {
  // The reply is severed once and the server stays reachable, so the shared
  // client's recovery call must return the stored outcome as the command's
  // own result, with no error and no resubmission.
  const storedIdentity = await loadIdentity(process.env.RIFFDB_CONFORMANCE_UNCERTAIN_IDENTITY);
  const storedDriver = await DriverApplicationTransport.connect({
    socketPath: process.env.RIFFDB_CONFORMANCE_UNCERTAIN_SOCKET,
    identity: storedIdentity,
  });
  const armFile = process.env.RIFFDB_CONFORMANCE_ARM_FILE;
  const storedInput = {
    title: "Stored TypeScript item",
    token_digest: "ts-stored-secret",
    item_id: "018f0f8b-7c6d-7e31-8a4f-000000000398",
    idempotency_key: "driver-conformance-typescript-stored-v1",
    organization_id: organizationId,
  };
  // The same key with different input: a different request.
  const reusedKeyInput = {
    ...storedInput,
    title: "Different TypeScript item under a used key",
    item_id: "018f0f8b-7c6d-7e31-8a4f-000000000397",
  };
  let keyReuseRefused = false;
  try {
    const storedClient = new DriverConformanceClient(
      new DriverGeneratedApplicationTransport(storedDriver),
      1,
    );
    await storedClient.itemPage({ organization_id: organizationId, item_id: itemId });
    await writeFile(armFile, "once\n");
    const recovered = await storedClient.createItem(storedInput);
    if (!recovered.replayed || recovered.outcome.outcome !== "Created") {
      throw new Error("TypeScript did not return the stored outcome after a severed reply");
    }
    await rm(armFile);
    await storedClient.itemPage({ organization_id: organizationId, item_id: itemId });
    await writeFile(armFile, "once\n");
    try {
      await storedClient.createItem(reusedKeyInput);
    } catch (error) {
      keyReuseRefused = error instanceof DriverApplicationError
        && error.details.code === "RDB-COMMAND-0101"
        && error.details.outcomeUncertain === false;
    }
    await rm(armFile);
  } finally {
    await storedDriver.shutdown();
  }
  if (!keyReuseRefused) {
    throw new Error(
      "TypeScript did not report idempotency-key reuse for a different request under a used key",
    );
  }
  console.log(JSON.stringify({
    schema: "riffdb.driver-conformance-fault/v1",
    fault: "stored_outcome",
    recovered: true,
    replayed: true,
    key_reuse_refused: true,
  }));
} else if (process.env.RIFFDB_CONFORMANCE_EXPECT_UNCERTAIN === "1") {
  const uncertainIdentity = await loadIdentity(process.env.RIFFDB_CONFORMANCE_UNCERTAIN_IDENTITY);
  const uncertainDriver = await DriverApplicationTransport.connect({
    socketPath: process.env.RIFFDB_CONFORMANCE_UNCERTAIN_SOCKET,
    identity: uncertainIdentity,
  });
  let isUncertain = false;
  const uncertainInput = {
    title: "Uncertain TypeScript item",
    token_digest: "ts-uncertain-secret",
    item_id: "018f0f8b-7c6d-7e31-8a4f-000000000399",
    idempotency_key: "driver-conformance-typescript-uncertain-v1",
    organization_id: organizationId,
  };
  try {
    const uncertainClient = new DriverConformanceClient(
      new DriverGeneratedApplicationTransport(uncertainDriver),
      1,
    );
    await uncertainClient.itemPage({ organization_id: organizationId, item_id: itemId });
    await writeFile(process.env.RIFFDB_CONFORMANCE_ARM_FILE, "arm\n");
    try {
      await uncertainClient.createItem(uncertainInput);
    } catch (error) {
      if (
        error instanceof DriverApplicationError
        && error.details.code === "RDB-UNCERTAIN-0101"
        && error.details.outcomeUncertain === true
      ) {
        isUncertain = true;
      }
    }
  } finally {
    await uncertainDriver.shutdown();
  }
  if (!isUncertain) {
    throw new Error("expected TypeScript RDB-UNCERTAIN-0101 outcomeUncertain error");
  }
  const recoveryDriver = await DriverApplicationTransport.connect({
    socketPath: process.env.RIFFDB_CONFORMANCE_SOCKET,
    identity,
  });
  try {
    const recoveryClient = new DriverConformanceClient(
      new DriverGeneratedApplicationTransport(recoveryDriver),
      3,
    );
    const recovered = await recoveryClient.createItem(uncertainInput);
    if (!recovered.replayed) {
      throw new Error("TypeScript uncertain recovery did not replay committed outcome");
    }
    console.log(JSON.stringify({
      schema: "riffdb.driver-conformance-fault/v1",
      fault: "outcome_unknown",
      uncertain: true,
      replayed: true,
    }));
  } finally {
    await recoveryDriver.shutdown();
  }
} else {
  const driver = await DriverApplicationTransport.connect({
    socketPath: process.env.RIFFDB_CONFORMANCE_SOCKET,
    identity,
  });
  try {
    const client = new DriverConformanceClient(new DriverGeneratedApplicationTransport(driver), 3);

    if (process.env.RIFFDB_CONFORMANCE_EVOLUTION) {
      console.log(JSON.stringify(await runEvolutionPhase(client, process.env.RIFFDB_CONFORMANCE_EVOLUTION)));
    } else if (process.env.RIFFDB_CONFORMANCE_EXPECT_UUID === "1") {
      // ADR-0411 decision 3: any 128-bit value round-trips through a command
      // and a query; every non-canonical text form is refused as invalid input.
      const corpus = JSON.parse(await readFile(process.env.RIFFDB_CONFORMANCE_UUID_CORPUS, "utf8"));
      if (corpus.schema !== "riffdb.uuid-corpus/v1") throw new Error("invalid uuid corpus");
      const uuidOrganizationId = "018f0f8b-7c6d-7e31-8a4f-000000000930";
      const classify = async (run) => {
        try {
          await run();
          return "none";
        } catch (error) {
          // The generated binding refuses non-canonical text before sending;
          // the shared driver host refuses it with RDB-INPUT-0101.
          if (error instanceof DriverApplicationError) {
            return error.details.code === "RDB-INPUT-0101" ? "invalid_input" : `unexpected: ${error.details.code}`;
          }
          return /UUID input/.test(String(error?.message)) ? "invalid_input" : `unexpected: ${error?.message}`;
        }
      };
      const roundTrip = [];
      for (const entry of corpus.round_trip) {
        let command;
        let query;
        try {
          const created = await client.createItem({
            idempotency_key: `driver-conformance-typescript-uuid-${entry.name}`,
            organization_id: uuidOrganizationId,
            item_id: entry.value,
            title: `uuid ${entry.name}`,
            token_digest: "uuid-digest",
          });
          command = created.outcome.outcome;
        } catch (error) {
          command = `refused: ${error?.message}`;
        }
        try {
          const page = await client.itemsByIds({ organization_id: uuidOrganizationId, item_ids: [entry.value] });
          query = page.value.outcome === "Found" && page.value.items.length === 1 ? page.value.items[0].item_id : "not_found";
        } catch (error) {
          query = `refused: ${error?.message}`;
        }
        roundTrip.push({ name: entry.name, command, query });
      }
      const invalid = [];
      for (const entry of corpus.invalid) {
        const command = await classify(() => client.createItem({
          idempotency_key: `driver-conformance-typescript-uuid-${entry.name}`,
          organization_id: uuidOrganizationId,
          item_id: entry.value,
          title: `uuid ${entry.name}`,
          token_digest: "uuid-digest",
        }));
        const query = await classify(() => client.itemsByIds({ organization_id: entry.value, item_ids: [uuidOrganizationId] }));
        invalid.push({ name: entry.name, command, query });
      }
      console.log(JSON.stringify({
        schema: "riffdb.driver-conformance-uuid/v1",
        language: "typescript",
        round_trip: roundTrip,
        invalid,
      }));
    } else if (process.env.RIFFDB_CONFORMANCE_RESTART_SYNC) {
      const syncDir = process.env.RIFFDB_CONFORMANCE_RESTART_SYNC;
      const before = await client.itemPage({ organization_id: organizationId, item_id: itemId });
      if (before.value.outcome !== "Found") {
        throw new Error("TypeScript pre-restart itemPage did not find item");
      }
      await writeFile(path.join(syncDir, "typescript.ready"), "ready\n");
      await readFile(path.join(syncDir, "typescript.resume"), "utf8");
      const after = await client.itemPage({ organization_id: organizationId, item_id: itemId });
      if (after.value.outcome !== "Found") {
        throw new Error("TypeScript post-restart itemPage did not find item");
      }
      console.log(JSON.stringify({
        schema: "riffdb.driver-conformance-fault/v1",
        fault: "driver_restart_reconnect",
        reconnected: true,
      }));
    } else if (process.env.RIFFDB_CONFORMANCE_EXPECT_AUTH_DIAG === "1") {
      let code;
      let diagnostic;
      try {
        await client.itemsByIds({
          organization_id: organizationId,
          item_ids: [itemId, "018f0f8b-7c6d-7e31-8a4f-000000000351"],
        });
      } catch (error) {
        if (error instanceof DriverApplicationError) {
          code = error.details.code;
          diagnostic = error.details.authorizationDiagnostic;
        }
      }
      if (code !== "RDB-AUTH-0214" || diagnostic !== "scan_budget_exceeded") {
        throw new Error(`TypeScript auth diagnostic error lost semantic details: ${code} / ${diagnostic}`);
      }
      console.log(JSON.stringify({
        schema: "riffdb.driver-conformance-fault/v1",
        fault: "authorization_diagnostic",
        code,
        diagnostic,
      }));
    } else if (process.env.RIFFDB_CONFORMANCE_EXPECT_REVOKED === "1") {
      let code;
      try {
        await client.itemSecret({ organization_id: organizationId, item_id: itemId });
      } catch (error) {
        if (error instanceof DriverApplicationError) code = error.details.code;
      }
      if (code !== "RDB-AUTH-0215") {
        throw new Error("TypeScript revocation error lost semantic details");
      }
      console.log(JSON.stringify({
        schema: "riffdb.driver-conformance-fault/v1",
        fault: "revocation",
        code,
      }));
    } else {
      const idempotencyKey = "driver-conformance-typescript-create-v1";
      const tokenDigest = "typescript-secret-digest-must-not-log";
      const input = {
        title: "Shared remote TypeScript",
        token_digest: tokenDigest,
        item_id: itemId,
        idempotency_key: idempotencyKey,
        organization_id: organizationId,
      };
      const first = await client.createItem(input);
      if (first.replayed || first.commitSequence === undefined || first.outcome.outcome !== "Created") {
        throw new Error("first TypeScript command did not create the item");
      }
      const replay = await client.createItem(input);
      if (!replay.replayed) throw new Error("second TypeScript command did not replay");

      const extraItems = [
        ["018f0f8b-7c6d-7e31-8a4f-000000000351", "zeta-tag"],
        ["018f0f8b-7c6d-7e31-8a4f-000000000352", "Alpha-tag"],
        ["018f0f8b-7c6d-7e31-8a4f-000000000353", "alpha-tag"],
        ["018f0f8b-7c6d-7e31-8a4f-000000000354", "Zeta-tag"],
      ];
      let commitSeq = first.commitSequence;
      for (let idx = 0; idx < extraItems.length; idx += 1) {
        const [extraId, extraTitle] = extraItems[idx];
        const res = await client.createItem({
          title: extraTitle,
          token_digest: `typescript-extra-digest-${idx}`,
          item_id: extraId,
          idempotency_key: `driver-conformance-typescript-extra-${idx}`,
          organization_id: organizationId,
        });
        if (res.commitSequence === undefined) throw new Error("TypeScript extra item creation failed");
        commitSeq = res.commitSequence;
      }

      const tokenId = "018f0f8b-7c6d-7e31-8a4f-000000000331";
      const tokenValue = "typescript-one-time-secret-must-not-log";
      const issued = await client.issueToken({
        value: tokenValue,
        token_id: tokenId,
        expires_at: { seconds: 4102444800n, nanos: 0 },
        identifier: "typescript-loopback",
        request_id: "018f0f8b-7c6d-7e31-8a4f-000000000332",
        organization_id: organizationId,
      });
      if (issued.outcome.outcome !== "TokenIssued") {
        throw new Error("TypeScript token issue did not create the token");
      }
      const consumeInput = {
        token_id: tokenId,
        request_id: "018f0f8b-7c6d-7e31-8a4f-000000000333",
        organization_id: organizationId,
      };
      const consumed = await client.consumeToken(consumeInput);
      const redactedConsumed = generated.redactConsumeTokenOutcome(consumed.outcome);
      if (
        consumed.outcome.outcome !== "TokenConsumed"
        || consumed.outcome.value !== tokenValue
        || consumed.outcome.token_id !== tokenId
        || consumed.outcome.identifier !== "typescript-loopback"
        || JSON.stringify(redactedConsumed).includes(tokenValue)
      ) {
        throw new Error("TypeScript deleted preimage or redacted diagnostic was incorrect");
      }
      const consumedReplay = await client.consumeToken(consumeInput);
      if (
        !consumedReplay.replayed
        || consumedReplay.outcome.outcome !== "TokenConsumed"
        || consumedReplay.outcome.value !== tokenValue
      ) {
        throw new Error("TypeScript token consume did not replay the persisted preimage");
      }
      const missing = await client.consumeToken({
        token_id: tokenId,
        request_id: "018f0f8b-7c6d-7e31-8a4f-000000000334",
        organization_id: organizationId,
      });
      if (missing.outcome.outcome !== "TokenMissing") {
        throw new Error("TypeScript second consumer did not observe the atomic delete");
      }

      const page = await client.itemPage(
        { organization_id: organizationId, item_id: itemId },
        { readAfterCommit: commitSeq },
      );
      if (
        page.value.outcome !== "Found"
        || page.value.item.item_id !== itemId
        || page.value.item.title !== "Shared remote TypeScript"
      ) {
        throw new Error("TypeScript read-after-commit returned the wrong item");
      }
      const secret = await client.itemSecret(
        { organization_id: organizationId, item_id: itemId },
        { readAfterCommit: commitSeq },
      );
      const redacted = generated.redactItemSecretResult(secret.value);
      if (
        secret.value.outcome !== "Found"
        || secret.value.secret.token_digest !== tokenDigest
        || JSON.stringify(redacted).includes(tokenDigest)
      ) {
        throw new Error("TypeScript secret query value or redaction helper was incorrect");
      }

      let exact;
      for (let attempt = 0; attempt < 200; attempt += 1) {
        try {
          exact = await client.searchItems(
            { organization_id: organizationId, needle: "remote TypeScript", item_id: itemId, limit: 50, offset: 0n },
            { readAfterCommit: commitSeq },
          );
          break;
        } catch (error) {
          if (
            !(error instanceof DriverApplicationError)
            || (error.details.code !== "RDB-QUERY-0102" && error.details.code !== "RDB-PROJECTION-0103")
          ) {
            throw error;
          }
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      }
      if (exact === undefined) {
        throw new Error("TypeScript exact provider did not become ready within the retry bound");
      }
      if (
        exact.value.outcome !== "Found"
        || exact.value.total.value !== 1n
        || exact.value.items.length !== 1
        || exact.value.items[0].item_id !== itemId
        || exact.value.items[0].organization_id !== organizationId
      ) {
        throw new Error("TypeScript exact page and whole-population total diverged");
      }

      // Post-mutation invariant (`RDB-INPUT-0101`, `correct_request`) + non-terminal idempotency key.
      const accountId = "018f0f8b-7c6d-7e31-8a4f-000000000361";
      const opened = await client.openBudgetAccount({
        request_id: "ts-open-budget-v1",
        organization_id: organizationId,
        account_id: accountId,
        credit_limit: 500n,
        note: "initial",
      });
      if (opened.outcome.outcome !== "AccountOpened") {
        throw new Error("TypeScript openBudgetAccount failed");
      }
      let invariantError;
      let invariantRecovery;
      try {
        await client.recordSpend({
          request_id: "ts-over-budget-v1",
          organization_id: organizationId,
          account_id: accountId,
          amount: 600n,
        });
      } catch (error) {
        if (error instanceof DriverApplicationError) {
          invariantError = error.details.code;
          invariantRecovery = error.details.recoveryAction;
        }
      }
      if (invariantError !== "RDB-INPUT-0101" || invariantRecovery !== "correct_request") {
        throw new Error(`TypeScript invariant error lost semantic details: ${invariantError} / ${invariantRecovery}`);
      }
      const validSpend = await client.recordSpend({
        request_id: "ts-over-budget-v1",
        organization_id: organizationId,
        account_id: accountId,
        amount: 200n,
      });
      const invariantNonTerminal = (
        !validSpend.replayed
        && validSpend.outcome.outcome === "SpendRecorded"
        && validSpend.outcome.spent === 200n
      );
      if (!invariantNonTerminal) {
        throw new Error("TypeScript CommitCheckRejected persisted terminal idempotency state");
      }

      // Optimistic workflow revision update + stale-revision conflict.
      const revOk = await client.reviseBudgetNote({
        request_id: "ts-revise-1",
        organization_id: organizationId,
        account_id: accountId,
        expected_revision: 2n,
        note: "updated-note",
      });
      if (revOk.outcome.outcome !== "NoteRevised") {
        throw new Error("TypeScript reviseBudgetNote at revision 2 failed");
      }
      const revStale = await client.reviseBudgetNote({
        request_id: "ts-revise-stale",
        organization_id: organizationId,
        account_id: accountId,
        expected_revision: 2n,
        note: "stale-note",
      });
      if (revStale.outcome.outcome !== "StaleRevision") {
        throw new Error("TypeScript stale expected_revision did not return StaleRevision");
      }

      // `<query>All` PK-set chunking & ascending UUID order.
      const allByIds = await client.itemsByIdsAll(
        {
          organization_id: organizationId,
          item_ids: [
            "018f0f8b-7c6d-7e31-8a4f-000000000354",
            itemId,
            "018f0f8b-7c6d-7e31-8a4f-000000000352",
            "018f0f8b-7c6d-7e31-8a4f-000000000354",
            "018f0f8b-7c6d-7e31-8a4f-000000000351",
            "018f0f8b-7c6d-7e31-8a4f-000000000353",
          ],
        },
        16,
        { readAfterCommit: commitSeq },
      );
      let pkSetAllOrdered = true;
      for (let i = 1; i < allByIds.value.items.length; i += 1) {
        if (!(allByIds.value.items[i - 1].item_id < allByIds.value.items[i].item_id)) {
          pkSetAllOrdered = false;
        }
      }
      if (allByIds.value.items.length !== 5 || !pkSetAllOrdered) {
        throw new Error("TypeScript itemsByIdsAll count or ordering failed");
      }

      // `<query>All` `binary_utf8_v1` collation ordering.
      const allByTitles = await client.itemsByTitlesAll(
        {
          organization_id: organizationId,
          titles: ["zeta-tag", "Alpha-tag", "alpha-tag", "Zeta-tag", "Alpha-tag"],
        },
        16,
        { readAfterCommit: commitSeq },
      );
      const collationAllTitles = allByTitles.value.items.map((row) => row.title);
      if (
        collationAllTitles.length !== 4
        || collationAllTitles[0] !== "Alpha-tag"
        || collationAllTitles[1] !== "Zeta-tag"
        || collationAllTitles[2] !== "alpha-tag"
        || collationAllTitles[3] !== "zeta-tag"
      ) {
        throw new Error(`TypeScript itemsByTitlesAll collation order diverged: ${JSON.stringify(collationAllTitles)}`);
      }

      // Wide-row + sibling-binding cursor continuation across >= 2 pages.
      const wideText = "T".repeat(380_000);
      const wideBlob = new Uint8Array(520_000).fill(0x54);
      let wideCommit;
      for (let seq = 1n; seq <= 6n; seq += 1n) {
        const written = await client.writeWideNote({
          request_id: `ts-wide-note-${seq}`,
          organization_id: organizationId,
          note_seq: seq,
          note_text: wideText,
          note_blob: wideBlob,
        });
        if (written.commitSequence === undefined) {
          throw new Error("TypeScript writeWideNote failed");
        }
        wideCommit = written.commitSequence;
      }
      let widePageCount = 0;
      const observedSeqs = [];
      for await (const widePage of client.wideNotesPagePages(
        { organization_id: organizationId, anchor_item_id: itemId, limit: 10 },
        16,
        { readAfterCommit: wideCommit },
      )) {
        widePageCount += 1;
        if (widePage.value.outcome !== "Found" || widePage.value.anchor.item_id !== itemId) {
          throw new Error("TypeScript wideNotesPagePages sibling anchor mismatched");
        }
        for (const note of widePage.value.notes) {
          if (note.note_text.length !== 380_000 || note.note_blob.byteLength !== 520_000) {
            throw new Error("TypeScript wideNotesPagePages payload truncated");
          }
          observedSeqs.push(Number(note.note_seq));
        }
      }
      const wideCursorPagesMinTwo = widePageCount >= 2;
      if (!wideCursorPagesMinTwo || observedSeqs.length !== 6) {
        throw new Error(`TypeScript wideNotesPagePages pagination failed: pages=${widePageCount} total=${observedSeqs.length}`);
      }
      for (let i = 0; i < observedSeqs.length; i += 1) {
        if (observedSeqs[i] !== i + 1) {
          throw new Error(`TypeScript wideNotesPagePages sequence mismatch: ${JSON.stringify(observedSeqs)}`);
        }
      }

      let reuseError;
      try {
        await client.createItem({ ...input, title: "Changed input" });
      } catch (error) {
        if (error instanceof DriverApplicationError) reuseError = error.details.code;
      }
      if (reuseError !== "RDB-COMMAND-0101") {
        throw new Error("TypeScript reuse error lost semantic details");
      }
      console.log(JSON.stringify({
        schema: "riffdb.driver-conformance-observation/v1",
        language: "typescript",
        created: "Created",
        replayed: true,
        query: "Found",
        read_after_commit: true,
        reuse_error: reuseError,
        secret_query: "Found",
        secret_redacted: true,
        exact_query: "Found",
        exact_total: 1,
        consume: "TokenConsumed",
        consume_replayed: true,
        consume_missing: true,
        delete_preimage_redacted: true,
        invariant_error: invariantError,
        invariant_recovery: invariantRecovery,
        invariant_non_terminal: invariantNonTerminal,
        revision_updated: "NoteRevised",
        revision_stale: "StaleRevision",
        pk_set_all_count: allByIds.value.items.length,
        pk_set_all_ordered: pkSetAllOrdered,
        collation_all_titles: collationAllTitles,
        wide_cursor_pages_min_two: wideCursorPagesMinTwo,
        wide_cursor_total: observedSeqs.length,
      }));
    }
  } finally {
    await driver.shutdown();
  }
}

// ADR-0409 Amendment 1: by-identity saga operations answer with the
// instance's identity. "start" parks two sagas through the v1 facade; once v2
// is active with v1 in the serving window, "v1" reads, resumes and cancels
// them through the v1 facade and "v2" reads them through the v2 facade
// compiled from the v2 bindings. Every view must name version 1 and the v1
// plan hash.
async function runEvolutionPhase(client, phase) {
  const organization = "018f0f8b-7c6d-7e31-8a4f-000000000370";
  const sagas = [
    ["018f0f8b-7c6d-7e31-8a4f-000000000374", "018f0f8b-7c6d-7e31-8a4f-000000000371", "018f0f8b-7c6d-7e31-8a4f-000000000372"],
    ["018f0f8b-7c6d-7e31-8a4f-000000000375", "018f0f8b-7c6d-7e31-8a4f-000000000376", "018f0f8b-7c6d-7e31-8a4f-000000000377"],
  ];
  const identity = (view) => ({ contract_version: view.contractVersion, plan_hash: view.planHash });
  const awaitStatus = async (sagaId, wanted) => {
    const deadline = Date.now() + 60_000;
    for (;;) {
      const view = await client.awaitBookSlot(sagaId, 2_000n);
      if (view === null) throw new Error(`TypeScript saga await lost saga ${sagaId}`);
      if (view.status === wanted) return view;
      if (Date.now() >= deadline) throw new Error(`TypeScript saga ${sagaId} did not reach ${wanted}; last status ${view.status}`);
    }
  };
  const present = (view, what) => {
    if (view === null) throw new Error(`TypeScript ${what} lost a v1 saga`);
    return view;
  };
  if (phase === "start") {
    for (const [sagaId, slotId, accountId] of sagas) {
      await client.openSlot({ slot_id: slotId, capacity: 10n, request_id: `driver-conformance-typescript-evolution-${slotId}`, organization_id: organization });
      await client.openBudgetAccount({ note: "evolution account", account_id: accountId, request_id: `driver-conformance-typescript-evolution-${accountId}`, credit_limit: 5n, organization_id: organization });
      await client.startBookSlot({ amount: 50n, saga_id: sagaId, slot_id: slotId, quantity: 2n, account_id: accountId, idempotency_key: `driver-conformance-typescript-evolution-${sagaId}`, organization_id: organization });
      await awaitStatus(sagaId, "blocked_retryable");
    }
    return { phase: "start", parked: 2 };
  }
  if (phase === "v1") {
    const [[resumedId, , resumedAccount], [cancelledId]] = sagas;
    const identities = [];
    for (const sagaId of [resumedId, cancelledId]) {
      identities.push(identity(present(await client.getBookSlot(sagaId), "v1 get after v2 activation")));
    }
    await client.raiseCreditLimit({ account_id: resumedAccount, request_id: "driver-conformance-typescript-evolution-raise", credit_limit: 1000n, organization_id: organization });
    identities.push(identity(present(await client.resumeBookSlot(resumedId), "v1 resume after v2 activation")));
    const completed = await awaitStatus(resumedId, "completed");
    identities.push(identity(completed));
    const cancelled = present(await client.cancelBookSlot(cancelledId), "v1 cancel after v2 activation");
    identities.push(identity(cancelled));
    return { phase: "v1", identities, resumed: completed.status, cancel_requested: cancelled.cancelRequested };
  }
  if (phase === "v2") {
    const identities = [];
    for (const [sagaId] of sagas) {
      identities.push(identity(present(await client.getBookSlot(sagaId), "v2 get")));
    }
    return { phase: "v2", identities };
  }
  throw new Error(`unknown evolution phase: ${phase}`);
}
