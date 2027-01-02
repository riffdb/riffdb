import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import { stripTypeScriptTypes } from "node:module";
import path from "node:path";
import test from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, "../../../..");

test("native Node strip-only mode imports generated TypeScript clients directly without tsx or tsc", () => {
  const generatedClientUrl = pathToFileURL(
    path.join(repoRoot, "fixtures/driver/conformance-app/generated/typescript/client.ts"),
  ).href;
  const reactiveClientUrl = pathToFileURL(
    path.join(repoRoot, "examples/ticketdesk/lifecycle/generated/typescript/client.ts"),
  ).href;
  const runtimeUrl = pathToFileURL(
    path.join(repoRoot, "clients/typescript/runtime/dist/index.js"),
  ).href;
  const operatorUrl = pathToFileURL(
    path.join(repoRoot, "clients/typescript/runtime/dist/operator.js"),
  ).href;

  const script = `
    import assert from "node:assert/strict";
    const generated = await import(${JSON.stringify(generatedClientUrl)});
    const reactive = await import(${JSON.stringify(reactiveClientUrl)});
    const runtime = await import(${JSON.stringify(runtimeUrl)});
    const operator = await import(${JSON.stringify(operatorUrl)});

    assert.equal(typeof generated.RiffDbApplicationError, "function");
    assert.equal(typeof generated.DriverConformanceClient, "function");
    assert.equal(typeof reactive.TicketDeskLifecycleClient, "function");
    assert.equal(typeof reactive.TicketDeskLifecycleReactiveClient, "function");
    assert.equal(typeof runtime.InputBudgetError, "function");
    assert.equal(typeof operator.OperatorError, "function");

    const err = new generated.RiffDbApplicationError({
      type: "application",
      code: "RDB-COMMAND-0101",
      category: "conflict",
      message: "strip-only smoke",
      recoveryAction: "retry_with_same_key",
      operation: "ExecuteCommand",
      symbolPath: [],
      fixes: [],
    });
    assert.equal(err.details.code, "RDB-COMMAND-0101");

    const client = new generated.DriverConformanceClient({
      async executeNamedQuery() { throw new Error("unused"); },
      async executeCommand() { throw new Error("unused"); },
    });
    assert.equal(client.lastCommitSequence, undefined);

    const reactiveClient = new reactive.TicketDeskLifecycleReactiveClient({
      consumeEventStream() { throw new Error("unused"); },
      async acknowledgeEvent() { throw new Error("unused"); },
      async acknowledgeEvents() { throw new Error("unused"); },
      async negativeAcknowledgeEvent() { throw new Error("unused"); },
      async seekEventConsumer() { throw new Error("unused"); },
      async eventConsumerStatus() { throw new Error("unused"); },
      watchNamedQuery() { throw new Error("unused"); },
      async consumeContextualSubscription() { throw new Error("unused"); },
      async acknowledgeContextualItem() { throw new Error("unused"); },
      async negativeAcknowledgeContextualItem() { throw new Error("unused"); },
      async contextualSubscriptionStatus() { throw new Error("unused"); },
      async executeContextualReaction() { throw new Error("unused"); },
    });
    assert.ok(reactiveClient instanceof reactive.TicketDeskLifecycleReactiveClient);

    const budgetErr = new runtime.InputBudgetError("collection_count", { collection: "items" });
    assert.equal(budgetErr.cause, "collection_count");
    assert.deepEqual(budgetErr.path, { collection: "items" });

    const opErr = new operator.OperatorError({
      code: "RDB-OP-0001",
      category: "invalid_input",
      message: "strip-only operator smoke",
      retryability: "not_retryable",
      recoveryAction: "fix_input",
      outcomeUncertain: false,
    });
    assert.equal(opErr.details.code, "RDB-OP-0001");
  `;

  const result = spawnSync(process.execPath, ["--input-type=module", "-e", script], {
    cwd: repoRoot,
    encoding: "utf8",
  });
  assert.equal(
    result.status,
    0,
    `stock Node strip-only import failed (status=${result.status}):\nstdout:\n${result.stdout}\nstderr:\n${result.stderr}`,
  );
});

test("runtime TypeScript sources contain only strip-only-compatible syntax", () => {
  for (const file of ["driver.ts", "index.ts", "native.ts", "operator.ts"]) {
    const fullPath = path.join(repoRoot, "clients/typescript/runtime/src", file);
    const source = fs.readFileSync(fullPath, "utf8");
    const stripped = stripTypeScriptTypes(source, { mode: "strip" });
    assert.ok(stripped.length > 0, `expected stripped output for ${file}`);
  }
});
