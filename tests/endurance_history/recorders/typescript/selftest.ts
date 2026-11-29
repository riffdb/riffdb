// req: END-016
// Writes a scripted history with the TypeScript recorder: a failed append,
// an acknowledged append, and an available read of it.

import { type HistoryRecord, Recorder, digest, monotonicNs } from "./history.ts";

const LANG = "typescript";

/** Stands in for a client call lasting at least 1 us. */
function operation(): bigint {
  const invoke = monotonicNs();
  while (monotonicNs() < invoke + 1000n) {
    // The sample must be inside the latency histogram's range.
  }
  return invoke;
}

function write(op: string, element: string, result: string, extra: Record<string, unknown>) {
  const invoke = operation();
  return (returnNs: bigint): HistoryRecord => ({
    kind: "write",
    op,
    attempt: 0,
    invoke_ns: invoke,
    return_ns: returnNs,
    node: "primary",
    database: `selftest-${LANG}`,
    key: `${LANG}-k`,
    element,
    idempotency_key: `${LANG}-${op}`,
    input_digest: digest(element),
    result,
    error: null,
    commit_sequence: null,
    incarnation: null,
    contract_version: null,
    replayed: false,
    outcome_digest: null,
    position: null,
    ...extra,
  });
}

const path = process.argv[2];
if (path === undefined) {
  throw new Error("usage: selftest.ts <history file>");
}
const recorder = new Recorder(path, `${LANG}-selftest`, LANG);
// An element spelled like the encoder's old bigint marker must stay a string.
recorder.finish(write(`${LANG}-w1`, "#123#", "failed", { error: "RDB-COMMAND-0102" }));
recorder.finish(
  write(`${LANG}-w2`, `${LANG}-e2`, "ok", {
    commit_sequence: 1,
    incarnation: 1,
    contract_version: 1,
    outcome_digest: digest(`${LANG}-outcome`),
    position: 1,
  }),
);
const invoke = operation();
recorder.finish((returnNs) => ({
  kind: "read",
  op: `${LANG}-r1`,
  attempt: 0,
  invoke_ns: invoke,
  return_ns: returnNs,
  node: "follower",
  database: `selftest-${LANG}`,
  key: `${LANG}-k`,
  policy: "available",
  token_sequence: null,
  result: "ok",
  error: null,
  snapshot: 1,
  contract_version: 1,
  length: 1,
  window: 256,
  tail: [{ position: 1, element: `${LANG}-e2` }],
}));
recorder.close();
