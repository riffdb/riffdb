// req: END-005, END-006, REP-004
// TypeScript multi-node endurance campaign worker through riffdb-driverd with
// standby_endpoints and read_replica_endpoints configured (ADR-0385 decision 7).

import { readFile, writeFile } from "node:fs/promises";
import {
  DriverApplicationError,
  DriverApplicationTransport,
  DriverGeneratedApplicationTransport,
  type DriverApplicationIdentity,
} from "../../../../clients/typescript/runtime/dist/index.js";
import {
  Recorder,
  digest,
  monotonicNs,
} from "../../../../tests/endurance_history/recorders/typescript/history.js";
import { TicketDeskCampaignClient } from "../generated/typescript/client.js";
import { OrderDeskClient } from "../../../orderdesk/generated/typescript/client.js";

interface WorkerConfig {
  worker: string;
  database: string;
  orders_database: string;
  desk_socket: string;
  desk_identity: string;
  orders_socket: string;
  orders_identity: string;
  history_path: string;
  frontier_path: string;
  node_slot: string;
  follower_slot: string;
  incarnation: number;
  organization_id: string;
  keys: string[];
  commands_per_sec: number;
  reads_per_sec: number;
  duration_ms: number;
  seed: number;
  order_id_base: number;
  skus: number;
  wallets: number;
}

class SplitMix64 {
  private state: bigint;
  constructor(seed: bigint) {
    this.state = seed & 0xffff_ffff_ffff_ffffn;
  }
  next(): bigint {
    this.state = (this.state + 0x9e3779b97f4a7c15n) & 0xffff_ffff_ffff_ffffn;
    let z = this.state;
    z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & 0xffff_ffff_ffff_ffffn;
    z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & 0xffff_ffff_ffff_ffffn;
    return (z ^ (z >> 31n)) & 0xffff_ffff_ffff_ffffn;
  }
}

function deterministicUuid(domain: number, hi: bigint, lo: bigint): string {
  const b = new Uint8Array(16);
  const view = new DataView(b.buffer);
  const hiBuf = new Uint8Array(8);
  new DataView(hiBuf.buffer).setBigUint64(0, hi, false);
  const loBuf = new Uint8Array(8);
  new DataView(loBuf.buffer).setBigUint64(0, lo, false);
  b[0] = 0x01;
  b[1] = 0x93;
  b[2] = domain & 0xff;
  b[3] = hiBuf[3];
  b[4] = hiBuf[4];
  b[5] = hiBuf[5];
  b[6] = 0x70 | (hiBuf[6] & 0x0f);
  b[7] = hiBuf[7];
  b[8] = 0x80 | (loBuf[0] & 0x3f);
  b.set(loBuf.subarray(1, 8), 9);
  const hex = Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
  void view;
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

async function loadIdentity(path: string): Promise<DriverApplicationIdentity> {
  const text = await readFile(path, "utf8");
  const wire = JSON.parse(text) as Omit<DriverApplicationIdentity, "contractVersion"> & {
    contractVersion: number;
  };
  return { ...wire, contractVersion: BigInt(wire.contractVersion) };
}

function classifyError(error: unknown): { resultClass: "failed" | "unknown"; code: string } {
  if (error instanceof DriverApplicationError) {
    const code = error.details.code || "RDB-OUTCOME-0001";
    if (error.details.recoveryAction === "resolve_with_same_idempotency_key") {
      return { resultClass: "unknown", code };
    }
    return { resultClass: "failed", code };
  }
  return { resultClass: "unknown", code: "RDB-OUTCOME-0001" };
}

async function main(): Promise<void> {
  const cfgPath = process.argv[2];
  if (!cfgPath) {
    throw new Error("usage: worker.ts <config.json>");
  }
  const cfg = JSON.parse(await readFile(cfgPath, "utf8")) as WorkerConfig;
  const deskIdentity = await loadIdentity(cfg.desk_identity);
  const ordersIdentity = await loadIdentity(cfg.orders_identity);

  const deskDriver = await DriverApplicationTransport.connect({
    socketPath: cfg.desk_socket,
    identity: deskIdentity,
  });
  const ordersDriver = await DriverApplicationTransport.connect({
    socketPath: cfg.orders_socket,
    identity: ordersIdentity,
  });
  const recorder = new Recorder(cfg.history_path, cfg.worker, "typescript");

  try {
    const deskClient = new TicketDeskCampaignClient(
      new DriverGeneratedApplicationTransport(deskDriver),
      2,
    );
    const ordersClient = new OrderDeskClient(
      new DriverGeneratedApplicationTransport(ordersDriver),
      2,
    );

    const rng = new SplitMix64(BigInt(cfg.seed));
    let commandsOk = 0;
    let readsOk = 0;
    let sagasOk = 0;
    let highestCommit = 0n;
    let highestSnapshot = 0n;

    const cmdRate = Math.max(1, cfg.commands_per_sec);
    const readRatio = Math.max(1, Math.floor(cfg.reads_per_sec / cmdRate));
    const stepMs = Math.max(1, Math.floor(1000 / cmdRate));
    const deadline = Date.now() + cfg.duration_ms;
    let opSeq = 0n;
    let sagaSeq = 0n;

    while (Date.now() < deadline || commandsOk === 0) {
      const stepStart = Date.now();
      opSeq += 1n;
      const key = cfg.keys[Number(rng.next() % BigInt(cfg.keys.length))];
      const elemId = deterministicUuid(0x51, BigInt(cfg.seed), opSeq);
      const idemKey = `${cfg.worker}-append-${opSeq.toString()}`;
      const payload = `elem:${elemId}`;
      const inputDigest = digest(`${cfg.organization_id}:${key}:${elemId}:${payload}`);
      const opId = `${cfg.worker}-w-${opSeq.toString()}`;

      let lastCommit: bigint | undefined;
      const invokeNs = monotonicNs();
      try {
        const res = await deskClient.appendLogEntry({
          idempotency_key: idemKey,
          organization_id: cfg.organization_id,
          log_id: key,
          element_id: elemId,
          payload,
        });
        let position: bigint | null = null;
        let outcomeDigest: string | null = null;
        if (res.outcome.outcome === "Appended") {
          position = res.outcome.position;
          outcomeDigest = digest(`appended:${res.outcome.length.toString()}:${res.outcome.position.toString()}`);
        }
        if (res.commitSequence !== undefined) {
          lastCommit = res.commitSequence;
          if (lastCommit > highestCommit) highestCommit = lastCommit;
        }
        commandsOk += 1;
        recorder.finish((returnNs) => ({
          kind: "write",
          op: opId,
          attempt: 0,
          invoke_ns: invokeNs,
          return_ns: returnNs,
          node: cfg.node_slot,
          database: cfg.database,
          key,
          element: elemId,
          idempotency_key: idemKey,
          input_digest: inputDigest,
          result: "ok",
          error: null,
          commit_sequence: res.commitSequence ?? null,
          incarnation: BigInt(cfg.incarnation),
          contract_version: BigInt(res.contractVersion),
          replayed: res.replayed,
          outcome_digest: outcomeDigest,
          position,
        }));
      } catch (err) {
        const { resultClass, code } = classifyError(err);
        recorder.finish((returnNs) => ({
          kind: "write",
          op: opId,
          attempt: 0,
          invoke_ns: invokeNs,
          return_ns: returnNs,
          node: cfg.node_slot,
          database: cfg.database,
          key,
          element: elemId,
          idempotency_key: idemKey,
          input_digest: inputDigest,
          result: resultClass,
          error: code,
          commit_sequence: null,
          incarnation: null,
          contract_version: null,
          replayed: false,
          outcome_digest: null,
          position: null,
        }));
      }

      for (let rIdx = 0; rIdx < readRatio; rIdx += 1) {
        const readOp = `${cfg.worker}-r-${opSeq.toString()}-${rIdx}`;
        const isCausal = rIdx === 0 && lastCommit !== undefined;
        const policy = isCausal ? "causal" : "available";
        const tokenSequence = isCausal && lastCommit !== undefined ? lastCommit : null;
        const options = isCausal && lastCommit !== undefined ? { readAfterCommit: lastCommit } : {};
        const windowSize = 32;
        const rInvoke = monotonicNs();
        try {
          const readRes = await deskClient.readAppendLog(
            {
              organization_id: cfg.organization_id,
              log_id: key,
              window: windowSize,
            },
            options,
          );
          let length = 0n;
          const tail: Array<{ position: bigint; element: string }> = [];
          if (readRes.value.outcome === "Found") {
            length = readRes.value.log.length;
            const sorted = [...readRes.value.tail].sort((a, b) =>
              a.position < b.position ? -1 : a.position > b.position ? 1 : 0,
            );
            for (const entry of sorted) {
              tail.push({ position: entry.position, element: entry.element_id });
            }
          }
          if (readRes.applicationHead > highestSnapshot) highestSnapshot = readRes.applicationHead;
          readsOk += 1;
          recorder.finish((returnNs) => ({
            kind: "read",
            op: readOp,
            attempt: 0,
            invoke_ns: rInvoke,
            return_ns: returnNs,
            node: cfg.follower_slot,
            database: cfg.database,
            key,
            policy,
            token_sequence: tokenSequence,
            result: "ok",
            error: null,
            snapshot: readRes.applicationHead,
            contract_version: BigInt(readRes.identity.contractVersion),
            length,
            window: windowSize,
            tail,
          }));
        } catch (err) {
          const { code } = classifyError(err);
          recorder.finish((returnNs) => ({
            kind: "read",
            op: readOp,
            attempt: 0,
            invoke_ns: rInvoke,
            return_ns: returnNs,
            node: cfg.follower_slot,
            database: cfg.database,
            key,
            policy,
            token_sequence: tokenSequence,
            result: "failed",
            error: code,
            snapshot: null,
            contract_version: null,
            length: null,
            window: windowSize,
            tail: [],
          }));
        }
      }

      if (opSeq % 2n === 1n) {
        sagaSeq += 1n;
        const orderId = BigInt(cfg.order_id_base) + sagaSeq;
        const sagaId = deterministicUuid(0x52, BigInt(cfg.seed), orderId);
        const sku = (rng.next() % BigInt(Math.max(1, cfg.skus))) + 1n;
        const funded = BigInt(Math.max(1, cfg.wallets - 1));
        const accountId = (rng.next() % funded) + 1n;
        const rejectOrder = sagaSeq % 3n === 0n;
        const started = await ordersClient.startPlaceOrder(
          {
            idempotency_key: `${cfg.worker}-saga-${orderId.toString()}`,
            saga_id: sagaId,
            organization_id: cfg.organization_id,
            order_id: orderId,
            sku,
            account_id: accountId,
            quantity: 1n,
            amount: 10n,
            reject_order: rejectOrder,
          },
          5000n,
        );
        let view = started.instance;
        if (view.status !== "completed" && view.status !== "compensated" && view.status !== "aborted_clean") {
          const awaited = await ordersClient.awaitPlaceOrder(sagaId, 5000n);
          if (!awaited) throw new Error(`typescript awaitPlaceOrder returned null for ${sagaId}`);
          view = awaited;
        }
        const state = view.status === "aborted_clean" ? "no_effect" : view.status;
        sagasOk += 1;
        recorder.finish((atNs) => ({
          kind: "saga",
          database: cfg.orders_database,
          saga_id: sagaId,
          state,
          uncompensated_steps: null,
          at_ns: atNs,
        }));
      }

      const elapsed = Date.now() - stepStart;
      if (elapsed < stepMs && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, stepMs - elapsed));
      }
    }

    recorder.flush();
    await writeFile(
      cfg.frontier_path,
      JSON.stringify({
        worker: cfg.worker,
        language: "typescript",
        commands_ok: commandsOk,
        reads_ok: readsOk,
        sagas_ok: sagasOk,
        highest_commit_sequence: Number(highestCommit),
        highest_snapshot_sequence: Number(highestSnapshot),
      }),
      { mode: 0o600 },
    );
  } finally {
    recorder.close();
    await deskDriver.shutdown();
    await ordersDriver.shutdown();
  }
}

main().catch((err) => {
  console.error("campaign-ts-worker:", err);
  process.exitCode = 1;
});
