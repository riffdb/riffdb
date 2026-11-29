// req: END-016
// The TypeScript worker's client history recorder.
//
// Writes the history format `riffdb.multi-node-endurance-history/v1` that the
// Rust oracle in `riffdb_testkit_server::history` checks. Node's
// `process.hrtime.bigint()` reads CLOCK_MONOTONIC on Linux, the clock every
// language recorder shares. Node runs one thread, so appending synchronously
// at return orders the file by return time.

import { createHash } from "node:crypto";
import { closeSync, fdatasyncSync, openSync, writeSync } from "node:fs";

export const SCHEMA = "riffdb.multi-node-endurance-history/v1";
export const CLOCK = "linux-clock-monotonic-ns";
const MAX_LINE_BYTES = 1 << 20;

const ORDER_FIELDS: Record<string, string> = {
  write: "return_ns",
  read: "return_ns",
  probe: "return_ns",
  fault: "injected_ns",
  recovered: "recovered_ns",
  checkpoint: "reached_ns",
  effect: "at_ns",
  consumer_position: "at_ns",
  saga: "at_ns",
  replication_refusal: "at_ns",
  projection_status: "at_ns",
  fence: "observed_ns",
  promotion: "observed_ns",
  migration: "prepared_ns",
  lookup: "return_ns",
  step: "ended_ns",
};

export type HistoryRecord = { kind: string; [field: string]: unknown };

/** Nanoseconds of CLOCK_MONOTONIC. */
export function monotonicNs(): bigint {
  return process.hrtime.bigint();
}

/**
 * The shared monotonic clock and the wall clock read together: the wall
 * reading paired with the midpoint of two monotonic readings around it.
 */
export function clockAnchor(): { monotonic_ns: bigint; unix_ns: bigint } {
  const before = monotonicNs();
  const unix = BigInt(Date.now()) * 1_000_000n;
  const after = monotonicNs();
  return { monotonic_ns: before + (after - before) / 2n, unix_ns: unix };
}

/** Lowercase hex SHA-256. */
export function digest(data: string | Uint8Array): string {
  return createHash("sha256").update(data).digest("hex");
}

/**
 * Serializes with nanosecond bigints as JSON integers. Each value is encoded
 * by its own type, so no string can ever be mistaken for an integer.
 */
function encode(value: unknown): string {
  if (typeof value === "bigint") {
    if (value < 0n) {
      throw new Error("history integers are unsigned");
    }
    return value.toString();
  }
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new Error("history numbers are unsigned safe integers");
    }
    return String(value);
  }
  if (value === null || typeof value === "string" || typeof value === "boolean") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map(encode).join(",")}]`;
  }
  if (typeof value === "object") {
    const fields = Object.entries(value as Record<string, unknown>).filter(
      ([, field]) => field !== undefined,
    );
    return `{${fields.map(([key, field]) => `${JSON.stringify(key)}:${encode(field)}`).join(",")}}`;
  }
  throw new Error(`a history record cannot hold a ${typeof value}`);
}

export class Recorder {
  private fd: number;
  private lastOrder = 0n;

  /** Creates a new history file (it must not exist) and writes its header. */
  constructor(path: string, worker: string, language = "typescript") {
    this.fd = openSync(path, "wx");
    this.line({
      kind: "header",
      schema: SCHEMA,
      worker,
      language,
      clock: CLOCK,
      anchor: clockAnchor(),
    });
  }

  /** Records an operation that has just returned. */
  finish(build: (returnNs: bigint) => HistoryRecord): void {
    const now = monotonicNs();
    this.append(build(now > this.lastOrder ? now : this.lastOrder));
  }

  /** Records a record whose times the caller already took. */
  record(record: HistoryRecord): void {
    this.append(record);
  }

  flush(): void {
    fdatasyncSync(this.fd);
  }

  close(): void {
    this.flush();
    closeSync(this.fd);
  }

  private append(record: HistoryRecord): void {
    if (record.kind === "header") {
      throw new Error("a header is written only once");
    }
    const field = ORDER_FIELDS[record.kind];
    if (field !== undefined) {
      const order = record[field];
      if (typeof order !== "bigint") {
        throw new Error(`${field} must be a bigint nanosecond time`);
      }
      if (order < this.lastOrder) {
        throw new Error("record is out of order-time order");
      }
      this.lastOrder = order;
    }
    this.line(record);
  }

  private line(record: HistoryRecord): void {
    const text = `${encode(record)}\n`;
    if (Buffer.byteLength(text) > MAX_LINE_BYTES) {
      throw new Error("record exceeds the line bound");
    }
    writeSync(this.fd, text);
  }
}
