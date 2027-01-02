import { createConnection, type Socket } from "node:net";

const MAX_FRAME_BYTES = 8 * 1_024 * 1_024;
const MAX_ENCODED_BYTES_VALUE = 1_398_104;
const MAX_PENDING_REQUESTS = 256;
const DEFAULT_DEADLINE_MILLIS = 30_000;
const REACTIVE_PROCESSING_ALLOWANCE_MILLIS = 5_000;

export const invokeReactiveNext = Symbol("invokeReactiveNext");
const CANCELLATION_GRACE_MILLIS = 1_000;
/** Decimal digits always inside `Number.MAX_SAFE_INTEGER` (9007199254740991). */
const SAFE_INTEGER_DIGITS = 15;
const MIN_SAFE_INTEGER_EXACT = BigInt(Number.MIN_SAFE_INTEGER);
const MAX_SAFE_INTEGER_EXACT = BigInt(Number.MAX_SAFE_INTEGER);
const MAX_COLLECTION_ITEMS = 4_096;
const MAX_RESPONSE_ROWS = 65_534;
const MAX_VALUE_DEPTH = 32;
const HASH = /^[0-9a-f]{64}$/;
const SYMBOL = /^[A-Za-z0-9_.-]{1,256}$/;
// An application uuid is any 128 bits; its only text form is lowercase 8-4-4-4-12 (ADR-0411).
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const REQUEST_ID = /^[A-Za-z0-9_.-]{1,128}$/;
const MAX_U64 = 18_446_744_073_709_551_615n;
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });
let nextSession = 0;

/** Exact alpha driver protocol generation. */
export const DRIVER_PROTOCOL_VERSION = 4 as const;
/** Exact tagged value registry compiled into `riffdb-driverd`. */
export const DRIVER_VALUE_REGISTRY_HASH = "8e1681ddf5e6a82e7fa646f9737128ad7e36f54f8b5846ac6e33e732125407e5" as const;
/** Exact structured-error registry compiled into `riffdb-driverd`. */
export const DRIVER_ERROR_REGISTRY_HASH = "b94d685ecbc18f2369a2bfa1a53139d06100699c4ee41b31c86d6a7e17039850" as const;

export type DriverValue =
  | { readonly type: "null" }
  | { readonly type: "bool"; readonly value: boolean }
  | { readonly type: "i64" | "u64" | "string" | "uuid" | "enum" | "bytes" | "date"; readonly value: string }
  | { readonly type: "timestamp"; readonly value: DriverTimestamp }
  | { readonly type: "decimal"; readonly value: DriverDecimal }
  | { readonly type: "money"; readonly value: DriverMoney }
  | { readonly type: "vector"; readonly value: DriverVector }
  | { readonly type: "list"; readonly value: ReadonlyArray<DriverValue> }
  | { readonly type: "record"; readonly value: Readonly<Record<string, DriverValue>> };

export interface DriverTimestamp {
  readonly seconds: string;
  readonly nanos: number;
}

export interface DriverDecimal {
  readonly coefficient: string;
  readonly scale: number;
  readonly precision?: number | null;
}

export interface DriverMoney {
  readonly currency: string;
  readonly amount: DriverDecimal;
}

export interface DriverVector {
  readonly component_bits: ReadonlyArray<number>;
}

export interface ExactDecimalValue {
  readonly coefficientTwosComplement: Uint8Array;
  readonly scale: number;
  readonly precision: number;
}

export interface ExactMoneyValue<Currency extends string = string> {
  readonly currency: Currency;
  readonly amount: ExactDecimalValue;
}

export function exactDecimal(value: string, precision: number, scale: number): ExactDecimalValue {
  if (!Number.isInteger(precision) || precision < 1 || precision > 38
      || !Number.isInteger(scale) || scale < 0 || scale > precision) {
    throw new Error("invalid exact decimal type");
  }
  const match = /^(-?)([0-9]+)(?:\.([0-9]+))?$/.exec(value);
  if (match === null || value.length > 128) throw new Error("invalid exact decimal text");
  const fractional = match[3] ?? "";
  if (fractional.length > scale) throw new Error("exact decimal exceeds scale");
  let coefficient = BigInt(`${match[2]}${fractional.padEnd(scale, "0")}`);
  if (match[1] === "-" && coefficient !== 0n) coefficient = -coefficient;
  const limit = 10n ** BigInt(precision);
  if (coefficient <= -limit || coefficient >= limit) throw new Error("exact decimal exceeds precision");
  return { coefficientTwosComplement: signedTwosComplement(coefficient), scale, precision };
}

export function exactMoney<const Currency extends string>(
  currency: Currency,
  value: string,
): ExactMoneyValue<Currency> {
  if (!/^[A-Z]{3}$/.test(currency)) throw new Error("invalid exact money currency");
  return { currency, amount: exactDecimal(value, 38, 2) };
}

export interface DriverApplicationIdentity {
  readonly applicationManifestHash?: string;
  readonly operationCatalogHash?: string;
  readonly contractLineage?: string;
  readonly contractVersion?: bigint;
  readonly contractBundleHash?: string;
  readonly database?: string;
  readonly role?: string;
  readonly roleDefinitionHash?: string;
  readonly remoteIdentityHash?: string;
  readonly tenant?: string;
}

export interface ResolvedDriverApplicationIdentity {
  readonly applicationManifestHash: string;
  readonly operationCatalogHash: string;
  readonly contractLineage: string;
  readonly contractVersion: bigint;
  readonly contractBundleHash: string;
  readonly database: string;
  readonly role: string;
  readonly roleDefinitionHash: string;
  readonly remoteIdentityHash: string;
  readonly tenant?: string;
}

export interface DriverApplicationTransportOptions {
  readonly socketPath: string;
  readonly identity?: DriverApplicationIdentity;
  readonly tenant?: string;
}

export interface DriverConnectFromEnvOptions {
  readonly socketPath?: string;
  readonly endpoint?: string;
  readonly credentialFile?: string;
  readonly tlsTrustRoot?: string;
  readonly tlsServerName?: string;
  readonly poolConnections?: number;
  readonly streamsPerConnection?: number;
  readonly identity?: Partial<DriverApplicationIdentity>;
  readonly role?: string;
  readonly database?: string;
  readonly tenant?: string;
  readonly prefix?: string;
  readonly envPrefix?: string;
  readonly env?: Readonly<Record<string, string | undefined>>;
}

export interface DriverOperation {
  readonly name: string;
  readonly inputSchemaHash: string;
}

export interface DriverInvokeOptions {
  readonly deadlineMillis?: number;
  readonly maximumAttempts?: number;
  readonly readAfterCommit?: bigint;
  readonly cursor?: string;
  readonly queryConsistency?: "admissionHead";
  readonly signal?: AbortSignal;
  readonly acceptCompactResult?: boolean;
  readonly acceptPackedResult?: boolean;
}

export interface DriverCompactQueryResult {
  readonly outcome: string;
  readonly resultName: string;
  readonly entity: string;
  readonly fields: ReadonlyArray<string>;
  readonly rows: ReadonlyArray<ReadonlyArray<DriverValue>>;
}

export interface DriverPackedColumn {
  readonly data: Uint8Array;
  readonly offsets: ReadonlyArray<number>;
}

export interface DriverPackedQueryResult {
  readonly outcome: string;
  readonly resultName: string;
  readonly entity: string;
  readonly fields: ReadonlyArray<string>;
  readonly rowCount: number;
  readonly columns: ReadonlyArray<DriverPackedColumn>;
}

export interface DriverResult {
  readonly value?: DriverValue;
  readonly compact?: DriverCompactQueryResult;
  readonly packed?: DriverPackedQueryResult;
  readonly applicationHead?: bigint;
  readonly cursor?: string;
  readonly disposition?: "page" | "bounded_progress";
  readonly replayed: boolean;
}

export interface DriverBatchSuccess {
  readonly value: DriverValue;
  readonly commitSequence?: bigint;
  readonly outcomeUri?: string;
  readonly replayed: boolean;
}

export interface DriverBatchItem {
  readonly index: number;
  readonly result?: DriverBatchSuccess;
  readonly error?: DriverApplicationError;
}

export interface DriverBatchResult {
  readonly items: ReadonlyArray<DriverBatchItem>;
  readonly checkpoint: number;
  readonly total: number;
}

export type ExecutionLimitResource = "hidden work ceiling";

export interface DriverErrorDetails {
  readonly code: string;
  readonly category: string;
  readonly operation?: string;
  readonly symbolPath: ReadonlyArray<string>;
  readonly authorizationDiagnostic?: string;
  readonly idempotencyDiagnostic?: string;
  readonly resource?: ExecutionLimitResource;
  readonly contractLineage?: string;
  readonly contractVersion?: bigint;
  readonly traceId?: string;
  readonly incidentId?: string;
  readonly message: string;
  readonly retryability: string;
  readonly recoveryAction: string;
  readonly outcomeUncertain: boolean;
}

const RIFFDB_APPLICATION_ERROR = Symbol.for("riffdb.application.error");

/** Checked public error returned by the Rust driver host. */
export class DriverApplicationError extends Error {
  public override readonly name = "DriverApplicationError";
  public readonly details: DriverErrorDetails;

  public static override [Symbol.hasInstance](value: unknown): value is DriverApplicationError {
    return (
      value instanceof Error &&
      (value as unknown as Record<PropertyKey, unknown>)[RIFFDB_APPLICATION_ERROR] === true
    );
  }

  public constructor(details: DriverErrorDetails) {
    let text = `${details.code}: ${details.message}`;
    if (details.symbolPath.length > 0) {
      text += ` (${details.symbolPath.join(".")})`;
    }
    const diagnostic = details.authorizationDiagnostic ?? details.idempotencyDiagnostic;
    if (diagnostic !== undefined) {
      text += ` [diagnostic: ${diagnostic}]`;
    }
    super(text);
    this.details = details;
    Object.defineProperty(this, RIFFDB_APPLICATION_ERROR, { value: true });
  }
}

type DriverResponse = Record<string, unknown>;
interface PendingRequest {
  readonly resolve: (response: DriverResponse) => void;
  readonly reject: (error: Error, uncertain: boolean) => void;
  readonly cancel?: () => void;
}

export interface NativeDriverBackend {
  readonly tenant: string | undefined;
  readonly identity: ResolvedDriverApplicationIdentity;
  executeCommand(request: {
    readonly contractLineage: string;
    readonly contractVersion: bigint;
    readonly commandName: string;
    readonly planHash: string;
    readonly input: Readonly<Record<string, DriverValue>>;
    readonly byIdentity?: boolean;
    readonly maximumAttempts: number;
    readonly deadlineMillis?: number;
    readonly signal?: AbortSignal;
  }): Promise<DriverResult>;
  executeCommandBatch(request: {
    readonly contractLineage: string;
    readonly contractVersion: bigint;
    readonly commandName: string;
    readonly planHash: string;
    readonly items: ReadonlyArray<Readonly<Record<string, DriverValue>>>;
    readonly concurrency: number;
    readonly checkpoint: number;
    readonly maximumAttempts: number;
    readonly deadlineMillis?: number;
    readonly signal?: AbortSignal;
  }): Promise<DriverBatchResult>;
  executeNamedQuery(request: {
    readonly contractLineage: string;
    readonly contractVersion: bigint;
    readonly contractBundleHash: string;
    readonly moduleHash: string;
    readonly queryName: string;
    readonly planHash: string;
    readonly parameters: Readonly<Record<string, DriverValue>>;
    readonly cursor?: string;
    readonly readAfterCommit?: bigint;
    readonly queryConsistency?: "admissionHead";
    readonly maximumAttempts: number;
    readonly deadlineMillis?: number;
    readonly acceptCompactResult?: boolean;
    readonly acceptPackedResult?: boolean;
    readonly signal?: AbortSignal;
  }): Promise<DriverResult>;
  executeVectorInspection(request: {
    readonly contractLineage: string;
    readonly contractVersion: bigint;
    readonly contractBundleHash: string;
    readonly entityName: string;
    readonly fieldName: string;
    readonly kind: string;
    readonly partition: DriverValue;
    readonly limit: number;
    readonly cursor?: string;
    readonly deadlineMillis?: number;
    readonly signal?: AbortSignal;
  }): Promise<DriverResult>;
  executeReactive(request: {
    readonly action: string;
    readonly reactiveModuleHash: string;
    readonly operationName: string;
    readonly consumerName?: string;
    readonly input: Readonly<Record<string, DriverValue>>;
    readonly cursor?: string;
    readonly deadlineMillis?: number;
    readonly contractVersion?: bigint;
    readonly reactionName?: string;
    readonly reactionCommandName?: string;
    readonly reactionCommandId?: number;
    readonly causationToken?: string;
    readonly signal?: AbortSignal;
  }): Promise<DriverResult>;
  shutdown(): Promise<void>;
}

const NATIVE_BACKEND = Symbol("riffdb.nativeBackend");
const CREATE_NATIVE_TRANSPORT = Symbol("riffdb.createNativeTransport");

export function getNativeBackend(transport: DriverApplicationTransport): NativeDriverBackend | undefined {
  return (transport as unknown as Record<PropertyKey, unknown>)[NATIVE_BACKEND] as NativeDriverBackend | undefined;
}

export function createNativeDriverTransport(backend: NativeDriverBackend): DriverApplicationTransport {
  return DriverApplicationTransport[CREATE_NATIVE_TRANSPORT](backend);
}

export function decodeDriverResponseJson(raw: string): DriverResult {
  const response = exactObject(decodeJson(raw));
  if (response.type === "error") throw decodeError(response);
  return decodeResult(response);
}

export function decodeDriverBatchResponseJson(
  raw: string,
  expectedTotal: number,
  requestedCheckpoint: number,
): DriverBatchResult {
  const response = exactObject(decodeJson(raw));
  if (response.type === "error") throw decodeError(response);
  return decodeBatchResult(response, expectedTotal, requestedCheckpoint);
}

export function encodeDriverJsonBody(value: unknown): string {
  return encodeFrameBody(value);
}

export function validateDriverRecordInput(value: Readonly<Record<string, DriverValue>>): void {
  validateDriverRecord(value);
}

export function makeOutcomeUnknownError(operation: string): DriverApplicationError {
  return outcomeUnknown(operation);
}

/**
 * One retained, bounded local session to `riffdb-driverd` or an in-process Rust N-API backend.
 */
export class DriverApplicationTransport {
  readonly #nativeBackend: NativeDriverBackend | undefined;
  readonly #socketPath: string;
  #socket: Socket | undefined;
  #identity: DriverApplicationIdentity;
  #resolvedIdentity: ResolvedDriverApplicationIdentity | undefined;
  readonly #tenant: string | undefined;
  readonly #requestPrefix: string;
  readonly #pending = new Map<string, PendingRequest>();
  readonly #inputChunks: Buffer[] = [];
  #inputLength = 0;
  #nextRequest = 1;
  #closed = false;
  #disconnected = false;
  #reconnecting: Promise<void> | undefined;

  private constructor(
    init:
      | {
          readonly kind: "socket";
          readonly socketPath: string;
          readonly socket: Socket;
          readonly identity: DriverApplicationIdentity;
          readonly tenant: string | undefined;
        }
      | {
          readonly kind: "native";
          readonly backend: NativeDriverBackend;
        },
  ) {
    nextSession = nextSession === Number.MAX_SAFE_INTEGER ? 1 : nextSession + 1;
    if (init.kind === "native") {
      this.#nativeBackend = init.backend;
      this.#socketPath = "";
      this.#socket = undefined;
      this.#identity = init.backend.identity;
      this.#resolvedIdentity = init.backend.identity;
      this.#tenant = init.backend.tenant;
      this.#requestPrefix = `ts.native.${process.pid}.${nextSession}`;
      Object.defineProperty(this, NATIVE_BACKEND, { value: init.backend, enumerable: false });
    } else {
      this.#nativeBackend = undefined;
      this.#socketPath = init.socketPath;
      this.#socket = init.socket;
      this.#identity = init.identity;
      this.#tenant = init.tenant;
      this.#requestPrefix = `ts.${process.pid}.${nextSession}`;
      this.#attachSocket(init.socket);
    }
  }

  public static [CREATE_NATIVE_TRANSPORT](backend: NativeDriverBackend): DriverApplicationTransport {
    return new DriverApplicationTransport({ kind: "native", backend });
  }

  #attachSocket(socket: Socket): void {
    socket.on("data", (chunk: Buffer) => {
      if (this.#socket !== socket) return;
      this.#receive(chunk);
    });
    socket.on("error", () => {
      if (this.#socket !== socket) return;
      this.#disconnected = true;
      this.#inputChunks.length = 0;
      this.#inputLength = 0;
      this.#fail(new Error("RiffDB driver session failed"), true);
    });
    socket.on("close", () => {
      if (this.#socket !== socket) return;
      this.#disconnected = true;
      this.#inputChunks.length = 0;
      this.#inputLength = 0;
      this.#fail(new Error("RiffDB driver session closed"), true);
    });
  }

  /** Returns the bound tenant identifier when this session is tenant-scoped. */
  public get tenant(): string | undefined {
    const native = getNativeBackend(this);
    if (native !== undefined) return native.tenant;
    return this.#tenant;
  }

  /** Returns the resolved application identity verified during driver handshake. */
  public get identity(): ResolvedDriverApplicationIdentity {
    const native = getNativeBackend(this);
    if (native !== undefined) return native.identity;
    if (this.#resolvedIdentity === undefined) {
      throw new Error("RiffDB driver session has not completed handshake");
    }
    return this.#resolvedIdentity;
  }

  public static async connect(options: DriverApplicationTransportOptions): Promise<DriverApplicationTransport> {
    const tenant = resolveTransportTenant(options);
    validateTransportOptions(options);
    const deadline = AbortSignal.timeout(DEFAULT_DEADLINE_MILLIS);
    const socket = await openDriverSocket(options.socketPath, deadline);
    const transport = new DriverApplicationTransport({
      kind: "socket",
      socketPath: options.socketPath,
      socket,
      identity: options.identity ?? {},
      tenant,
    });
    try {
      await transport.#handshake(deadline);
      return transport;
    } catch (error) {
      socket.destroy();
      throw error;
    }
  }

  public static async connectFromEnv(
    options: DriverConnectFromEnvOptions = {},
  ): Promise<DriverApplicationTransport> {
    return DriverApplicationTransport.connect(resolveTransportOptionsFromEnv(options));
  }

  public async invoke(
    operation: DriverOperation,
    input: Readonly<Record<string, DriverValue>>,
    options: DriverInvokeOptions = {},
  ): Promise<DriverResult> {
    return this.#invoke(operation, input, options, 0);
  }

  public async [invokeReactiveNext](
    operation: DriverOperation,
    input: Readonly<Record<string, DriverValue>>,
    options: DriverInvokeOptions,
  ): Promise<DriverResult> {
    return this.#invoke(operation, input, options, REACTIVE_PROCESSING_ALLOWANCE_MILLIS);
  }

  async #invoke(
    operation: DriverOperation,
    input: Readonly<Record<string, DriverValue>>,
    options: DriverInvokeOptions,
    processingAllowanceMillis: number,
  ): Promise<DriverResult> {
    validateOperation(operation);
    validateDriverRecord(input);
    const lowered = lowerOptions(options);
    const deadline = AbortSignal.timeout(lowered.deadline_millis + processingAllowanceMillis);
    if (options.signal?.aborted) throw new Error("RiffDB driver request aborted");
    if (this.#nativeBackend !== undefined) {
      if (this.#closed) throw new Error("RiffDB driver session closed");
      throw new DriverApplicationError({
        code: "RDB-DRIVER-0003",
        category: "input",
        operation: operation.name,
        symbolPath: [],
        message: "direct native transport requires generated typed client operations; raw catalog invoke requires riffdb-driverd",
        retryability: "not_retryable",
        recoveryAction: "correct_request",
        outcomeUncertain: false,
      });
    }
    if (this.#closed || this.#disconnected || this.#socket === undefined || this.#socket.destroyed || this.#reconnecting !== undefined) {
      await waitForDriver(this.#ensureConnected(), deadline, options.signal);
    }
    const requestId = this.#requestId("invoke");
    const response = await this.#request({
      type: "invoke",
      request_id: requestId,
      operation: operation.name,
      input_schema_hash: operation.inputSchemaHash,
      input,
      options: lowered,
    }, requestId, deadline, operation.name, options.signal);
    return decodeResult(response);
  }

  public async batch(
    operation: DriverOperation,
    items: ReadonlyArray<Readonly<Record<string, DriverValue>>>,
    concurrency: number,
    checkpoint: number,
    options: DriverInvokeOptions = {},
  ): Promise<DriverBatchResult> {
    validateOperation(operation);
    if (items.length < 1 || items.length > MAX_COLLECTION_ITEMS
        || !Number.isInteger(concurrency) || concurrency < 1 || concurrency > 384
        || !Number.isInteger(checkpoint) || checkpoint < 0 || checkpoint > items.length
        || options.readAfterCommit !== undefined || options.cursor !== undefined
        || options.queryConsistency !== undefined) {
      throw new Error("invalid RiffDB driver batch bounds");
    }
    for (const input of items) validateDriverRecord(input);
    const lowered = lowerOptions(options);
    const deadline = AbortSignal.timeout(lowered.deadline_millis);
    if (options.signal?.aborted) throw new Error("RiffDB driver request aborted");
    if (this.#nativeBackend !== undefined) {
      if (this.#closed) throw new Error("RiffDB driver session closed");
      throw new DriverApplicationError({
        code: "RDB-DRIVER-0003",
        category: "input",
        operation: operation.name,
        symbolPath: [],
        message: "direct native transport requires generated typed client operations; raw catalog batch requires riffdb-driverd",
        retryability: "not_retryable",
        recoveryAction: "correct_request",
        outcomeUncertain: false,
      });
    }
    if (this.#closed || this.#disconnected || this.#socket === undefined || this.#socket.destroyed || this.#reconnecting !== undefined) {
      await waitForDriver(this.#ensureConnected(), deadline, options.signal);
    }
    const requestId = this.#requestId("batch");
    const response = await this.#request({
      type: "batch",
      request_id: requestId,
      operation: operation.name,
      input_schema_hash: operation.inputSchemaHash,
      items,
      concurrency,
      checkpoint,
      options: lowered,
    }, requestId, deadline, operation.name, options.signal);
    return decodeBatchResult(response, items.length, checkpoint);
  }

  /** Stops new work, sends a clean local EOF, and rejects unfinished waits. */
  public async shutdown(): Promise<void> {
    if (this.#nativeBackend !== undefined) {
      if (this.#closed) return;
      this.#closed = true;
      await this.#nativeBackend.shutdown();
      return;
    }
    if (this.#closed) return;
    this.#closed = true;
    this.#disconnected = true;
    const socket = this.#socket;
    if (socket !== undefined && !socket.destroyed) {
      for (const pending of this.#pending.values()) {
        pending.cancel?.();
      }
    }
    this.#fail(new Error("RiffDB driver session closed"), true);
    await new Promise<void>((resolve) => {
      if (socket === undefined || socket.destroyed) { resolve(); return; }
      socket.end(resolve);
    });
  }

  async #ensureConnected(): Promise<void> {
    if (this.#closed) throw new Error("RiffDB driver session closed");
    if (this.#reconnecting !== undefined) {
      await this.#reconnecting;
      return;
    }
    if (!this.#disconnected && this.#socket !== undefined && !this.#socket.destroyed) return;
    const task = (async () => {
      const deadline = AbortSignal.timeout(DEFAULT_DEADLINE_MILLIS);
      const socket = await openDriverSocket(this.#socketPath, deadline);
      if (this.#closed) {
        socket.destroy();
        throw new Error("RiffDB driver session closed");
      }
      this.#socket = socket;
      this.#inputChunks.length = 0;
      this.#inputLength = 0;
      this.#attachSocket(socket);
      try {
        await this.#handshake(deadline);
        if (socket.destroyed || this.#closed) throw new Error("RiffDB driver session closed");
        this.#disconnected = false;
      } catch (error) {
        this.#disconnected = true;
        socket.destroy();
        throw error;
      }
    })();
    this.#reconnecting = task;
    try {
      await task;
    } finally {
      if (this.#reconnecting === task) {
        this.#reconnecting = undefined;
      }
    }
  }

  async #handshake(deadline: AbortSignal): Promise<void> {
    const requestId = this.#requestId("handshake");
    const identity = this.#identity;
    const manifestHash = identity.applicationManifestHash ?? "";
    const catalogHash = identity.operationCatalogHash ?? "";
    const contractLineage = identity.contractLineage ?? "";
    const contractVersion = identity.contractVersion ?? 0n;
    const contractBundleHash = identity.contractBundleHash ?? "";
    const database = identity.database ?? "";
    const role = identity.role ?? "";
    const roleDefinitionHash = identity.roleDefinitionHash ?? "";
    const remoteIdentityHash = identity.remoteIdentityHash ?? "";
    const response = await this.#request({
      type: "handshake",
      request_id: requestId,
      protocol_version: DRIVER_PROTOCOL_VERSION,
      application_manifest_hash: manifestHash,
      operation_catalog_hash: catalogHash,
      contract_lineage: contractLineage,
      contract_version: contractVersion,
      contract_bundle_hash: contractBundleHash,
      value_registry_hash: DRIVER_VALUE_REGISTRY_HASH,
      error_registry_hash: DRIVER_ERROR_REGISTRY_HASH,
      database,
      role,
      role_definition_hash: roleDefinitionHash,
      remote_identity_hash: remoteIdentityHash,
    }, requestId, deadline);
    const resolvedContractVersion = requiredPositiveBigInt(response.contract_version);
    if (response.type !== "handshake"
        || response.protocol_version !== DRIVER_PROTOCOL_VERSION
        || typeof response.application_manifest_hash !== "string"
        || !HASH.test(response.application_manifest_hash)
        || (manifestHash !== "" && response.application_manifest_hash !== manifestHash)
        || typeof response.operation_catalog_hash !== "string"
        || !HASH.test(response.operation_catalog_hash)
        || (catalogHash !== "" && response.operation_catalog_hash !== catalogHash)
        || typeof response.contract_lineage !== "string"
        || !SYMBOL.test(response.contract_lineage)
        || (contractLineage !== "" && response.contract_lineage !== contractLineage)
        || (contractVersion !== 0n && resolvedContractVersion !== contractVersion)
        || typeof response.contract_bundle_hash !== "string"
        || !HASH.test(response.contract_bundle_hash)
        || (contractBundleHash !== "" && response.contract_bundle_hash !== contractBundleHash)
        || typeof response.database !== "string"
        || !SYMBOL.test(response.database)
        || (database !== "" && response.database !== database)
        || typeof response.role !== "string"
        || !SYMBOL.test(response.role)
        || (role !== "" && response.role !== role)
        || typeof response.role_definition_hash !== "string"
        || !HASH.test(response.role_definition_hash)
        || (roleDefinitionHash !== "" && response.role_definition_hash !== roleDefinitionHash)
        || typeof response.remote_identity_hash !== "string"
        || !HASH.test(response.remote_identity_hash)
        || (remoteIdentityHash !== "" && response.remote_identity_hash !== remoteIdentityHash)) {
      throw new Error("RiffDB driver identity mismatch");
    }
    this.#resolvedIdentity = {
      applicationManifestHash: response.application_manifest_hash,
      operationCatalogHash: response.operation_catalog_hash,
      contractLineage: response.contract_lineage,
      contractVersion: resolvedContractVersion,
      contractBundleHash: response.contract_bundle_hash,
      database: response.database,
      role: response.role,
      roleDefinitionHash: response.role_definition_hash,
      remoteIdentityHash: response.remote_identity_hash,
      ...(this.#tenant === undefined ? {} : { tenant: this.#tenant }),
    };
    this.#identity = this.#resolvedIdentity;
  }

  async #request(
    request: Record<string, unknown>,
    requestId: string,
    deadline: AbortSignal,
    operation?: string,
    signal?: AbortSignal,
  ): Promise<DriverResponse> {
    if (this.#closed || this.#socket === undefined || this.#socket.destroyed) throw new Error("RiffDB driver session closed");
    if (this.#pending.size >= MAX_PENDING_REQUESTS) throw new Error("RiffDB driver session is over capacity");
    if (signal?.aborted === true) throw new Error("RiffDB driver request was cancelled before submission");
    if (deadline.aborted) throw new Error("RiffDB driver request deadline elapsed before submission");
    const frame = encodeFrame(request);
    const socket = this.#socket;
    const cancel = (): void => {
      if (operation === undefined || socket.destroyed) return;
      socket.write(encodeFrame({
        type: "cancel",
        request_id: this.#requestId("cancel"),
        target_request_id: requestId,
      }));
    };
    let grace: NodeJS.Timeout | undefined;
    const abort = (): void => {
      if (!this.#pending.has(requestId)) return;
      cancel();
      grace = setTimeout(() => {
        this.#rejectRequest(requestId, new Error("RiffDB driver request was cancelled"));
      }, CANCELLATION_GRACE_MILLIS);
    };
    const timeout = (): void => {
      if (!this.#pending.has(requestId)) return;
      if (grace === undefined) cancel();
      this.#rejectRequest(requestId, new Error("RiffDB driver request deadline elapsed"));
    };
    const response = new Promise<DriverResponse>((resolve, reject) => {
      this.#pending.set(requestId, {
        resolve,
        reject: (error, uncertain) => reject(
          uncertain && operation !== undefined ? outcomeUnknown(operation) : error,
        ),
        ...(operation === undefined ? {} : { cancel }),
      });
      deadline.addEventListener("abort", timeout, { once: true });
      signal?.addEventListener("abort", abort, { once: true });
      socket.write(frame, (error) => {
        if (error === null || error === undefined) return;
        this.#rejectRequest(requestId, new Error("RiffDB driver session failed"));
      });
    });
    try {
      const value = await response;
      if (value.type === "error") throw decodeError(value);
      return value;
    } finally {
      deadline.removeEventListener("abort", timeout);
      signal?.removeEventListener("abort", abort);
      if (grace !== undefined) clearTimeout(grace);
    }
  }

  #rejectRequest(requestId: string, error: Error): void {
    const pending = this.#pending.get(requestId);
    if (pending === undefined) return;
    this.#pending.delete(requestId);
    pending.reject(error, true);
  }

  #receive(chunk: Buffer): void {
    if (this.#closed || chunk.length === 0) return;
    this.#inputChunks.push(chunk);
    this.#inputLength += chunk.length;
    while (this.#inputLength >= 4) {
      const length = this.#peekFrameLength();
      if (length < 2 || length > MAX_FRAME_BYTES) {
        this.#closed = true;
        this.#inputChunks.length = 0;
        this.#inputLength = 0;
        this.#fail(new Error("RiffDB driver returned an invalid frame"));
        this.#socket?.destroy();
        return;
      }
      if (this.#inputLength < length + 4) return;
      const body = this.#consumeFrame(length);
      let response: DriverResponse;
      try {
        response = exactObject(decodeJson(UTF8_DECODER.decode(body)));
      } catch {
        this.#closed = true;
        this.#inputChunks.length = 0;
        this.#inputLength = 0;
        this.#fail(new Error("RiffDB driver returned an invalid message"));
        this.#socket?.destroy();
        return;
      }
      const requestId = response.request_id;
      if (typeof requestId !== "string" || !REQUEST_ID.test(requestId)) {
        this.#closed = true;
        this.#inputChunks.length = 0;
        this.#inputLength = 0;
        this.#fail(new Error("RiffDB driver returned an invalid request identity"));
        this.#socket?.destroy();
        return;
      }
      const pending = this.#pending.get(requestId);
      if (pending === undefined) continue;
      this.#pending.delete(requestId);
      pending.resolve(response);
    }
  }

  #peekFrameLength(): number {
    const first = this.#inputChunks[0]!;
    if (first.length >= 4) {
      return first.readUInt32BE(0);
    }
    let b0 = 0;
    let b1 = 0;
    let b2 = 0;
    let b3 = 0;
    let idx = 0;
    outer: for (const chunk of this.#inputChunks) {
      for (let i = 0; i < chunk.length; i += 1) {
        const byte = chunk[i]!;
        if (idx === 0) b0 = byte;
        else if (idx === 1) b1 = byte;
        else if (idx === 2) b2 = byte;
        else {
          b3 = byte;
          break outer;
        }
        idx += 1;
      }
    }
    return ((b0 << 24) | (b1 << 16) | (b2 << 8) | b3) >>> 0;
  }

  #consumeFrame(bodyLength: number): Buffer {
    this.#skipBytes(4);
    const first = this.#inputChunks[0]!;
    if (first.length >= bodyLength) {
      const body = first.subarray(0, bodyLength);
      if (first.length === bodyLength) {
        this.#inputChunks.shift();
      } else {
        this.#inputChunks[0] = first.subarray(bodyLength);
      }
      this.#inputLength -= bodyLength;
      return body;
    }
    const body = Buffer.allocUnsafe(bodyLength);
    let offset = 0;
    while (offset < bodyLength) {
      const chunk = this.#inputChunks[0]!;
      const take = Math.min(chunk.length, bodyLength - offset);
      chunk.copy(body, offset, 0, take);
      offset += take;
      if (take === chunk.length) {
        this.#inputChunks.shift();
      } else {
        this.#inputChunks[0] = chunk.subarray(take);
      }
    }
    this.#inputLength -= bodyLength;
    return body;
  }

  #skipBytes(count: number): void {
    let remaining = count;
    while (remaining > 0) {
      const chunk = this.#inputChunks[0]!;
      if (chunk.length <= remaining) {
        remaining -= chunk.length;
        this.#inputChunks.shift();
      } else {
        this.#inputChunks[0] = chunk.subarray(remaining);
        remaining = 0;
      }
    }
    this.#inputLength -= count;
  }

  #fail(error: Error, uncertain = false): void {
    for (const pending of this.#pending.values()) pending.reject(error, uncertain);
    this.#pending.clear();
  }

  #requestId(kind: string): string {
    const value = `${this.#requestPrefix}.${kind}.${this.#nextRequest}`;
    this.#nextRequest = this.#nextRequest === Number.MAX_SAFE_INTEGER ? 1 : this.#nextRequest + 1;
    return value;
  }
}

function outcomeUnknown(operation: string): DriverApplicationError {
  return new DriverApplicationError({
    code: "RDB-UNCERTAIN-0101", category: "uncertainty", operation, symbolPath: [],
    message: "command outcome is not yet known", retryability: "not_retryable",
    recoveryAction: "resolve_with_same_idempotency_key", outcomeUncertain: true,
  });
}

async function openDriverSocket(path: string, deadline: AbortSignal): Promise<Socket> {
  const socket = createConnection({ path });
  try {
    await waitForDriver(new Promise<void>((resolve, reject) => {
      const onError = (): void => reject(new Error("RiffDB driver session failed"));
      socket.once("error", onError);
      socket.once("connect", () => { socket.off("error", onError); resolve(); });
    }), deadline);
    return socket;
  } catch (error) {
    socket.destroy();
    throw error;
  }
}

async function waitForDriver<T>(
  pending: Promise<T>,
  deadline: AbortSignal,
  signal?: AbortSignal,
): Promise<T> {
  const control = signal === undefined ? deadline : AbortSignal.any([deadline, signal]);
  let abort: (() => void) | undefined;
  try {
    return await Promise.race([pending, new Promise<never>((_resolve, reject) => {
      abort = (): void => reject(new Error(deadline.aborted
        ? "RiffDB driver request deadline elapsed before submission"
        : "RiffDB driver request was cancelled before submission"));
      if (control.aborted) abort();
      else control.addEventListener("abort", abort, { once: true });
    })]);
  } finally {
    if (abort !== undefined) control.removeEventListener("abort", abort);
  }
}

function lowerOptions(options: DriverInvokeOptions) {
  const deadline = options.deadlineMillis ?? DEFAULT_DEADLINE_MILLIS;
  const attempts = options.maximumAttempts ?? 3;
  if (!Number.isInteger(deadline) || deadline < 1 || deadline > 300_000
      || !Number.isInteger(attempts) || attempts < 1 || attempts > 10
      || (options.readAfterCommit !== undefined && options.readAfterCommit < 1n)
      || (options.cursor !== undefined && options.cursor.length > 16_384)
      || (options.queryConsistency !== undefined && options.queryConsistency !== "admissionHead")
      || (options.acceptPackedResult === true && options.acceptCompactResult !== true)) {
    throw new Error("invalid RiffDB driver invocation options");
  }
  return {
    deadline_millis: deadline,
    maximum_attempts: attempts,
    read_after_commit: options.readAfterCommit ?? null,
    cursor: options.cursor ?? null,
    query_consistency: options.queryConsistency === "admissionHead" ? "admission_head" : null,
    accept_compact_result: options.acceptCompactResult ?? false,
    accept_packed_result: options.acceptPackedResult ?? false,
  };
}

function encodeFrame(value: Record<string, unknown>): Buffer {
  const body = Buffer.from(encodeFrameBody(value), "utf8");
  if (body.length < 2 || body.length > MAX_FRAME_BYTES) throw new Error("RiffDB driver request exceeds the frame bound");
  const frame = Buffer.allocUnsafe(body.length + 4);
  frame.writeUInt32BE(body.length, 0);
  body.copy(frame, 4);
  return frame;
}

/**
 * Encodes the closed protocol without coercing u64 frontiers through the
 * JavaScript `number` domain. Only integral JSON numbers are admitted.
 */
/** Deterministic UTF-16 code-unit ordering for protocol field names. */
function compareFieldNames(left: string, right: string): number {
  if (left < right) return -1;
  return left > right ? 1 : 0;
}

function encodeJson(value: unknown, depth = 0): string {
  if (depth > MAX_VALUE_DEPTH + 4) throw new Error("RiffDB driver message exceeds the depth bound");
  if (value === null) return "null";
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "string") return JSON.stringify(value);
  if (typeof value === "bigint") {
    if (value < 0n || value > MAX_U64) throw new Error("invalid RiffDB driver integer");
    return value.toString();
  }
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value)) throw new Error("invalid RiffDB driver integer");
    return value.toString();
  }
  if (Array.isArray(value)) {
    if (value.length > MAX_COLLECTION_ITEMS) throw new Error("RiffDB driver collection exceeds its bound");
    const items: string[] = [];
    for (const item of value) items.push(encodeJson(item, depth + 1));
    return `[${items.join(",")}]`;
  }
  if (typeof value === "object" && value !== null) {
    // One pass instead of entries/filter/sort/map, and code-unit ordering
    // instead of `localeCompare`: collation is locale-dependent, so the
    // "closed protocol" encoding was not actually deterministic across hosts,
    // and full Unicode collation is far more work than field names need.
    const names: string[] = [];
    const record = value as Record<string, unknown>;
    for (const name of Object.keys(record)) {
      if (record[name] !== undefined) names.push(name);
    }
    if (names.length > MAX_COLLECTION_ITEMS) throw new Error("RiffDB driver record exceeds its bound");
    names.sort(compareFieldNames);
    const encoded: string[] = [];
    for (const name of names) {
      encoded.push(`${JSON.stringify(name)}:${encodeJson(record[name], depth + 1)}`);
    }
    return `{${encoded.join(",")}}`;
  }
  throw new Error("invalid RiffDB driver message");
}

/**
 * Serializes one frame, preferring V8's C++ serializer.
 *
 * `JSON.stringify` throws on a bigint, and this protocol carries bigint in only
 * two places: the handshake's `contract_version`, sent once per session, and an
 * explicit read-after-commit fence, which is absent unless the caller asks for
 * one. The ordinary per-operation frame therefore takes the fast path, and
 * anything holding a bigint falls back to the exact encoder, which keeps the
 * full u64 range.
 *
 * The fast path emits fields in insertion order rather than sorted order, and
 * leaves the collection and depth bounds to `validate_request` on the host.
 * Both are outbound frames this client constructs itself.
 */
function encodeFrameBody(value: unknown): string {
  try {
    return JSON.stringify(value);
  } catch {
    return encodeJson(value);
  }
}

/**
 * Parses integral JSON while preserving integers outside Number's exact range.
 *
 * This stays on the exact parser deliberately. A native `JSON.parse` fast path
 * measures faster, but it turns a frontier above `Number.MAX_SAFE_INTEGER` into
 * an imprecise double, which the envelope validators then reject; the exact
 * parser instead returns those digits as a string that converts to an exact
 * `BigInt`. Rejecting a legitimate large frontier is a functional regression,
 * and `u64 frontiers remain exact across the JSON number protocol` covers it.
 * Guarding the fast path needs a scan for bare integers of sixteen or more
 * digits, and because application u64 values travel as twenty-digit strings the
 * scan cannot be anchored on a literal, so it costs about 1.4us on a 4 KiB
 * frame and gives most of the win back.
 */
function decodeJson(value: string): unknown {
  const parser = new ExactJsonParser(value);
  return parser.parse();
}

class ExactJsonParser {
  #position = 0;
  private readonly source: string;

  public constructor(source: string) {
    this.source = source;
  }

  public parse(): unknown {
    const value = this.#value(0);
    this.#space();
    if (this.#position !== this.source.length) throw new Error("invalid RiffDB driver JSON");
    return value;
  }

  #value(depth: number): unknown {
    if (depth > MAX_VALUE_DEPTH + 4) throw new Error("RiffDB driver message exceeds the depth bound");
    this.#space();
    const token = this.source[this.#position];
    if (token === '"') return this.#string();
    if (token === "{") return this.#object(depth + 1);
    if (token === "[") return this.#array(depth + 1);
    if (token === "t") return this.#literal("true", true);
    if (token === "f") return this.#literal("false", false);
    if (token === "n") return this.#literal("null", null);
    if (token === "-" || (token !== undefined && token >= "0" && token <= "9")) return this.#integer();
    throw new Error("invalid RiffDB driver JSON");
  }

  #object(depth: number): Record<string, unknown> {
    this.#position += 1;
    const output: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    let count = 0;
    this.#space();
    if (this.source[this.#position] === "}") { this.#position += 1; return output; }
    for (;;) {
      this.#space();
      if (this.source[this.#position] !== '"') throw new Error("invalid RiffDB driver JSON");
      const name = this.#string();
      if (Object.hasOwn(output, name)) throw new Error("duplicate RiffDB driver JSON field");
      this.#space();
      if (this.source[this.#position] !== ":") throw new Error("invalid RiffDB driver JSON");
      this.#position += 1;
      output[name] = this.#value(depth);
      count += 1;
      if (count > MAX_COLLECTION_ITEMS) throw new Error("RiffDB driver record exceeds its bound");
      this.#space();
      const separator = this.source[this.#position];
      this.#position += 1;
      if (separator === "}") return output;
      if (separator !== ",") throw new Error("invalid RiffDB driver JSON");
    }
  }

  #array(depth: number): ReadonlyArray<unknown> {
    this.#position += 1;
    const output: unknown[] = [];
    this.#space();
    if (this.source[this.#position] === "]") { this.#position += 1; return output; }
    for (;;) {
      output.push(this.#value(depth));
      if (output.length > MAX_RESPONSE_ROWS + 1) throw new Error("RiffDB driver collection exceeds its bound");
      this.#space();
      const separator = this.source[this.#position];
      this.#position += 1;
      if (separator === "]") return output;
      if (separator !== ",") throw new Error("invalid RiffDB driver JSON");
    }
  }

  #string(): string {
    // Scans by code unit and takes one slice. An unescaped body is already its
    // own decoding, so the common case avoids per-character concatenation and
    // the nested `JSON.parse`; escapes fall back to it for exact unescaping.
    const source = this.source;
    const start = this.#position;
    let position = start + 1;
    let escapes = false;
    for (;;) {
      if (position >= source.length) throw new Error("invalid RiffDB driver JSON");
      const code = source.charCodeAt(position);
      if (code === 0x22) break;
      if (code === 0x5c) {
        escapes = true;
        position += 2;
        continue;
      }
      if (code < 0x20) throw new Error("invalid RiffDB driver JSON");
      position += 1;
    }
    this.#position = position + 1;
    if (!escapes) return source.slice(start + 1, position);
    const decoded: unknown = JSON.parse(source.slice(start, this.#position));
    if (typeof decoded !== "string") throw new Error("invalid RiffDB driver JSON");
    return decoded;
  }

  #integer(): number | string {
    // Scans in place. The previous form sliced the whole remaining payload and
    // ran a regex on the copy for every number, so a message cost O(n^2) in its
    // own length, and it built three BigInts per number including the bounds.
    const source = this.source;
    const start = this.#position;
    let position = start;
    if (source.charCodeAt(position) === 0x2d) position += 1;
    const digits = position;
    const first = source.charCodeAt(position);
    if (first === 0x30) {
      position += 1;
    } else if (first >= 0x31 && first <= 0x39) {
      position += 1;
      for (;;) {
        const code = source.charCodeAt(position);
        if (code >= 0x30 && code <= 0x39) {
          position += 1;
          continue;
        }
        break;
      }
    } else {
      throw new Error("invalid RiffDB driver JSON");
    }
    this.#position = position;
    const next = source.charCodeAt(position);
    if (next === 0x2e || next === 0x65 || next === 0x45) {
      throw new Error("non-integral RiffDB driver JSON number");
    }
    const text = source.slice(start, position);
    // Any run this short is exactly representable, so the safe-integer bound
    // needs no BigInt at all.
    if (position - digits <= SAFE_INTEGER_DIGITS) return Number(text);
    const exact = BigInt(text);
    if (exact >= MIN_SAFE_INTEGER_EXACT && exact <= MAX_SAFE_INTEGER_EXACT) return Number(exact);
    return text;
  }

  #literal<T>(text: string, value: T): T {
    if (!this.source.startsWith(text, this.#position)) throw new Error("invalid RiffDB driver JSON");
    this.#position += text.length;
    return value;
  }

  #space(): void {
    // RFC 8259 whitespace is exactly space, tab, LF and CR. The previous
    // `/\s/u` test allocated a one-character string and ran a Unicode regex per
    // position, and also admitted separators JSON does not allow.
    const source = this.source;
    let position = this.#position;
    for (;;) {
      const code = source.charCodeAt(position);
      if (code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d) {
        position += 1;
        continue;
      }
      break;
    }
    this.#position = position;
  }
}

function decodeResult(response: DriverResponse): DriverResult {
  if (response.type === "packed_query_result") {
    const outcome = boundedPattern(response.outcome, SYMBOL);
    const resultName = boundedPattern(response.result_name, SYMBOL);
    const entity = boundedPattern(response.entity, SYMBOL);
    if (!Array.isArray(response.fields) || response.fields.length < 1
        || response.fields.length > MAX_COLLECTION_ITEMS
        || !Number.isInteger(response.row_count) || (response.row_count as number) < 0
        || (response.row_count as number) > MAX_RESPONSE_ROWS
        || !Array.isArray(response.columns) || response.columns.length !== response.fields.length) {
      throw new Error("RiffDB driver returned an invalid packed result");
    }
    const fields = response.fields.map((field) => boundedPattern(field, SYMBOL));
    if (new Set(fields).size !== fields.length) throw new Error("RiffDB driver returned an invalid packed result");
    const rowCount = response.row_count as number;
    const columns = response.columns.map((raw) => {
      if (typeof raw !== "object" || raw === null || Array.isArray(raw)) throw new Error("RiffDB driver returned an invalid packed result");
      const column = raw as Record<string, unknown>;
      if (typeof column.data !== "string" || !Array.isArray(column.offsets) || column.offsets.length !== rowCount + 1) throw new Error("RiffDB driver returned an invalid packed result");
      const data = Buffer.from(column.data, "base64");
      if (data.toString("base64") !== column.data) throw new Error("RiffDB driver returned an invalid packed result");
      const offsets = column.offsets.map((offset) => {
        if (!Number.isInteger(offset) || (offset as number) < 0 || (offset as number) > 0xffff_ffff) throw new Error("RiffDB driver returned an invalid packed result");
        return offset as number;
      });
      if (offsets[0] !== 0 || offsets.at(-1) !== data.length || offsets.some((offset, index) => index > 0 && offsets[index - 1]! > offset)) throw new Error("RiffDB driver returned an invalid packed result");
      return { data: new Uint8Array(data), offsets };
    });
    const head = optionalNonnegativeBigInt(response.application_head);
    if (head === undefined) throw new Error("RiffDB driver omitted the query frontier");
    const cursor = optionalBoundedString(response.cursor, 16_384);
    return { packed: { outcome, resultName, entity, fields, rowCount, columns }, applicationHead: head, replayed: false, ...(cursor === undefined ? {} : { cursor }) };
  }
  if (response.type === "compact_query_result") {
    const outcome = boundedPattern(response.outcome, SYMBOL);
    const resultName = boundedPattern(response.result_name, SYMBOL);
    const entity = boundedPattern(response.entity, SYMBOL);
    if (!Array.isArray(response.fields) || response.fields.length < 1
        || response.fields.length > MAX_COLLECTION_ITEMS
        || !Array.isArray(response.rows) || response.rows.length > MAX_RESPONSE_ROWS) {
      throw new Error("RiffDB driver returned an invalid compact result");
    }
    const fields = response.fields.map((field) => boundedPattern(field, SYMBOL));
    if (new Set(fields).size !== fields.length) {
      throw new Error("RiffDB driver returned an invalid compact result");
    }
    const rows = response.rows.map((raw) => {
      if (!Array.isArray(raw) || raw.length !== fields.length) {
        throw new Error("RiffDB driver returned an invalid compact result");
      }
      return raw.map((value) => validateDriverValue(value, 0));
    });
    const head = optionalNonnegativeBigInt(response.application_head);
    if (head === undefined) throw new Error("RiffDB driver omitted the query frontier");
    const cursor = optionalBoundedString(response.cursor, 16_384);
    return {
      compact: { outcome, resultName, entity, fields, rows },
      applicationHead: head,
      replayed: false,
      ...(cursor === undefined ? {} : { cursor }),
    };
  }
  if (response.type !== "result") throw new Error("RiffDB driver returned an invalid result");
  const value = validateDriverValue(response.value, 0, MAX_RESPONSE_ROWS);
  const head = optionalNonnegativeBigInt(response.application_head);
  const cursor = optionalBoundedString(response.cursor, 16_384);
  const disposition = response.disposition;
  if (disposition !== undefined && disposition !== "page"
      && (disposition !== "bounded_progress" || !cursor)) {
    throw new Error("RiffDB driver returned an invalid query page disposition");
  }
  if (typeof response.replayed !== "boolean") throw new Error("RiffDB driver returned an invalid result");
  return {
    value,
    replayed: response.replayed,
    ...(disposition === undefined ? {} : { disposition }),
    ...(head === undefined ? {} : { applicationHead: head }),
    ...(cursor === undefined ? {} : { cursor }),
  };
}

function decodeBatchResult(
  response: DriverResponse,
  expectedTotal: number,
  requestedCheckpoint: number,
): DriverBatchResult {
  if (response.type !== "batch_result" || !Array.isArray(response.items)
      || response.items.length > MAX_COLLECTION_ITEMS) {
    throw new Error("RiffDB driver returned an invalid batch result");
  }
  const checkpoint = boundedInteger(response.checkpoint, 0, MAX_COLLECTION_ITEMS);
  const total = boundedInteger(response.total, 1, MAX_COLLECTION_ITEMS);
  if (total !== expectedTotal || checkpoint < requestedCheckpoint || checkpoint > total
      || response.items.length !== total - requestedCheckpoint) {
    throw new Error("RiffDB driver returned an invalid batch result");
  }
  const seenIndices = new Set<number>();
  const items = response.items.map((raw): DriverBatchItem => {
    const item = exactObject(raw);
    const index = boundedInteger(item.index, requestedCheckpoint, total - 1);
    if (seenIndices.has(index)) {
      throw new Error("RiffDB driver returned an invalid batch item");
    }
    seenIndices.add(index);
    const outcome = exactObject(item.outcome);
    if (outcome.type === "result") {
      if (index === checkpoint) {
        throw new Error("RiffDB driver returned an invalid batch result");
      }
      const value = validateDriverValue(outcome.value, 0);
      const commitSequence = optionalPositiveBigInt(outcome.commit_sequence);
      const outcomeUri = optionalBoundedString(outcome.outcome_uri, 16_384);
      if (typeof outcome.replayed !== "boolean") throw new Error("RiffDB driver returned an invalid batch item");
      return {
        index,
        result: {
          value,
          replayed: outcome.replayed,
          ...(commitSequence === undefined ? {} : { commitSequence }),
          ...(outcomeUri === undefined ? {} : { outcomeUri }),
        },
      };
    }
    if (outcome.type === "error") {
      if (index < checkpoint) {
        throw new Error("RiffDB driver returned an invalid batch result");
      }
      return { index, error: decodeError(outcome) };
    }
    throw new Error("RiffDB driver returned an invalid batch item");
  });
  return { items, checkpoint, total };
}

const AUTHORIZATION_DIAGNOSTIC_CODES: ReadonlySet<string> = new Set([
  "missing_permission",
  "scan_budget_exceeded",
  "tenant_scope_mismatch",
  "partition_scope_mismatch",
  "field_visibility_denied",
  "row_policy_denied",
  "approval_required",
  "delegation_exceeds_authority",
  "inactive_or_stale_capability",
]);

const IDEMPOTENCY_DIAGNOSTIC_CODES: ReadonlySet<string> = new Set([
  "key_held_by_another_capability",
]);

function decodeError(response: DriverResponse): DriverApplicationError {
  const code = boundedPattern(response.code, /^[A-Z0-9-]{1,64}$/);
  const category = boundedPattern(response.category, /^[a-z_]{1,64}$/);
  const message = boundedString(response.message, 4_096);
  const retryability = boundedPattern(response.retryability ?? "not_retryable", /^[a-z_]{1,64}$/);
  const recoveryAction = boundedPattern(response.recovery_action, /^[a-z_]{1,64}$/);
  if (!Array.isArray(response.symbol_path) || response.symbol_path.length > 16) {
    throw new Error("RiffDB driver returned invalid error context");
  }
  const symbolPath = response.symbol_path.map((value) => boundedPattern(value, SYMBOL));
  const authorizationDiagnostic = optionalPattern(response.authorization_diagnostic, SYMBOL);
  if (
    authorizationDiagnostic !== undefined &&
    (code !== "RDB-AUTH-0214" || !AUTHORIZATION_DIAGNOSTIC_CODES.has(authorizationDiagnostic))
  ) {
    throw new Error("RiffDB driver returned invalid error context");
  }
  const idempotencyDiagnostic = optionalPattern(response.idempotency_diagnostic, SYMBOL);
  if (
    idempotencyDiagnostic !== undefined &&
    (code !== "RDB-COMMAND-0101" || !IDEMPOTENCY_DIAGNOSTIC_CODES.has(idempotencyDiagnostic))
  ) {
    throw new Error("RiffDB driver returned invalid error context");
  }
  const resource = response.resource ?? undefined;
  if (resource !== undefined && (code !== "RDB-COMMAND-0102" || resource !== "hidden work ceiling")) {
    throw new Error("RiffDB driver returned invalid error context");
  }
  const operation = optionalPattern(response.operation, SYMBOL);
  const contractLineage = optionalPattern(response.contract_lineage, SYMBOL);
  const contractVersion = optionalPositiveBigInt(response.contract_version);
  if ((contractLineage === undefined) !== (contractVersion === undefined)) {
    throw new Error("RiffDB driver returned invalid error context");
  }
  const traceId = optionalPattern(response.trace_id, REQUEST_ID);
  const incidentId = optionalPattern(response.incident_id, REQUEST_ID);
  if (typeof response.outcome_uncertain !== "boolean") throw new Error("RiffDB driver returned invalid error context");
  return new DriverApplicationError({
    code, category, symbolPath, message, retryability, recoveryAction,
    outcomeUncertain: response.outcome_uncertain,
    ...(authorizationDiagnostic === undefined ? {} : { authorizationDiagnostic }),
    ...(idempotencyDiagnostic === undefined ? {} : { idempotencyDiagnostic }),
    ...(resource === undefined ? {} : { resource }),
    ...(operation === undefined ? {} : { operation }),
    ...(contractLineage === undefined ? {} : { contractLineage }),
    ...(contractVersion === undefined ? {} : { contractVersion }),
    ...(traceId === undefined ? {} : { traceId }),
    ...(incidentId === undefined ? {} : { incidentId }),
  });
}

const ENV_RESOLVED = Symbol("riffdb.envResolved");

function resolveTransportTenant(options: DriverApplicationTransportOptions): string | undefined {
  const allowEnvFallback = !(ENV_RESOLVED in options);
  const envTenant = allowEnvFallback ? process.env.RIFFDB_TENANT : undefined;
  const candidate = options.tenant ?? options.identity?.tenant ?? (envTenant && envTenant.length > 0 ? envTenant : undefined);
  if (candidate === undefined) return undefined;
  if (typeof candidate !== "string" || candidate.length < 1 || candidate.length > 128 || !/^[\x21-\x7e]+$/.test(candidate)) {
    throw new Error("invalid RiffDB tenant identifier");
  }
  return candidate;
}

export function resolveTransportOptionsFromEnv(
  options: DriverConnectFromEnvOptions = {},
): DriverApplicationTransportOptions {
  if (
    options.prefix !== undefined &&
    options.envPrefix !== undefined &&
    options.prefix !== options.envPrefix
  ) {
    throw new Error("conflicting RiffDB environment prefixes");
  }
  const rawPrefix = options.prefix ?? options.envPrefix;
  if (
    rawPrefix !== undefined &&
    (typeof rawPrefix !== "string" ||
      rawPrefix.trim().length === 0 ||
      !/^[A-Za-z_][A-Za-z0-9_]*$/.test(rawPrefix))
  ) {
    throw new Error("invalid RiffDB environment prefix");
  }
  const normalizedPrefix =
    rawPrefix === undefined
      ? "RIFFDB_"
      : rawPrefix.endsWith("_")
        ? rawPrefix
        : `${rawPrefix}_`;
  const candidatePrefixes =
    normalizedPrefix === "RIFFDB_" || normalizedPrefix.endsWith("RIFFDB_")
      ? [normalizedPrefix]
      : [`${normalizedPrefix}RIFFDB_`, normalizedPrefix];
  const envSource = options.env ?? process.env;
  const readEnv = (suffix: string): string | undefined => {
    for (const candidatePrefix of candidatePrefixes) {
      const raw = envSource[`${candidatePrefix}${suffix}`];
      if (raw !== undefined && raw.trim().length > 0) {
        return raw.trim();
      }
    }
    return undefined;
  };
  const socketPath = options.socketPath ?? readEnv("DRIVER_SOCKET") ?? "";
  const base = options.identity ?? {};
  const contractLineage = base.contractLineage ?? readEnv("LINEAGE") ?? "";
  const rawVersion = base.contractVersion ?? readEnv("CONTRACT_VERSION");
  let contractVersion = 0n;
  if (typeof rawVersion === "bigint") {
    contractVersion = rawVersion;
  } else if (typeof rawVersion === "string") {
    if (!/^[1-9][0-9]*$/.test(rawVersion)) {
      throw new Error("invalid RiffDB driver identity");
    }
    contractVersion = BigInt(rawVersion);
  }
  const contractBundleHash = base.contractBundleHash ?? readEnv("BUNDLE_HASH") ?? "";
  const role = options.role ?? base.role ?? readEnv("ROLE") ?? "";
  const database = options.database ?? base.database ?? readEnv("DATABASE");
  const applicationManifestHash = base.applicationManifestHash ?? readEnv("MANIFEST_HASH");
  const operationCatalogHash = base.operationCatalogHash ?? readEnv("CATALOG_HASH");
  const roleDefinitionHash = base.roleDefinitionHash ?? readEnv("ROLE_HASH");
  const remoteIdentityHash = base.remoteIdentityHash ?? readEnv("REMOTE_HASH");
  const tenant = options.tenant ?? base.tenant ?? readEnv("TENANT");
  const identity: DriverApplicationIdentity = {
    contractLineage,
    contractVersion,
    contractBundleHash,
    role,
    ...(database !== undefined && database.length > 0 ? { database } : {}),
    ...(applicationManifestHash !== undefined && applicationManifestHash.length > 0 ? { applicationManifestHash } : {}),
    ...(operationCatalogHash !== undefined && operationCatalogHash.length > 0 ? { operationCatalogHash } : {}),
    ...(roleDefinitionHash !== undefined && roleDefinitionHash.length > 0 ? { roleDefinitionHash } : {}),
    ...(remoteIdentityHash !== undefined && remoteIdentityHash.length > 0 ? { remoteIdentityHash } : {}),
    ...(tenant !== undefined && tenant.length > 0 ? { tenant } : {}),
  };
  const resolved: DriverApplicationTransportOptions = {
    socketPath,
    identity,
    ...(tenant !== undefined && tenant.length > 0 ? { tenant } : {}),
  };
  Object.defineProperty(resolved, ENV_RESOLVED, { value: true, enumerable: false });
  return resolved;
}

function validateTransportOptions(options: DriverApplicationTransportOptions): void {
  if (!options.socketPath.startsWith("/") || options.socketPath.length > 4_096) {
    throw new Error("invalid RiffDB driver socket path");
  }
  const identity = options.identity;
  if (identity === undefined) return;
  for (const value of [
    identity.contractBundleHash,
    identity.applicationManifestHash, identity.operationCatalogHash,
    identity.roleDefinitionHash, identity.remoteIdentityHash,
  ]) {
    if (value !== undefined && value !== "" && !HASH.test(value)) {
      throw new Error("invalid RiffDB driver identity");
    }
  }
  for (const value of [identity.database, identity.contractLineage, identity.role]) {
    if (value !== undefined && value !== "" && !SYMBOL.test(value)) {
      throw new Error("invalid RiffDB driver identity");
    }
  }
  if (identity.contractVersion !== undefined
      && identity.contractVersion !== 0n
      && (identity.contractVersion < 1n || identity.contractVersion > 18_446_744_073_709_551_615n)) {
    throw new Error("invalid RiffDB driver identity");
  }
}

function validateOperation(operation: DriverOperation): void {
  if (!SYMBOL.test(operation.name) || !HASH.test(operation.inputSchemaHash)) {
    throw new Error("invalid generated RiffDB operation");
  }
}

function validateDriverRecord(
  value: Readonly<Record<string, DriverValue>>,
  depth = 0,
  maxListItems = MAX_COLLECTION_ITEMS,
): void {
  if (Object.keys(value).length > MAX_COLLECTION_ITEMS) throw new Error("invalid generated RiffDB input");
  for (const [name, field] of Object.entries(value)) {
    if (!SYMBOL.test(name)) throw new Error("invalid generated RiffDB input");
    validateDriverValue(field, depth, maxListItems);
  }
}

function validateDriverValue(
  value: unknown,
  depth: number,
  maxListItems = MAX_COLLECTION_ITEMS,
): DriverValue {
  if (depth > MAX_VALUE_DEPTH) throw new Error("RiffDB driver value exceeds the depth bound");
  const item = exactObject(value);
  const type = item.type;
  if (type === "null" && Object.keys(item).length === 1) return item as DriverValue;
  if (type === "bool" && typeof item.value === "boolean") return item as unknown as DriverValue;
  if (type === "i64") { BigInt(boundedPattern(item.value, /^-?[0-9]{1,20}$/)); return item as unknown as DriverValue; }
  if (type === "u64") { BigInt(boundedPattern(item.value, /^[0-9]{1,20}$/)); return item as unknown as DriverValue; }
  if (type === "string" && typeof item.value === "string" && Buffer.byteLength(item.value, "utf8") <= 1_048_576) return item as unknown as DriverValue;
  // Byte values use padded Base64 on this bounded JSON protocol. Their
  // canonical decoded size is checked by the generated facade and service;
  // the unchanged frame limit bounds the local representation.
  if (type === "bytes" && typeof item.value === "string" && item.value.length <= MAX_ENCODED_BYTES_VALUE) return item as unknown as DriverValue;
  if (type === "uuid" && typeof item.value === "string" && UUID.test(item.value)) return item as unknown as DriverValue;
  if (type === "enum" && typeof item.value === "string" && SYMBOL.test(item.value)) return item as unknown as DriverValue;
  if (type === "date") { boundedPattern(item.value, /^-?[0-9]{1,11}$/); return item as unknown as DriverValue; }
  if (type === "timestamp") {
    const timestamp = exactObject(item.value);
    boundedPattern(timestamp.seconds, /^-?[0-9]{1,32}$/);
    boundedInteger(timestamp.nanos, 0, 999_999_999);
    return item as unknown as DriverValue;
  }
  if (type === "decimal") { validateDecimal(item.value); return item as unknown as DriverValue; }
  if (type === "money") {
    const money = exactObject(item.value);
    boundedPattern(money.currency, /^[A-Z]{3}$/);
    validateDecimal(money.amount);
    return item as unknown as DriverValue;
  }
  if (type === "vector") {
    const vector = exactObject(item.value);
    if (Object.keys(vector).length !== 1 || !Array.isArray(vector.component_bits) || vector.component_bits.length < 1
        || vector.component_bits.length > MAX_COLLECTION_ITEMS) throw new Error("invalid RiffDB driver vector");
    vector.component_bits.forEach((bits) => boundedInteger(bits, 0, 4_294_967_295));
    return item as unknown as DriverValue;
  }
  if (type === "list" && Array.isArray(item.value) && item.value.length <= maxListItems) {
    item.value.forEach((entry) => validateDriverValue(entry, depth + 1, maxListItems));
    return item as unknown as DriverValue;
  }
  if (type === "record") {
    const record = exactObject(item.value);
    validateDriverRecord(record as Readonly<Record<string, DriverValue>>, depth + 1, maxListItems);
    return item as unknown as DriverValue;
  }
  throw new Error("RiffDB driver returned an invalid value");
}

function validateDecimal(value: unknown): void {
  const decimal = exactObject(value);
  boundedString(decimal.coefficient, 1_366);
  boundedInteger(decimal.scale, 0, 4_294_967_295);
  if (decimal.precision !== undefined && decimal.precision !== null) boundedInteger(decimal.precision, 1, 4_294_967_295);
}

function signedTwosComplement(value: bigint): Uint8Array {
  let bytes = 1;
  while (value < -(1n << BigInt(bytes * 8 - 1)) || value >= (1n << BigInt(bytes * 8 - 1))) bytes += 1;
  let encoded = value < 0n ? (1n << BigInt(bytes * 8)) + value : value;
  const output = new Uint8Array(bytes);
  for (let index = bytes - 1; index >= 0; index -= 1) {
    output[index] = Number(encoded & 0xffn);
    encoded >>= 8n;
  }
  return output;
}

function exactObject(value: unknown): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error("invalid RiffDB driver message");
  return value as Record<string, unknown>;
}

function boundedString(value: unknown, maximum: number): string {
  if (typeof value !== "string" || value.length < 1 || value.length > maximum) throw new Error("invalid RiffDB driver message");
  return value;
}

function boundedPattern(value: unknown, pattern: RegExp): string {
  const text = boundedString(value, 4_096);
  if (!pattern.test(text)) throw new Error("invalid RiffDB driver message");
  return text;
}

function optionalPattern(value: unknown, pattern: RegExp): string | undefined {
  return value === null || value === undefined ? undefined : boundedPattern(value, pattern);
}

function optionalBoundedString(value: unknown, maximum: number): string | undefined {
  return value === null || value === undefined ? undefined : boundedString(value, maximum);
}

function boundedInteger(value: unknown, minimum: number, maximum: number): number {
  if (!Number.isSafeInteger(value) || (value as number) < minimum || (value as number) > maximum) {
    throw new Error("invalid RiffDB driver message");
  }
  return value as number;
}

function optionalPositiveBigInt(value: unknown): bigint | undefined {
  if (value === null || value === undefined) return undefined;
  let parsed: bigint;
  if (typeof value === "number" && Number.isSafeInteger(value) && value > 0) parsed = BigInt(value);
  else if (typeof value === "string" && /^[1-9][0-9]{0,19}$/.test(value)) parsed = BigInt(value);
  else throw new Error("invalid RiffDB driver message");
  if (parsed > MAX_U64) throw new Error("invalid RiffDB driver message");
  return parsed;
}

function optionalNonnegativeBigInt(value: unknown): bigint | undefined {
  if (value === null || value === undefined) return undefined;
  let parsed: bigint;
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) parsed = BigInt(value);
  else if (typeof value === "string" && /^(?:0|[1-9][0-9]{0,19})$/.test(value)) parsed = BigInt(value);
  else throw new Error("invalid RiffDB driver message");
  if (parsed > MAX_U64) throw new Error("invalid RiffDB driver message");
  return parsed;
}

function requiredPositiveBigInt(value: unknown): bigint {
  const parsed = optionalPositiveBigInt(value);
  if (parsed === undefined) throw new Error("invalid RiffDB driver message");
  return parsed;
}
