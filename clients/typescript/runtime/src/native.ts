import { existsSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import {
  DriverApplicationError,
  createNativeDriverTransport,
  decodeDriverBatchResponseJson,
  decodeDriverResponseJson,
  encodeDriverJsonBody,
  makeOutcomeUnknownError,
  validateDriverRecordInput,
  type DriverApplicationIdentity,
  type DriverApplicationTransport,
  type DriverBatchResult,
  type DriverConnectFromEnvOptions,
  type DriverResult,
  type DriverValue,
  type NativeDriverBackend,
  type ResolvedDriverApplicationIdentity,
} from "./driver.js";

const PLATFORM_PACKAGES: Readonly<Record<string, string>> = {
  "darwin-arm64": "@riffdb/client-darwin-arm64",
  "linux-arm64": "@riffdb/client-linux-arm64",
  "linux-x64": "@riffdb/client-linux-x64",
};

const DEFAULT_DEADLINE_MILLIS = 30_000;
const INSPECT_CUSTOM = Symbol.for("nodejs.util.inspect.custom");
const UNWRAP_NATIVE_CREDENTIAL = Symbol("riffdb.unwrapNativeCredential");

interface NativeBearerCredentialBinding {
  hasSamePresentation(other: NativeBearerCredentialBinding): boolean;
  toString(): string;
  toJSON(): string;
}

interface NativeBearerCredentialConstructor {
  new (token: string): NativeBearerCredentialBinding;
  fromProtectedFile(path: string): NativeBearerCredentialBinding;
}

interface NativeTransportBinding {
  readonly tenant: string | null;
  readonly database: string | null;
  readonly role: string | null;
  verifyIdentity(constraintsJson: string): Promise<string>;
  beginRequest(requestId: string, operation?: string | null): string | null;
  abandonRequest(requestId: string): void;
  executeCommand(requestJson: string): Promise<string>;
  executeCommandBatch(requestJson: string): Promise<string>;
  executeNamedQuery(requestJson: string): Promise<string>;
  executeVectorInspection(requestJson: string): Promise<string>;
  executeReactive(requestJson: string): Promise<string>;
  cancelRequest(requestId: string): boolean;
  close(): void;
}

interface NativeTransportConstructor {
  connect(configJson: string, credential?: NativeBearerCredentialBinding | null): Promise<NativeTransportBinding>;
}

interface NativeAddon {
  readonly NativeBearerCredential: NativeBearerCredentialConstructor;
  readonly NativeTransport: NativeTransportConstructor;
}

let cachedAddon: NativeAddon | undefined;

function loadAddonFromPath(addonPath: string): NativeAddon {
  const mod: { exports: unknown } = { exports: {} };
  process.dlopen(mod, addonPath);
  const exportsObj = mod.exports as Partial<NativeAddon> | null;
  if (
    exportsObj === null ||
    typeof exportsObj !== "object" ||
    typeof exportsObj.NativeBearerCredential !== "function" ||
    typeof exportsObj.NativeTransport !== "function"
  ) {
    throw new Error("RiffDB native addon does not expose expected N-API bindings");
  }
  return exportsObj as NativeAddon;
}

function loadNativeAddon(): NativeAddon {
  if (cachedAddon !== undefined) return cachedAddon;

  const overridePath = process.env.RIFFDB_NATIVE_ADDON_PATH?.trim();
  if (overridePath !== undefined && overridePath.length > 0) {
    if (!existsSync(overridePath)) {
      throw new Error(`RiffDB native addon path does not exist: ${overridePath}`);
    }
    cachedAddon = loadAddonFromPath(overridePath);
    return cachedAddon;
  }

  const key = `${process.platform}-${process.arch}`;
  const packageName = PLATFORM_PACKAGES[key];
  const require = createRequire(import.meta.url);
  if (packageName !== undefined) {
    for (const candidate of [`${packageName}/riffdb.node`, packageName]) {
      try {
        const resolved = require.resolve(candidate);
        cachedAddon = loadAddonFromPath(resolved);
        return cachedAddon;
      } catch {
        // Fall through to workspace dev artifact lookup.
      }
    }
  }

  const moduleDir = dirname(fileURLToPath(import.meta.url));
  const libFile = process.platform === "darwin"
    ? "libriffdb_client_node_native.dylib"
    : "libriffdb_client_node_native.so";
  for (const relative of [
    `../../../../target/release/${libFile}`,
    `../../../../target/debug/${libFile}`,
  ]) {
    const candidate = resolve(moduleDir, relative);
    if (existsSync(candidate)) {
      cachedAddon = loadAddonFromPath(candidate);
      return cachedAddon;
    }
  }

  const hint = packageName === undefined
    ? `unsupported platform ${key}`
    : `install ${packageName} or configure RIFFDB_DRIVER_SOCKET for riffdb-driverd`;
  throw new Error(`RiffDB in-process native addon is unavailable (${hint})`);
}

const INTERNAL_CREDENTIAL_WRAP = Symbol("riffdb.internalCredentialWrap");

/**
 * Opaque, Rust-held bearer credential handle for direct in-process connections (ADR-0454).
 *
 * Never exposes credential material through `toString()`, `toJSON()`, or `util.inspect()`.
 */
export class BearerCredential {
  readonly #native: NativeBearerCredentialBinding;

  public constructor(token: string) {
    if (
      typeof token === "object" &&
      token !== null &&
      INTERNAL_CREDENTIAL_WRAP in (token as Record<PropertyKey, unknown>)
    ) {
      this.#native = (token as unknown as Record<typeof INTERNAL_CREDENTIAL_WRAP, NativeBearerCredentialBinding>)[
        INTERNAL_CREDENTIAL_WRAP
      ];
      return;
    }
    if (typeof token !== "string" || token.length === 0) {
      throw new Error("invalid RiffDB bearer credential");
    }
    const addon = loadNativeAddon();
    this.#native = new addon.NativeBearerCredential(token);
  }

  public static fromProtectedFile(path: string): BearerCredential {
    if (typeof path !== "string" || path.length === 0) {
      throw new Error("invalid RiffDB bearer credential file path");
    }
    const addon = loadNativeAddon();
    const wrapped = { [INTERNAL_CREDENTIAL_WRAP]: addon.NativeBearerCredential.fromProtectedFile(path) };
    return new BearerCredential(wrapped as unknown as string);
  }

  public [UNWRAP_NATIVE_CREDENTIAL](): NativeBearerCredentialBinding {
    return this.#native;
  }

  public hasSamePresentation(other: BearerCredential): boolean {
    return this[UNWRAP_NATIVE_CREDENTIAL]().hasSamePresentation(other[UNWRAP_NATIVE_CREDENTIAL]());
  }

  public toString(): string {
    return "BearerCredential([REDACTED])";
  }

  public toJSON(): string {
    return "BearerCredential([REDACTED])";
  }

  public [INSPECT_CUSTOM](): string {
    return "BearerCredential([REDACTED])";
  }
}

export interface DriverDirectConnectOptions {
  readonly endpoint: string;
  readonly credential?: BearerCredential;
  readonly credentialFile?: string;
  readonly tlsTrustRoot?: string;
  readonly tlsServerName?: string;
  readonly database?: string;
  readonly role?: string;
  readonly tenant?: string;
  readonly traceParent?: string;
  readonly poolConnections?: number;
  readonly streamsPerConnection?: number;
  readonly identity?: Partial<DriverApplicationIdentity>;
}

let nextNativeSession = 0;

class NativeDriverSession implements NativeDriverBackend {
  readonly #binding: NativeTransportBinding;
  readonly #identity: ResolvedDriverApplicationIdentity;
  readonly #tenant: string | undefined;
  readonly #requestPrefix: string;
  #nextRequest = 1;
  #closed = false;

  public constructor(
    binding: NativeTransportBinding,
    identity: ResolvedDriverApplicationIdentity,
    tenant: string | undefined,
  ) {
    this.#binding = binding;
    this.#identity = identity;
    this.#tenant = tenant;
    nextNativeSession = nextNativeSession === Number.MAX_SAFE_INTEGER ? 1 : nextNativeSession + 1;
    this.#requestPrefix = `ts.native.${process.pid}.${nextNativeSession}`;
  }

  public get tenant(): string | undefined {
    return this.#tenant;
  }

  public get identity(): ResolvedDriverApplicationIdentity {
    return this.#identity;
  }

  #nextRequestId(kind: string): string {
    const id = `${this.#requestPrefix}.${kind}.${this.#nextRequest}`;
    this.#nextRequest = this.#nextRequest === Number.MAX_SAFE_INTEGER ? 1 : this.#nextRequest + 1;
    return id;
  }

  async #dispatch(
    requestId: string,
    operation: string,
    isCommand: boolean,
    signal: AbortSignal | undefined,
    invoke: () => Promise<string>,
  ): Promise<string> {
    if (this.#closed) {
      throw new Error("RiffDB driver session closed");
    }
    if (signal?.aborted === true) {
      throw new Error("RiffDB driver request was cancelled before submission");
    }
    // Synchronously reserve the in-flight cancellation slot in Rust and register
    // the abort listener before yielding a microtask so same-tick
    // `const p = call({ signal }); controller.abort();` cancels before dispatch
    // and in-flight aborts can never race ahead of Rust registration.
    const refusal = this.#binding.beginRequest(requestId, operation);
    if (refusal !== null) {
      decodeDriverResponseJson(refusal);
      throw new Error("RiffDB native transport refused request");
    }
    let aborted = false;
    const onAbort = (): void => {
      aborted = true;
      this.#binding.cancelRequest(requestId);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    if (signal !== undefined) {
      await Promise.resolve();
      if (aborted || signal.aborted || this.#closed) {
        signal.removeEventListener("abort", onAbort);
        this.#binding.abandonRequest(requestId);
        if (this.#closed) {
          throw new Error("RiffDB driver session closed");
        }
        throw new Error("RiffDB driver request was cancelled before submission");
      }
    }
    let pending: Promise<string>;
    try {
      pending = invoke();
    } catch (error) {
      signal?.removeEventListener("abort", onAbort);
      this.#binding.abandonRequest(requestId);
      throw error;
    }
    try {
      return await pending;
    } catch (error) {
      if (aborted && isCommand && !(error instanceof DriverApplicationError)) {
        throw makeOutcomeUnknownError(operation);
      }
      throw error;
    } finally {
      signal?.removeEventListener("abort", onAbort);
      this.#binding.abandonRequest(requestId);
    }
  }

  public async executeCommand(request: {
    readonly contractLineage: string;
    readonly contractVersion: bigint;
    readonly commandName: string;
    readonly planHash: string;
    readonly input: Readonly<Record<string, DriverValue>>;
    readonly byIdentity?: boolean;
    readonly maximumAttempts: number;
    readonly deadlineMillis?: number;
    readonly signal?: AbortSignal;
  }): Promise<DriverResult> {
    validateDriverRecordInput(request.input);
    const requestId = this.#nextRequestId("cmd");
    const payload = encodeDriverJsonBody({
      request_id: requestId,
      contract_lineage: request.contractLineage,
      contract_version: request.contractVersion,
      command_name: request.commandName,
      plan_hash: request.planHash,
      input: request.input,
      by_identity: request.byIdentity === true,
      maximum_attempts: request.maximumAttempts,
      deadline_millis: request.deadlineMillis ?? DEFAULT_DEADLINE_MILLIS,
    });
    const raw = await this.#dispatch(
      requestId,
      request.commandName,
      true,
      request.signal,
      () => this.#binding.executeCommand(payload),
    );
    return decodeDriverResponseJson(raw);
  }

  public async executeCommandBatch(request: {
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
  }): Promise<DriverBatchResult> {
    for (const item of request.items) validateDriverRecordInput(item);
    const requestId = this.#nextRequestId("batch");
    const payload = encodeDriverJsonBody({
      request_id: requestId,
      contract_lineage: request.contractLineage,
      contract_version: request.contractVersion,
      command_name: request.commandName,
      plan_hash: request.planHash,
      items: request.items,
      concurrency: request.concurrency,
      checkpoint: request.checkpoint,
      maximum_attempts: request.maximumAttempts,
      deadline_millis: request.deadlineMillis ?? DEFAULT_DEADLINE_MILLIS,
    });
    const raw = await this.#dispatch(
      requestId,
      request.commandName,
      true,
      request.signal,
      () => this.#binding.executeCommandBatch(payload),
    );
    return decodeDriverBatchResponseJson(raw, request.items.length, request.checkpoint);
  }

  public async executeNamedQuery(request: {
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
  }): Promise<DriverResult> {
    validateDriverRecordInput(request.parameters);
    const requestId = this.#nextRequestId("query");
    const payload = encodeDriverJsonBody({
      request_id: requestId,
      contract_lineage: request.contractLineage,
      contract_version: request.contractVersion,
      contract_bundle_hash: request.contractBundleHash,
      module_hash: request.moduleHash,
      query_name: request.queryName,
      plan_hash: request.planHash,
      parameters: request.parameters,
      cursor: request.cursor ?? null,
      read_after_commit: request.readAfterCommit ?? null,
      query_consistency: request.queryConsistency === "admissionHead" ? "admission_head" : null,
      maximum_attempts: request.maximumAttempts,
      deadline_millis: request.deadlineMillis ?? DEFAULT_DEADLINE_MILLIS,
      accept_compact_result: request.acceptCompactResult ?? false,
      accept_packed_result: request.acceptPackedResult ?? false,
    });
    const raw = await this.#dispatch(
      requestId,
      request.queryName,
      false,
      request.signal,
      () => this.#binding.executeNamedQuery(payload),
    );
    return decodeDriverResponseJson(raw);
  }

  public async executeVectorInspection(request: {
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
  }): Promise<DriverResult> {
    const requestId = this.#nextRequestId("vector");
    const payload = encodeDriverJsonBody({
      request_id: requestId,
      contract_lineage: request.contractLineage,
      contract_version: request.contractVersion,
      contract_bundle_hash: request.contractBundleHash,
      entity_name: request.entityName,
      field_name: request.fieldName,
      kind: request.kind,
      partition: request.partition,
      limit: request.limit,
      cursor: request.cursor ?? null,
      deadline_millis: request.deadlineMillis ?? DEFAULT_DEADLINE_MILLIS,
    });
    const raw = await this.#dispatch(
      requestId,
      `${request.entityName}.${request.fieldName}.${request.kind}`,
      false,
      request.signal,
      () => this.#binding.executeVectorInspection(payload),
    );
    return decodeDriverResponseJson(raw);
  }

  public async executeReactive(request: {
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
  }): Promise<DriverResult> {
    validateDriverRecordInput(request.input);
    const requestId = this.#nextRequestId("reactive");
    const payload = encodeDriverJsonBody({
      request_id: requestId,
      action: request.action,
      reactive_module_hash: request.reactiveModuleHash,
      operation_name: request.operationName,
      consumer_name: request.consumerName ?? null,
      input: request.input,
      cursor: request.cursor ?? null,
      deadline_millis: request.deadlineMillis ?? DEFAULT_DEADLINE_MILLIS,
      contract_version: request.contractVersion ?? null,
      reaction_name: request.reactionName ?? null,
      reaction_command_name: request.reactionCommandName ?? null,
      reaction_command_id: request.reactionCommandId ?? null,
      causation_token: request.causationToken ?? null,
    });
    const raw = await this.#dispatch(
      requestId,
      `${request.operationName}.${request.action}`,
      request.action === "subscription_react",
      request.signal,
      () => this.#binding.executeReactive(payload),
    );
    return decodeDriverResponseJson(raw);
  }

  public async shutdown(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    this.#binding.close();
  }
}

function expectHandshakeStringField(
  fields: Readonly<Record<string, DriverValue>>,
  name: string,
): string {
  const field = fields[name];
  if (field === undefined || field.type !== "string" || field.value.length === 0) {
    throw new Error(`RiffDB native handshake omitted ${name}`);
  }
  return field.value;
}

function expectHandshakePositiveBigIntField(
  fields: Readonly<Record<string, DriverValue>>,
  name: string,
): bigint {
  const field = fields[name];
  if (field === undefined || field.type !== "u64" || !/^[1-9][0-9]*$/.test(field.value)) {
    throw new Error(`RiffDB native handshake omitted ${name}`);
  }
  return BigInt(field.value);
}

function identityConflictError(field: string): DriverApplicationError {
  return new DriverApplicationError({
    code: "RDB-DRIVER-0002",
    category: "identity",
    symbolPath: [],
    message: `conflicting RiffDB driver identity option for ${field}`,
    retryability: "not_retryable",
    recoveryAction: "regenerate_bindings",
    outcomeUncertain: false,
  });
}

export async function connectDirectNativeTransport(
  options: DriverDirectConnectOptions,
): Promise<DriverApplicationTransport> {
  if (typeof options.endpoint !== "string" || options.endpoint.trim().length === 0) {
    throw new Error("RiffDB direct connection requires a non-empty endpoint");
  }
  const addon = loadNativeAddon();
  const baseIdentity = options.identity ?? {};
  if (
    options.database !== undefined &&
    baseIdentity.database !== undefined &&
    options.database !== baseIdentity.database
  ) {
    throw identityConflictError("database");
  }
  if (
    options.role !== undefined &&
    baseIdentity.role !== undefined &&
    options.role !== baseIdentity.role
  ) {
    throw identityConflictError("role");
  }
  if (
    options.tenant !== undefined &&
    baseIdentity.tenant !== undefined &&
    options.tenant !== baseIdentity.tenant
  ) {
    throw identityConflictError("tenant");
  }
  const database = options.database ?? baseIdentity.database;
  const role = options.role ?? baseIdentity.role;
  const tenant = options.tenant ?? baseIdentity.tenant;
  const configJson = encodeDriverJsonBody({
    endpoint: options.endpoint.trim(),
    credential_file: options.credentialFile ?? null,
    tls_trust_root: options.tlsTrustRoot ?? null,
    tls_server_name: options.tlsServerName ?? null,
    database: database ?? null,
    tenant: tenant ?? null,
    trace_parent: options.traceParent ?? null,
    pool_connections: options.poolConnections ?? null,
    streams_per_connection: options.streamsPerConnection ?? null,
  });
  const nativeCred = options.credential === undefined
    ? null
    : options.credential[UNWRAP_NATIVE_CREDENTIAL]();
  const binding = await addon.NativeTransport.connect(configJson, nativeCred);
  let verifiedRecord: Readonly<Record<string, DriverValue>>;
  try {
    const constraintsJson = encodeDriverJsonBody({
      database: database ?? null,
      role: role ?? null,
      contract_lineage: baseIdentity.contractLineage ?? null,
      contract_version: baseIdentity.contractVersion ?? null,
      contract_bundle_hash: baseIdentity.contractBundleHash ?? null,
      application_manifest_hash: baseIdentity.applicationManifestHash ?? null,
      operation_catalog_hash: baseIdentity.operationCatalogHash ?? null,
      role_definition_hash: baseIdentity.roleDefinitionHash ?? null,
      remote_identity_hash: baseIdentity.remoteIdentityHash ?? null,
    });
    const raw = await binding.verifyIdentity(constraintsJson);
    const decoded = decodeDriverResponseJson(raw);
    if (decoded.value === undefined || decoded.value.type !== "record") {
      throw new Error("RiffDB native handshake returned an invalid identity payload");
    }
    verifiedRecord = decoded.value.value;
  } catch (error) {
    binding.close();
    throw error;
  }
  const resolvedTenant = binding.tenant ?? undefined;
  const resolvedIdentity: ResolvedDriverApplicationIdentity = {
    applicationManifestHash: "",
    operationCatalogHash: "",
    contractLineage: expectHandshakeStringField(verifiedRecord, "contract_lineage"),
    contractVersion: expectHandshakePositiveBigIntField(verifiedRecord, "contract_version"),
    contractBundleHash: expectHandshakeStringField(verifiedRecord, "contract_bundle_hash"),
    database: expectHandshakeStringField(verifiedRecord, "database"),
    role: "",
    roleDefinitionHash: "",
    remoteIdentityHash: expectHandshakeStringField(verifiedRecord, "remote_identity_hash"),
    ...(resolvedTenant === undefined ? {} : { tenant: resolvedTenant }),
  };
  return createNativeDriverTransport(new NativeDriverSession(binding, resolvedIdentity, resolvedTenant));
}

export function resolveDirectOptionsFromEnv(
  options: DriverConnectFromEnvOptions = {},
): DriverDirectConnectOptions | undefined {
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

  // Explicit socket path or RIFFDB_DRIVER_SOCKET always selects riffdb-driverd.
  const socketPath = options.socketPath ?? readEnv("DRIVER_SOCKET");
  if (socketPath !== undefined && socketPath.length > 0) {
    return undefined;
  }
  const endpoint = options.endpoint ?? readEnv("ENDPOINT");
  if (endpoint === undefined || endpoint.length === 0) {
    return undefined;
  }

  const credentialFile = options.credentialFile ?? readEnv("CREDENTIAL_FILE");
  const rawCredential = credentialFile === undefined ? readEnv("CREDENTIAL") : undefined;
  const credential = rawCredential !== undefined ? new BearerCredential(rawCredential) : undefined;
  const tlsTrustRoot =
    options.tlsTrustRoot ??
    readEnv("TLS_TRUST_ROOT") ??
    readEnv("TRUST_ROOT_FILE") ??
    readEnv("CA_CERT_FILE");
  const tlsServerName =
    options.tlsServerName ??
    readEnv("TLS_SERVER_NAME") ??
    readEnv("SERVER_NAME");
  const base = options.identity ?? {};
  const database = options.database ?? base.database ?? readEnv("DATABASE");
  const role = options.role ?? base.role ?? readEnv("ROLE");
  const tenant = options.tenant ?? base.tenant ?? readEnv("TENANT");
  const contractLineage = base.contractLineage ?? readEnv("LINEAGE");
  const rawVersion = base.contractVersion ?? readEnv("CONTRACT_VERSION");
  let contractVersion: bigint | undefined;
  if (typeof rawVersion === "bigint") {
    contractVersion = rawVersion;
  } else if (typeof rawVersion === "string") {
    if (!/^[1-9][0-9]*$/.test(rawVersion)) {
      throw new Error("invalid RiffDB driver identity");
    }
    contractVersion = BigInt(rawVersion);
  }
  const contractBundleHash = base.contractBundleHash ?? readEnv("BUNDLE_HASH");
  const applicationManifestHash = base.applicationManifestHash ?? readEnv("MANIFEST_HASH");
  const operationCatalogHash = base.operationCatalogHash ?? readEnv("CATALOG_HASH");
  const roleDefinitionHash = base.roleDefinitionHash ?? readEnv("ROLE_HASH");
  const remoteIdentityHash = base.remoteIdentityHash ?? readEnv("REMOTE_HASH");
  const identity: Partial<DriverApplicationIdentity> = {
    ...base,
    ...(applicationManifestHash === undefined ? {} : { applicationManifestHash }),
    ...(operationCatalogHash === undefined ? {} : { operationCatalogHash }),
    ...(contractLineage === undefined ? {} : { contractLineage }),
    ...(contractVersion === undefined ? {} : { contractVersion }),
    ...(contractBundleHash === undefined ? {} : { contractBundleHash }),
    ...(database === undefined ? {} : { database }),
    ...(role === undefined ? {} : { role }),
    ...(roleDefinitionHash === undefined ? {} : { roleDefinitionHash }),
    ...(remoteIdentityHash === undefined ? {} : { remoteIdentityHash }),
    ...(tenant === undefined ? {} : { tenant }),
  };

  return {
    endpoint,
    ...(credential === undefined ? {} : { credential }),
    ...(credentialFile === undefined ? {} : { credentialFile }),
    ...(tlsTrustRoot === undefined ? {} : { tlsTrustRoot }),
    ...(tlsServerName === undefined ? {} : { tlsServerName }),
    ...(database === undefined ? {} : { database }),
    ...(role === undefined ? {} : { role }),
    ...(tenant === undefined ? {} : { tenant }),
    ...(options.poolConnections === undefined ? {} : { poolConnections: options.poolConnections }),
    ...(options.streamsPerConnection === undefined ? {} : { streamsPerConnection: options.streamsPerConnection }),
    identity,
  };
}
