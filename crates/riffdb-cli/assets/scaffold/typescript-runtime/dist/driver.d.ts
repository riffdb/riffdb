export declare const invokeReactiveNext: unique symbol;
/** Exact alpha driver protocol generation. */
export declare const DRIVER_PROTOCOL_VERSION: 4;
/** Exact tagged value registry compiled into `riffdb-driverd`. */
export declare const DRIVER_VALUE_REGISTRY_HASH: "8e1681ddf5e6a82e7fa646f9737128ad7e36f54f8b5846ac6e33e732125407e5";
/** Exact structured-error registry compiled into `riffdb-driverd`. */
export declare const DRIVER_ERROR_REGISTRY_HASH: "b94d685ecbc18f2369a2bfa1a53139d06100699c4ee41b31c86d6a7e17039850";
export type DriverValue = {
    readonly type: "null";
} | {
    readonly type: "bool";
    readonly value: boolean;
} | {
    readonly type: "i64" | "u64" | "string" | "uuid" | "enum" | "bytes" | "date";
    readonly value: string;
} | {
    readonly type: "timestamp";
    readonly value: DriverTimestamp;
} | {
    readonly type: "decimal";
    readonly value: DriverDecimal;
} | {
    readonly type: "money";
    readonly value: DriverMoney;
} | {
    readonly type: "vector";
    readonly value: DriverVector;
} | {
    readonly type: "list";
    readonly value: ReadonlyArray<DriverValue>;
} | {
    readonly type: "record";
    readonly value: Readonly<Record<string, DriverValue>>;
};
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
export declare function exactDecimal(value: string, precision: number, scale: number): ExactDecimalValue;
export declare function exactMoney<const Currency extends string>(currency: Currency, value: string): ExactMoneyValue<Currency>;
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
/** Checked public error returned by the Rust driver host. */
export declare class DriverApplicationError extends Error {
    readonly details: DriverErrorDetails;
    readonly name = "DriverApplicationError";
    static [Symbol.hasInstance](value: unknown): value is DriverApplicationError;
    constructor(details: DriverErrorDetails);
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
declare const CREATE_NATIVE_TRANSPORT: unique symbol;
export declare function getNativeBackend(transport: DriverApplicationTransport): NativeDriverBackend | undefined;
export declare function createNativeDriverTransport(backend: NativeDriverBackend): DriverApplicationTransport;
export declare function decodeDriverResponseJson(raw: string): DriverResult;
export declare function decodeDriverBatchResponseJson(raw: string, expectedTotal: number, requestedCheckpoint: number): DriverBatchResult;
export declare function encodeDriverJsonBody(value: unknown): string;
export declare function validateDriverRecordInput(value: Readonly<Record<string, DriverValue>>): void;
export declare function makeOutcomeUnknownError(operation: string): DriverApplicationError;
/**
 * One retained, bounded local session to `riffdb-driverd` or an in-process Rust N-API backend.
 */
export declare class DriverApplicationTransport {
    #private;
    private constructor();
    static [CREATE_NATIVE_TRANSPORT](backend: NativeDriverBackend): DriverApplicationTransport;
    /** Returns the bound tenant identifier when this session is tenant-scoped. */
    get tenant(): string | undefined;
    /** Returns the resolved application identity verified during driver handshake. */
    get identity(): ResolvedDriverApplicationIdentity;
    static connect(options: DriverApplicationTransportOptions): Promise<DriverApplicationTransport>;
    static connectFromEnv(options?: DriverConnectFromEnvOptions): Promise<DriverApplicationTransport>;
    invoke(operation: DriverOperation, input: Readonly<Record<string, DriverValue>>, options?: DriverInvokeOptions): Promise<DriverResult>;
    [invokeReactiveNext](operation: DriverOperation, input: Readonly<Record<string, DriverValue>>, options: DriverInvokeOptions): Promise<DriverResult>;
    batch(operation: DriverOperation, items: ReadonlyArray<Readonly<Record<string, DriverValue>>>, concurrency: number, checkpoint: number, options?: DriverInvokeOptions): Promise<DriverBatchResult>;
    /** Stops new work, sends a clean local EOF, and rejects unfinished waits. */
    shutdown(): Promise<void>;
}
export declare function resolveTransportOptionsFromEnv(options?: DriverConnectFromEnvOptions): DriverApplicationTransportOptions;
export {};
