import { DriverApplicationTransport, DriverApplicationError, type DriverApplicationTransportOptions, type DriverBatchResult, type DriverConnectFromEnvOptions, type DriverCompactQueryResult, type DriverInvokeOptions, type DriverPackedQueryResult, type DriverOperation, type DriverResult, type DriverValue, type ResolvedDriverApplicationIdentity } from "./driver.js";
import { type DriverDirectConnectOptions } from "./native.js";
export type ApplicationValueSchema = {
    readonly kind: "bool" | "i64" | "u64" | "string" | "uuid" | "bytes" | "date" | "timestamp" | "cursor";
    readonly maximumBytes?: number;
} | {
    readonly kind: "limit";
    readonly maximum?: number;
} | {
    readonly kind: "vector";
    readonly dimension: number;
} | {
    readonly kind: "decimal";
    readonly precision?: number;
    readonly scale?: number;
} | {
    readonly kind: "money";
    readonly precision?: number;
    readonly scale?: number;
    readonly currency?: string;
} | {
    readonly kind: "enum";
    readonly typeId?: number;
    readonly variants?: Readonly<Record<string, number>>;
} | {
    readonly kind: "optional";
    readonly value: ApplicationValueSchema;
} | {
    readonly kind: "patch";
    readonly value: ApplicationValueSchema;
} | {
    readonly kind: "list";
    readonly value: ApplicationValueSchema;
    readonly minimum?: number;
    readonly maximum?: number;
    readonly unique?: boolean;
    readonly aggregateCanonicalElementBytes?: number;
} | {
    readonly kind: "record";
    readonly fields: ReadonlyArray<{
        readonly name: string;
        readonly schema: ApplicationValueSchema;
        readonly wireId?: number;
        readonly defaulted?: boolean;
    }>;
};
/** Closed three-state patch input for nullable command fields (ADR-0453). */
export type Patch<T> = {
    readonly op: "keep";
} | {
    readonly op: "clear";
} | {
    readonly op: "set";
    readonly value: T;
};
export declare function patchKeep<T = never>(): Patch<T>;
export declare function patchClear<T = never>(): Patch<T>;
export declare function patchSet<T>(value: T): Patch<T>;
/**
 * Maps an HTTP/JSON merge-patch nullable input into a closed three-state `Patch<T>` (ADR-0455):
 * `undefined` preserves the stored field (`keep`), `null` clears it (`clear`),
 * and any present value replaces it (`set`).
 */
export declare function patchFromNullableInput<T>(value: T | null | undefined): Patch<T>;
export type InputBudgetCause = "collection_count" | "individual_value_bytes" | "aggregate_canonical_element_bytes";
export interface InputBudgetPath {
    readonly collection: string;
    readonly index?: number;
    readonly leaf?: string;
}
export declare class InputBudgetError extends Error {
    readonly cause: InputBudgetCause;
    readonly path: InputBudgetPath;
    constructor(cause: InputBudgetCause, path: InputBudgetPath);
}
/** One exact fixed-point value accepted by generated decimal fields. */
export interface ExactDecimalValue {
    readonly coefficientTwosComplement: Uint8Array;
    readonly scale: number;
    readonly precision: number;
    toString?(): string;
    toJSON?(): string;
}
/** One exact currency value accepted by generated `money<CURRENCY>` fields. */
export interface ExactMoneyValue<Currency extends string = string> {
    readonly currency: Currency;
    readonly amount: ExactDecimalValue;
    toString?(): string;
    toJSON?(): {
        readonly currency: Currency;
        readonly amount: string;
    };
}
/** One exact UTC timestamp returned by generated query and command fields. */
export interface TimestampValue {
    readonly seconds: bigint;
    readonly nanos: number;
    toISOString(): string;
    toDate(): Date;
    toJSON(): string;
    toString(): string;
}
export type TimestampInput = TimestampValue | {
    readonly seconds: bigint | number | string;
    readonly nanos?: number;
} | Date | string;
export type IntegerInput = bigint | number | string;
export declare class RiffTimestamp implements TimestampValue {
    readonly seconds: bigint;
    readonly nanos: number;
    constructor(seconds: bigint, nanos?: number);
    static from(value: TimestampInput): TimestampValue;
    static now(): TimestampValue;
    toISOString(): string;
    toDate(): Date;
    toJSON(): string;
    toString(): string;
}
export declare function createTimestampValue(seconds: bigint, nanos: number): TimestampValue;
export declare function formatTimestampIso(seconds: bigint, nanos: number): string;
export declare function formatExactDecimal(value: {
    readonly coefficientTwosComplement: Uint8Array;
    readonly scale: number;
}): string;
export declare function toJsonValue(value: unknown, key?: string): unknown;
export declare function attachRecordToJson<T extends object>(record: T): T;
/**
 * Constructs an exact fixed-point value from decimal text without using a
 * JavaScript floating-point number.
 */
export declare function exactDecimal(value: string, precision: number, scale: number): ExactDecimalValue;
/** Constructs the exact precision-38, scale-2 value used by `money<CURRENCY>`. */
export declare function exactMoney<const Currency extends string>(currency: Currency, value: string): ExactMoneyValue<Currency>;
export type QueryConsistency = "admissionHead";
export interface QueryOptions {
    readonly cursor?: string;
    readonly readAfterCommit?: bigint;
    readonly consistency?: QueryConsistency;
    readonly maximumAttempts?: number;
    readonly signal?: AbortSignal;
}
interface NamedQueryRequest<P, R> {
    readonly driverOperation?: DriverOperation;
    readonly contractLineage: string;
    readonly contractVersion: number;
    readonly contractBundleHash: string;
    readonly moduleHash: string;
    readonly queryName: string;
    readonly planHash: string;
    readonly parameters: P;
    readonly parameterSchema: ApplicationValueSchema;
    readonly resultSchemas: Readonly<Record<string, ApplicationValueSchema>>;
    readonly compactDecoder?: (value: DriverCompactQueryResult) => R;
    readonly packedDecoder?: (value: DriverPackedQueryResult) => R;
    readonly decodeError: (value: unknown) => Error;
    readonly resultType?: R;
}
interface CommandRequest<I, R> {
    readonly driverOperation?: DriverOperation;
    readonly contractLineage: string;
    readonly contractVersion: number;
    readonly commandName: string;
    readonly planHash: string;
    readonly input: I;
    readonly idempotencyKey: string;
    readonly inputSchema: ApplicationValueSchema;
    readonly outcomeSchemas: Readonly<Record<string, ApplicationValueSchema>>;
    readonly decodeError: (value: unknown) => Error;
    /**
     * A saga get, await, cancel, or resume: it carries no contract version and
     * answers with the instance's own identity, so its result is not checked
     * against the facade's (ADR-0409 Amendment 1).
     */
    readonly byIdentity?: true;
    readonly outcomeType?: R;
}
interface VectorInspectionRequest<P, R> {
    readonly driverOperation?: DriverOperation;
    readonly contractLineage: string;
    readonly contractVersion: number;
    readonly contractBundleHash: string;
    readonly entity: string;
    readonly field: string;
    readonly inspectionKind: "staleness" | "model_versions";
    readonly partition: P;
    readonly partitionSchema: ApplicationValueSchema;
    readonly limit: number;
    readonly resultType?: R;
}
interface VectorInspectionOptions {
    readonly cursor?: string;
}
interface TypedVectorInspectionResult<T> {
    readonly value: T;
    readonly applicationHead?: bigint;
    readonly nextCursor?: string;
}
export interface QueryResponseIdentity {
    readonly contractLineage: string;
    readonly contractVersion: number;
    readonly contractBundleHash: string;
    readonly moduleHash: string;
    readonly queryName: string;
    readonly planHash: string;
}
export interface TypedQueryResult<T> {
    readonly identity: QueryResponseIdentity;
    readonly value: T;
    readonly applicationHead: bigint;
    readonly nextCursor?: string;
    readonly disposition: "page" | "bounded_progress";
}
export interface TypedCommandResult<T> {
    readonly outcome: T;
    readonly commitSequence?: bigint;
    readonly contractVersion: number;
    readonly planHash: string;
    readonly replayed: boolean;
    readonly outcomeUri?: string;
}
export interface CliApplicationTransportOptions {
    readonly riffdbPath: string;
    readonly endpoint: string;
    readonly credentialFile: string;
}
export interface ReactiveConsumerRequest<P> {
    readonly driverOperations?: Readonly<Record<string, DriverOperation>>;
    readonly reactiveModuleHash: string;
    readonly operationName: string;
    readonly parameters: P;
    readonly parameterSchema: ApplicationValueSchema;
    readonly consumerName: string;
}
export interface ReactiveConsumerOptions {
    readonly batchLimit?: number;
    readonly inFlightLimit?: number;
    readonly leaseSeconds?: number;
    readonly maximumWaitMs?: number;
    readonly signal?: AbortSignal;
}
export interface ReactiveEventDelivery<E> {
    readonly eventId: string;
    readonly event: E;
    readonly attempt: number;
    readonly leaseToken: string;
    readonly expiresAt: string;
    readonly historyIncarnation: bigint;
}
export interface ReactiveConsumerBatch<E> {
    readonly events: ReadonlyArray<ReactiveEventDelivery<E>>;
    readonly waitTimedOut: boolean;
    readonly status: ReactiveConsumerStatus;
}
export interface ContextualHydration {
    readonly name: string;
    readonly outcome: string;
    readonly fields: Readonly<Record<string, unknown>>;
}
export interface ContextualReaction {
    readonly name: string;
    readonly commandName: string;
    readonly commandId: number;
    readonly causationToken: string;
}
export interface ContextualWorkItem<E> {
    readonly delivery: ReactiveEventDelivery<E>;
    readonly contextHead: bigint;
    readonly hydrations: ReadonlyArray<ContextualHydration>;
    readonly availableReactions: ReadonlyArray<ContextualReaction>;
}
export interface ContextualBatch<E> {
    readonly items: ReadonlyArray<ContextualWorkItem<E>>;
    readonly waitTimedOut: boolean;
    readonly status: ReactiveConsumerStatus;
}
export interface ReactiveConsumerStatus {
    readonly kind?: "exact" | "protected";
    readonly revision: bigint;
    readonly checkpoint: string;
    readonly progressCursor?: string;
    readonly historyIncarnation: bigint;
    readonly liveLeases: number;
    readonly retries: number;
    readonly deadLetters: number;
}
export type ReactiveEventMutationResult = "applied" | "already_resolved" | "state_changed" | "not_found" | "outstanding_lease" | "stale_lease" | "lease_expired";
/** The answer for one lease of a batched acknowledgement (ADR-0421). */
export interface ReactiveEventAcknowledgement {
    readonly eventId: string;
    readonly result: ReactiveEventMutationResult;
}
export type LiveQueryPatchOperation = {
    readonly type: "insert";
    readonly index: number;
    readonly record: Readonly<Record<string, unknown>>;
} | {
    readonly type: "remove";
    readonly index: number;
    readonly key: Readonly<Record<string, unknown>>;
} | {
    readonly type: "replace";
    readonly index: number;
    readonly record: Readonly<Record<string, unknown>>;
} | {
    readonly type: "move";
    readonly from: number;
    readonly to: number;
    readonly key: Readonly<Record<string, unknown>>;
};
export type LiveQueryUpdate<T> = {
    readonly type: "snapshot";
    readonly value: T;
    readonly cursor: string;
    readonly applicationHead: bigint;
    readonly historyIncarnation: bigint;
} | {
    readonly type: "patch";
    readonly resultField: string;
    readonly operations: ReadonlyArray<LiveQueryPatchOperation>;
    readonly cursor: string;
    readonly applicationHead: bigint;
    readonly historyIncarnation: bigint;
} | {
    readonly type: "reset";
    readonly reason: string;
    readonly value: T;
    readonly cursor: string;
    readonly applicationHead: bigint;
    readonly historyIncarnation: bigint;
} | {
    readonly type: "checkpoint";
    readonly cursor: string;
    readonly applicationHead: bigint;
    readonly historyIncarnation: bigint;
} | {
    readonly type: "terminal";
    readonly reason: string;
    readonly lastApplicationHead?: bigint;
    readonly historyIncarnation?: bigint;
};
export declare class CliApplicationTransport {
    private readonly options;
    constructor(options: CliApplicationTransportOptions);
    executeNamedQuery<P, R>(request: NamedQueryRequest<P, R>, options?: QueryOptions): Promise<TypedQueryResult<R>>;
    executeCommand<I, R>(request: CommandRequest<I, R>, attemptBudget: number): Promise<TypedCommandResult<R>>;
    executeVectorInspection<P, R>(request: VectorInspectionRequest<P, R>, options?: VectorInspectionOptions): Promise<TypedVectorInspectionResult<R>>;
    consumeEventStream<P, E>(request: ReactiveConsumerRequest<P>, options?: ReactiveConsumerOptions): AsyncIterable<ReactiveConsumerBatch<E>>;
    /** Acknowledges one delivery: a batch of one (ADR-0421). */
    acknowledgeEvent<P>(request: ReactiveConsumerRequest<P>, delivery: ReactiveEventDelivery<unknown>): Promise<ReactiveEventMutationResult>;
    /**
     * Acknowledges 1 to 64 deliveries of this consumer in one request, in
     * strictly ascending event order as a pull returns them (ADR-0421).
     * Returns one answer per delivery, in order.
     */
    acknowledgeEvents<P>(request: ReactiveConsumerRequest<P>, deliveries: ReadonlyArray<ReactiveEventDelivery<unknown>>): Promise<ReadonlyArray<ReactiveEventAcknowledgement>>;
    negativeAcknowledgeEvent<P>(request: ReactiveConsumerRequest<P>, delivery: ReactiveEventDelivery<unknown>, retryDelayMs?: number): Promise<ReactiveEventMutationResult>;
    seekEventConsumer<P>(request: ReactiveConsumerRequest<P>, checkpoint: string): Promise<ReactiveEventMutationResult>;
    eventConsumerStatus<P>(request: ReactiveConsumerRequest<P>): Promise<ReactiveConsumerStatus | undefined>;
    consumeContextualSubscription<P, E>(request: ReactiveConsumerRequest<P>, maximumWaitMs?: number): Promise<ContextualBatch<E>>;
    acknowledgeContextualItem<P>(request: ReactiveConsumerRequest<P>, item: ContextualWorkItem<unknown>): Promise<ReactiveEventMutationResult>;
    negativeAcknowledgeContextualItem<P>(request: ReactiveConsumerRequest<P>, item: ContextualWorkItem<unknown>, retryDelayMs?: number): Promise<ReactiveEventMutationResult>;
    contextualSubscriptionStatus<P>(request: ReactiveConsumerRequest<P>): Promise<ReactiveConsumerStatus | undefined>;
    executeContextualReaction<P, I, R>(request: ReactiveConsumerRequest<P>, reaction: ContextualReaction, command: CommandRequest<I, R>): Promise<TypedCommandResult<R>>;
    watchNamedQuery<P, T>(request: {
        readonly reactiveModuleHash: string;
        readonly operationName: string;
        readonly parameters: P;
        readonly parameterSchema: ApplicationValueSchema;
        readonly cursor?: string;
    }): AsyncIterable<LiveQueryUpdate<T>>;
    private mutateEventLease;
    private mutateContextualItem;
    private reactiveArguments;
    private baseArguments;
    private invoke;
    private invokeArguments;
}
/**
 * Generated-facade adapter for one retained Rust driver-host session.
 *
 * The adapter owns only checked value assembly and result decoding. Remote
 * trust, credentials, retries, pooling, and uncertainty remain in Rust.
 */
export declare class DriverGeneratedApplicationTransport {
    private readonly driver;
    constructor(driver: DriverApplicationTransport);
    static connect(options: DriverApplicationTransportOptions): Promise<DriverGeneratedApplicationTransport>;
    static connectDirect(options: DriverDirectConnectOptions): Promise<DriverGeneratedApplicationTransport>;
    static connectFromEnv(options?: DriverConnectFromEnvOptions): Promise<DriverGeneratedApplicationTransport>;
    /** Returns the bound tenant identifier when this session is tenant-scoped. */
    get tenant(): string | undefined;
    /** Returns the resolved application identity verified during driver handshake. */
    get identity(): ResolvedDriverApplicationIdentity;
    invoke(operation: DriverOperation, input: Readonly<Record<string, DriverValue>>, options?: DriverInvokeOptions): Promise<DriverResult>;
    batch(operation: DriverOperation, items: ReadonlyArray<Readonly<Record<string, DriverValue>>>, concurrency: number, checkpoint: number, options?: DriverInvokeOptions): Promise<DriverBatchResult>;
    shutdown(): Promise<void>;
    executeNamedQuery<P, R>(request: NamedQueryRequest<P, R>, options?: QueryOptions): Promise<TypedQueryResult<R>>;
    executeCommand<I, R>(request: CommandRequest<I, R>, attemptBudget: number, options?: {
        readonly signal?: AbortSignal;
        readonly deadlineMillis?: number;
    }): Promise<TypedCommandResult<R>>;
    executeVectorInspection<P, R>(request: VectorInspectionRequest<P, R>, options?: VectorInspectionOptions): Promise<TypedVectorInspectionResult<R>>;
    executeCommandBatch<I, R>(request: CommandRequest<I, R>, inputs: ReadonlyArray<I>, concurrency: number, checkpoint: number, attemptBudget: number): Promise<{
        readonly items: ReadonlyArray<{
            readonly index: number;
            readonly result?: TypedCommandResult<R>;
            readonly error?: DriverApplicationError;
        }>;
        readonly checkpoint: number;
    }>;
    consumeEventStream<P, E>(request: ReactiveConsumerRequest<P>, options?: ReactiveConsumerOptions): AsyncIterable<ReactiveConsumerBatch<E>>;
    /** Acknowledges one delivery: a batch of one (ADR-0421). */
    acknowledgeEvent<P>(request: ReactiveConsumerRequest<P>, delivery: ReactiveEventDelivery<unknown>): Promise<ReactiveEventMutationResult>;
    /**
     * Acknowledges 1 to 64 deliveries of this consumer in one request, in
     * strictly ascending event order as a pull returns them (ADR-0421).
     * Returns one answer per delivery, in order.
     */
    acknowledgeEvents<P>(request: ReactiveConsumerRequest<P>, deliveries: ReadonlyArray<ReactiveEventDelivery<unknown>>): Promise<ReadonlyArray<ReactiveEventAcknowledgement>>;
    negativeAcknowledgeEvent<P>(request: ReactiveConsumerRequest<P>, delivery: ReactiveEventDelivery<unknown>, retryDelayMs?: number): Promise<ReactiveEventMutationResult>;
    seekEventConsumer<P>(request: ReactiveConsumerRequest<P>, checkpoint: string): Promise<ReactiveEventMutationResult>;
    eventConsumerStatus<P>(request: ReactiveConsumerRequest<P>): Promise<ReactiveConsumerStatus | undefined>;
    consumeContextualSubscription<P, E>(request: ReactiveConsumerRequest<P>, maximumWaitMs?: number, signal?: AbortSignal): Promise<ContextualBatch<E>>;
    acknowledgeContextualItem<P>(request: ReactiveConsumerRequest<P>, item: ContextualWorkItem<unknown>): Promise<ReactiveEventMutationResult>;
    negativeAcknowledgeContextualItem<P>(request: ReactiveConsumerRequest<P>, item: ContextualWorkItem<unknown>, retryDelayMs?: number): Promise<ReactiveEventMutationResult>;
    contextualSubscriptionStatus<P>(request: ReactiveConsumerRequest<P>): Promise<ReactiveConsumerStatus | undefined>;
    executeContextualReaction<P, I, R>(request: ReactiveConsumerRequest<P>, reaction: ContextualReaction, command: CommandRequest<I, R>): Promise<TypedCommandResult<R>>;
    watchNamedQuery<P, T>(request: {
        readonly driverOperations?: Readonly<Record<string, DriverOperation>>;
        readonly reactiveModuleHash: string;
        readonly operationName: string;
        readonly parameters: P;
        readonly parameterSchema: ApplicationValueSchema;
        readonly cursor?: string;
        readonly signal?: AbortSignal;
    }): AsyncIterable<LiveQueryUpdate<T>>;
    private mutateDriverLease;
}
declare module "./driver.js" {
    namespace DriverApplicationTransport {
        function connectDirect(options: DriverDirectConnectOptions): Promise<DriverApplicationTransport>;
    }
    interface DriverApplicationTransport {
        executeNamedQuery<P, R>(request: NamedQueryRequest<P, R>, options?: QueryOptions): Promise<TypedQueryResult<R>>;
        executeCommand<I, R>(request: CommandRequest<I, R>, attemptBudget: number, options?: {
            readonly signal?: AbortSignal;
            readonly deadlineMillis?: number;
        }): Promise<TypedCommandResult<R>>;
        executeVectorInspection<P, R>(request: VectorInspectionRequest<P, R>, options?: VectorInspectionOptions): Promise<TypedVectorInspectionResult<R>>;
        executeCommandBatch<I, R>(request: CommandRequest<I, R>, inputs: ReadonlyArray<I>, concurrency: number, checkpoint: number, attemptBudget: number): Promise<{
            readonly items: ReadonlyArray<{
                readonly index: number;
                readonly result?: TypedCommandResult<R>;
                readonly error?: DriverApplicationError;
            }>;
            readonly checkpoint: number;
        }>;
        consumeEventStream<P, E>(request: ReactiveConsumerRequest<P>, options?: ReactiveConsumerOptions): AsyncIterable<ReactiveConsumerBatch<E>>;
        acknowledgeEvent<P>(request: ReactiveConsumerRequest<P>, delivery: ReactiveEventDelivery<unknown>): Promise<ReactiveEventMutationResult>;
        acknowledgeEvents<P>(request: ReactiveConsumerRequest<P>, deliveries: ReadonlyArray<ReactiveEventDelivery<unknown>>): Promise<ReadonlyArray<ReactiveEventAcknowledgement>>;
        negativeAcknowledgeEvent<P>(request: ReactiveConsumerRequest<P>, delivery: ReactiveEventDelivery<unknown>, retryDelayMs?: number): Promise<ReactiveEventMutationResult>;
        seekEventConsumer<P>(request: ReactiveConsumerRequest<P>, checkpoint: string): Promise<ReactiveEventMutationResult>;
        eventConsumerStatus<P>(request: ReactiveConsumerRequest<P>): Promise<ReactiveConsumerStatus | undefined>;
        consumeContextualSubscription<P, E>(request: ReactiveConsumerRequest<P>, maximumWaitMs?: number, signal?: AbortSignal): Promise<ContextualBatch<E>>;
        acknowledgeContextualItem<P>(request: ReactiveConsumerRequest<P>, item: ContextualWorkItem<unknown>): Promise<ReactiveEventMutationResult>;
        negativeAcknowledgeContextualItem<P>(request: ReactiveConsumerRequest<P>, item: ContextualWorkItem<unknown>, retryDelayMs?: number): Promise<ReactiveEventMutationResult>;
        contextualSubscriptionStatus<P>(request: ReactiveConsumerRequest<P>): Promise<ReactiveConsumerStatus | undefined>;
        executeContextualReaction<P, I, R>(request: ReactiveConsumerRequest<P>, reaction: ContextualReaction, command: CommandRequest<I, R>): Promise<TypedCommandResult<R>>;
        watchNamedQuery<P, T>(request: {
            readonly driverOperations?: Readonly<Record<string, DriverOperation>>;
            readonly reactiveModuleHash: string;
            readonly operationName: string;
            readonly parameters: P;
            readonly parameterSchema: ApplicationValueSchema;
            readonly cursor?: string;
            readonly signal?: AbortSignal;
        }): AsyncIterable<LiveQueryUpdate<T>>;
    }
}
export { BearerCredential, type DriverDirectConnectOptions, } from "./native.js";
export { DRIVER_ERROR_REGISTRY_HASH, DRIVER_PROTOCOL_VERSION, DRIVER_VALUE_REGISTRY_HASH, DriverApplicationError, DriverApplicationError as RiffDbApplicationError, DriverApplicationTransport, resolveTransportOptionsFromEnv, } from "./driver.js";
export type { DriverApplicationIdentity, DriverApplicationTransportOptions, DriverConnectFromEnvOptions, DriverBatchItem, DriverBatchResult, DriverBatchSuccess, DriverDecimal, DriverErrorDetails, ExecutionLimitResource, DriverInvokeOptions, DriverMoney, DriverOperation, DriverPackedColumn, DriverPackedQueryResult, DriverResult, DriverTimestamp, DriverValue, ResolvedDriverApplicationIdentity, } from "./driver.js";
