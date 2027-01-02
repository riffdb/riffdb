import { execFile } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { DriverApplicationTransport, DriverApplicationError, getNativeBackend, invokeReactiveNext, } from "./driver.js";
import { connectDirectNativeTransport, resolveDirectOptionsFromEnv, } from "./native.js";
const executeFile = promisify(execFile);
const MAX_OUTPUT_BYTES = 4_194_304;
const HASH = /^[0-9a-f]{64}$/;
const SYMBOL = /^[A-Za-z][A-Za-z0-9_.-]{0,255}$/;
// An application uuid is any 128 bits; its only text form is lowercase 8-4-4-4-12 (ADR-0411).
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
export function patchKeep() {
    return { op: "keep" };
}
export function patchClear() {
    return { op: "clear" };
}
export function patchSet(value) {
    return { op: "set", value };
}
/**
 * Maps an HTTP/JSON merge-patch nullable input into a closed three-state `Patch<T>` (ADR-0455):
 * `undefined` preserves the stored field (`keep`), `null` clears it (`clear`),
 * and any present value replaces it (`set`).
 */
export function patchFromNullableInput(value) {
    if (value === undefined) {
        return patchKeep();
    }
    if (value === null) {
        return patchClear();
    }
    return patchSet(value);
}
export class InputBudgetError extends Error {
    cause;
    path;
    constructor(cause, path) {
        super("generated command input exceeds its compiled budget");
        this.cause = cause;
        this.path = path;
        this.name = "InputBudgetError";
    }
}
export class RiffTimestamp {
    seconds;
    nanos;
    constructor(seconds, nanos = 0) {
        if (typeof seconds !== "bigint" || seconds < -(1n << 63n) || seconds > (1n << 63n) - 1n) {
            throw new Error("invalid RiffDB timestamp seconds");
        }
        if (!Number.isInteger(nanos) || nanos < 0 || nanos > 999_999_999) {
            throw new Error("invalid RiffDB timestamp nanos");
        }
        this.seconds = seconds;
        this.nanos = nanos;
    }
    static from(value) {
        const parsed = coerceTimestampInput(value, "invalid RiffDB timestamp input");
        return createTimestampValue(parsed.seconds, parsed.nanos);
    }
    static now() {
        return RiffTimestamp.from(new Date());
    }
    toISOString() {
        return formatTimestampIso(this.seconds, this.nanos);
    }
    toDate() {
        return new Date(Number(this.seconds) * 1000 + Math.floor(this.nanos / 1_000_000));
    }
    toJSON() {
        return this.toISOString();
    }
    toString() {
        return this.toISOString();
    }
}
export function createTimestampValue(seconds, nanos) {
    const target = { seconds, nanos };
    Object.defineProperties(target, {
        toISOString: {
            value() {
                return formatTimestampIso(this.seconds, this.nanos);
            },
            enumerable: false,
            configurable: true,
        },
        toDate: {
            value() {
                return new Date(Number(this.seconds) * 1000 + Math.floor(this.nanos / 1_000_000));
            },
            enumerable: false,
            configurable: true,
        },
        toJSON: {
            value() {
                return formatTimestampIso(this.seconds, this.nanos);
            },
            enumerable: false,
            configurable: true,
        },
        toString: {
            value() {
                return formatTimestampIso(this.seconds, this.nanos);
            },
            enumerable: false,
            configurable: true,
        },
    });
    return target;
}
function isGregorianLeapYear(year) {
    return year % 4n === 0n && (year % 100n !== 0n || year % 400n === 0n);
}
function daysInGregorianMonth(year, month) {
    switch (month) {
        case 1:
        case 3:
        case 5:
        case 7:
        case 8:
        case 10:
        case 12:
            return 31;
        case 4:
        case 6:
        case 9:
        case 11:
            return 30;
        case 2:
            return isGregorianLeapYear(year) ? 29 : 28;
        default:
            return 0;
    }
}
function daysFromCivil(year, month, day) {
    const adjustedYear = month <= 2 ? year - 1n : year;
    const era = (adjustedYear >= 0n ? adjustedYear : adjustedYear - 399n) / 400n;
    const yoe = adjustedYear - era * 400n;
    const m = BigInt(month);
    const d = BigInt(day);
    const doy = (153n * (m > 2n ? m - 3n : m + 9n) + 2n) / 5n + d - 1n;
    const doe = yoe * 365n + yoe / 4n - yoe / 100n + doy;
    return era * 146097n + doe - 719468n;
}
function civilFromDays(days) {
    const z = days + 719468n;
    const era = (z >= 0n ? z : z - 146096n) / 146097n;
    const doe = z - era * 146097n;
    const yoe = (doe - doe / 1460n + doe / 36524n - doe / 146096n) / 365n;
    const y = yoe + era * 400n;
    const doy = doe - (365n * yoe + yoe / 4n - yoe / 100n);
    const mp = (5n * doy + 2n) / 153n;
    const d = doy - (153n * mp + 2n) / 5n + 1n;
    const m = mp < 10n ? mp + 3n : mp - 9n;
    return {
        year: m <= 2n ? y + 1n : y,
        month: Number(m),
        day: Number(d),
    };
}
export function formatTimestampIso(seconds, nanos) {
    const daySeconds = ((seconds % 86400n) + 86400n) % 86400n;
    const days = (seconds - daySeconds) / 86400n;
    const { year, month, day } = civilFromDays(days);
    const hour = Number(daySeconds / 3600n);
    const minute = Number((daySeconds % 3600n) / 60n);
    const second = Number(daySeconds % 60n);
    const yearPart = year < 0n
        ? `-${(-year).toString().padStart(6, "0")}`
        : year > 9999n
            ? `+${year.toString().padStart(6, "0")}`
            : year.toString().padStart(4, "0");
    const datePart = `${yearPart}-${String(month).padStart(2, "0")}-${String(day).padStart(2, "0")}T${String(hour).padStart(2, "0")}:${String(minute).padStart(2, "0")}:${String(second).padStart(2, "0")}`;
    const fractionPart = nanos % 1_000_000 === 0
        ? String(Math.floor(nanos / 1_000_000)).padStart(3, "0")
        : String(nanos).padStart(9, "0").replace(/0+$/, "");
    return `${datePart}.${fractionPart}Z`;
}
export function formatExactDecimal(value) {
    let coefficient = decodeSignedTwosComplement(value.coefficientTwosComplement);
    const negative = coefficient < 0n;
    if (negative)
        coefficient = -coefficient;
    const scale = value.scale;
    if (scale === 0) {
        return `${negative ? "-" : ""}${coefficient.toString()}`;
    }
    const digits = coefficient.toString().padStart(scale + 1, "0");
    const split = digits.length - scale;
    return `${negative ? "-" : ""}${digits.slice(0, split)}.${digits.slice(split)}`;
}
function attachDecimalToJson(decimal) {
    Object.defineProperties(decimal, {
        toString: {
            value() {
                return formatExactDecimal(this);
            },
            enumerable: false,
            configurable: true,
        },
        toJSON: {
            value() {
                return formatExactDecimal(this);
            },
            enumerable: false,
            configurable: true,
        },
    });
    return decimal;
}
function attachMoneyToJson(money) {
    Object.defineProperties(money, {
        toString: {
            value() {
                return `${this.currency} ${formatExactDecimal(this.amount)}`;
            },
            enumerable: false,
            configurable: true,
        },
        toJSON: {
            value() {
                return { currency: this.currency, amount: formatExactDecimal(this.amount) };
            },
            enumerable: false,
            configurable: true,
        },
    });
    return money;
}
export function toJsonValue(value, key) {
    if (value === null || value === undefined || typeof value === "boolean" || typeof value === "number" || typeof value === "string") {
        return value;
    }
    if (typeof value === "bigint") {
        if (key !== undefined
            && (key === "revision"
                || key.endsWith("_revision")
                || key.endsWith("Revision")
                || key === "applicationHead"
                || key === "commitSequence"
                || key === "historyIncarnation"
                || key === "lastApplicationHead")) {
            return value.toString();
        }
        if (value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER)) {
            return Number(value);
        }
        return value.toString();
    }
    if (value instanceof Date) {
        return value.toISOString();
    }
    if (value instanceof Uint8Array) {
        return Buffer.from(value).toString("base64");
    }
    if (Array.isArray(value)) {
        return value.map((item) => toJsonValue(item));
    }
    if (typeof value === "object") {
        const record = value;
        if (typeof record.seconds === "bigint" && typeof record.nanos === "number") {
            return formatTimestampIso(record.seconds, record.nanos);
        }
        if (record.coefficientTwosComplement instanceof Uint8Array && typeof record.scale === "number") {
            return formatExactDecimal(record);
        }
        if (typeof record.currency === "string" && typeof record.amount === "object" && record.amount !== null) {
            const amount = record.amount;
            if (amount.coefficientTwosComplement instanceof Uint8Array && typeof amount.scale === "number") {
                return {
                    currency: record.currency,
                    amount: formatExactDecimal(amount),
                };
            }
        }
        const output = {};
        for (const [entryKey, entryValue] of Object.entries(record)) {
            output[entryKey] = toJsonValue(entryValue, entryKey);
        }
        return output;
    }
    return value;
}
export function attachRecordToJson(record) {
    Object.defineProperty(record, "toJSON", {
        value() {
            const output = {};
            for (const [entryKey, entryValue] of Object.entries(this)) {
                output[entryKey] = toJsonValue(entryValue, entryKey);
            }
            return output;
        },
        enumerable: false,
        configurable: true,
    });
    return record;
}
/**
 * Constructs an exact fixed-point value from decimal text without using a
 * JavaScript floating-point number.
 */
export function exactDecimal(value, precision, scale) {
    if (!Number.isInteger(precision) || precision < 1 || precision > 38
        || !Number.isInteger(scale) || scale < 0 || scale > precision) {
        throw new Error("invalid exact decimal type");
    }
    if (typeof value !== "string" || value.length < 1 || value.length > 128) {
        throw new Error("invalid exact decimal text");
    }
    const match = /^(-?)([0-9]+)(?:\.([0-9]+))?$/.exec(value);
    if (match === null)
        throw new Error("invalid exact decimal text");
    const fractional = match[3] ?? "";
    if (fractional.length > scale)
        throw new Error("exact decimal exceeds scale");
    const magnitudeText = `${match[2]}${fractional.padEnd(scale, "0")}`;
    let coefficient = BigInt(magnitudeText);
    if (match[1] === "-" && coefficient !== 0n)
        coefficient = -coefficient;
    const limit = 10n ** BigInt(precision);
    if (coefficient <= -limit || coefficient >= limit)
        throw new Error("exact decimal exceeds precision");
    return attachDecimalToJson({
        coefficientTwosComplement: signedTwosComplement(coefficient),
        scale,
        precision,
    });
}
/** Constructs the exact precision-38, scale-2 value used by `money<CURRENCY>`. */
export function exactMoney(currency, value) {
    if (!/^[A-Z]{3}$/.test(currency))
        throw new Error("invalid exact money currency");
    return attachMoneyToJson({ currency, amount: exactDecimal(value, 38, 2) });
}
export class CliApplicationTransport {
    options;
    constructor(options) {
        this.options = options;
        if (options.riffdbPath.length === 0 || options.riffdbPath.length > 4096
            || options.endpoint.length === 0 || options.endpoint.length > 2048
            || options.credentialFile.length === 0 || options.credentialFile.length > 4096) {
            throw new Error("invalid RiffDB application transport configuration");
        }
    }
    async executeNamedQuery(request, options = {}) {
        validateIdentity(request);
        const parameters = encodeValue(request.parameters, request.parameterSchema);
        const attemptBudget = options.maximumAttempts === undefined
            ? undefined
            : boundedInteger(options.maximumAttempts, 1, 10);
        const args = this.baseArguments(attemptBudget);
        args.push("query", "run-named", request.queryName, "--module-hash", request.moduleHash, "--contract-lineage", request.contractLineage, "--contract-version", String(request.contractVersion));
        if (options.cursor !== undefined)
            args.push("--cursor", options.cursor);
        if (options.readAfterCommit !== undefined) {
            if (options.readAfterCommit < 1n)
                throw new Error("invalid read-after-commit fence");
            args.push("--read-after-commit", options.readAfterCommit.toString());
        }
        if (options.consistency === "admissionHead")
            args.push("--consistency", "admission-head");
        const envelope = await this.invoke(args, parameters, request.decodeError);
        const result = exactObject(envelope.result);
        const rawIdentity = exactObject(result.identity);
        const outcome = expectSymbol(result.outcome);
        const resultSchema = request.resultSchemas[outcome];
        if (resultSchema === undefined)
            throw new Error("RiffDB application response has an unknown outcome");
        const value = decodePlain({ outcome, ...normalizeQueryFields(result.fields) }, {
            kind: "record",
            fields: [
                { name: "outcome", schema: { kind: "string" } },
                ...recordFields(resultSchema),
            ],
        });
        const disposition = result.disposition ?? "page";
        if (disposition !== "page" &&
            (disposition !== "bounded_progress" || typeof result.next_cursor !== "string" || !result.next_cursor)) {
            throw new Error("RiffDB application returned an invalid query page disposition");
        }
        const typed = {
            identity: {
                contractLineage: expectSymbol(rawIdentity.contract_lineage),
                contractVersion: positiveNumber(rawIdentity.contract_version),
                contractBundleHash: expectHash(rawIdentity.contract_bundle_hash),
                moduleHash: expectHash(rawIdentity.module_hash),
                queryName: expectSymbol(rawIdentity.query_name),
                planHash: expectHash(rawIdentity.plan_hash),
            },
            value,
            applicationHead: positiveBigInt(result.application_head),
            disposition,
        };
        if (typed.identity.contractLineage !== request.contractLineage
            || typed.identity.contractVersion !== request.contractVersion
            || typed.identity.contractBundleHash !== request.contractBundleHash
            || typed.identity.moduleHash !== request.moduleHash
            || typed.identity.queryName !== request.queryName
            || typed.identity.planHash !== request.planHash) {
            throw new Error("RiffDB application identity mismatch");
        }
        if (result.next_cursor !== null && result.next_cursor !== undefined) {
            return attachRecordToJson({ ...typed, nextCursor: expectBoundedString(result.next_cursor, 4096) });
        }
        return attachRecordToJson(typed);
    }
    async executeCommand(request, attemptBudget) {
        validateIdentity(request);
        if (!Number.isInteger(attemptBudget) || attemptBudget < 1 || attemptBudget > 10) {
            throw new Error("invalid command attempt budget");
        }
        const input = encodeValue(request.input, request.inputSchema);
        const args = this.baseArguments(attemptBudget);
        args.push("command", "run", request.commandName);
        if (request.byIdentity !== true) {
            args.push("--expected-version", String(request.contractVersion));
        }
        const envelope = await this.invoke(args, input, request.decodeError);
        return decodeTypedCommandResult(exactObject(envelope.result), request);
    }
    async executeVectorInspection(request, options = {}) {
        validateIdentity(request);
        const limit = boundedInteger(request.limit, 1, 500);
        const partition = JSON.stringify(encodeValue(request.partition, request.partitionSchema));
        const args = this.baseArguments();
        args.push("query", "inspect-vector", request.entity, request.field, "--partition", partition, "--kind", request.inspectionKind === "staleness" ? "stale" : "outdated", "--limit", String(limit), "--contract-lineage", request.contractLineage, "--contract-version", String(request.contractVersion));
        if (options.cursor !== undefined)
            args.push("--cursor-hex", options.cursor);
        const envelope = await this.invokeArguments(args);
        if (envelope.ok !== true)
            throw new Error("RiffDB vector inspection failed");
        const value = decodePlainVectorInspection(exactObject(envelope.result));
        const raw = exactObject(envelope.result);
        return attachRecordToJson({
            value,
            ...(raw.observed_frontier === null || raw.observed_frontier === undefined
                ? {} : { applicationHead: positiveBigInt(raw.observed_frontier) }),
            ...(raw.next_cursor === null || raw.next_cursor === undefined
                ? {} : { nextCursor: expectBoundedString(raw.next_cursor, 32) }),
        });
    }
    async *consumeEventStream(request, options = {}) {
        validateReactiveRequest(request);
        const batchLimit = boundedInteger(options.batchLimit ?? 1, 1, 64);
        const inFlightLimit = boundedInteger(options.inFlightLimit ?? 16, 1, 64);
        const leaseSeconds = boundedInteger(options.leaseSeconds ?? 60, 5, 900);
        const maximumWaitMs = boundedInteger(options.maximumWaitMs ?? 30_000, 0, 30_000);
        while (true) {
            const args = this.reactiveArguments(request);
            args.push("event", "consume", "--module-hash", request.reactiveModuleHash, "--operation", request.operationName, "--consumer-name", request.consumerName, "--batch-limit", String(batchLimit), "--in-flight-limit", String(inFlightLimit), "--lease-seconds", String(leaseSeconds), "--wait-nanos", String(maximumWaitMs * 1_000_000));
            addReactiveParameters(args, request.parameters, request.parameterSchema);
            const envelope = await this.invokeArguments(args);
            const result = exactObject(envelope.result);
            const status = decodeReactiveConsumerStatus(result.status);
            const historyIncarnation = status.historyIncarnation;
            const events = expectArray(result.events).map((value) => {
                const delivery = exactObject(value);
                const fields = Object.fromEntries(expectArray(delivery.fields).map((field) => {
                    const item = exactObject(field);
                    return [expectSymbol(item.name), decodeTagged(item.value)];
                }));
                const expiration = exactObject(delivery.expires_at);
                return {
                    eventId: expectBoundedString(delivery.event_id, 64),
                    event: { type: expectSymbol(delivery.event_name), ...fields },
                    attempt: positiveNumber(delivery.attempt),
                    leaseToken: expectHash(delivery.lease_token),
                    expiresAt: `${expectBoundedString(expiration.seconds, 32)}.${String(boundedInteger(expiration.nanos, 0, 999_999_999)).padStart(9, "0")}`,
                    historyIncarnation,
                };
            });
            yield { events, waitTimedOut: result.wait_timed_out === true, status };
        }
    }
    /** Acknowledges one delivery: a batch of one (ADR-0421). */
    async acknowledgeEvent(request, delivery) {
        return singleAcknowledgement(await this.acknowledgeEvents(request, [delivery]));
    }
    /**
     * Acknowledges 1 to 64 deliveries of this consumer in one request, in
     * strictly ascending event order as a pull returns them (ADR-0421).
     * Returns one answer per delivery, in order.
     */
    async acknowledgeEvents(request, deliveries) {
        validateReactiveRequest(request);
        const batch = acknowledgementBatch(deliveries);
        const args = this.reactiveArguments(request);
        args.push("event", "ack", "--module-hash", request.reactiveModuleHash, "--operation", request.operationName, "--consumer-name", request.consumerName);
        for (const lease of batch.leases) {
            args.push("--lease", `${lease.eventId}=${expectHash(lease.leaseToken)}`);
        }
        args.push("--history-incarnation", batch.historyIncarnation.toString());
        addReactiveParameters(args, request.parameters, request.parameterSchema);
        const result = exactObject((await this.invokeArguments(args, true)).result);
        return decodeAcknowledgements(expectArray(result.acknowledgements).map((value) => {
            const answer = exactObject(value);
            return { eventId: answer.event_id, result: decodeEventMutationResult(answer) };
        }), batch.leases);
    }
    async negativeAcknowledgeEvent(request, delivery, retryDelayMs = 0) {
        return this.mutateEventLease("nack", request, delivery, retryDelayMs);
    }
    async seekEventConsumer(request, checkpoint) {
        validateReactiveRequest(request);
        const args = this.reactiveArguments(request);
        args.push("event", "seek", "--module-hash", request.reactiveModuleHash, "--operation", request.operationName, "--consumer-name", request.consumerName, "--checkpoint", expectBoundedString(checkpoint, 64));
        addReactiveParameters(args, request.parameters, request.parameterSchema);
        return decodeEventMutationResult((await this.invokeArguments(args, true)).result);
    }
    async eventConsumerStatus(request) {
        validateReactiveRequest(request);
        const args = this.reactiveArguments(request);
        args.push("event", "status", "--module-hash", request.reactiveModuleHash, "--operation", request.operationName, "--consumer-name", request.consumerName);
        addReactiveParameters(args, request.parameters, request.parameterSchema);
        const result = exactObject((await this.invokeArguments(args)).result);
        if (result.found !== true)
            return undefined;
        return decodeReactiveConsumerStatus(result.status);
    }
    async consumeContextualSubscription(request, maximumWaitMs = 30_000) {
        validateReactiveRequest(request);
        const wait = boundedInteger(maximumWaitMs, 0, 30_000);
        const args = this.reactiveArguments(request);
        args.push("contextual", "next", "--module-hash", request.reactiveModuleHash, "--operation", request.operationName, "--consumer-name", request.consumerName, "--wait-nanos", String(wait * 1_000_000));
        addReactiveParameters(args, request.parameters, request.parameterSchema);
        const result = exactObject((await this.invokeArguments(args)).result);
        return {
            items: expectArray(result.items).map((value) => decodeContextualItem(value)),
            waitTimedOut: result.wait_timed_out === true,
            status: decodeReactiveConsumerStatus(result.status),
        };
    }
    async acknowledgeContextualItem(request, item) {
        return this.mutateContextualItem("ack", request, item);
    }
    async negativeAcknowledgeContextualItem(request, item, retryDelayMs = 0) {
        return this.mutateContextualItem("nack", request, item, retryDelayMs);
    }
    async contextualSubscriptionStatus(request) {
        validateReactiveRequest(request);
        const args = this.reactiveArguments(request);
        args.push("contextual", "status", "--module-hash", request.reactiveModuleHash, "--operation", request.operationName, "--consumer-name", request.consumerName);
        addReactiveParameters(args, request.parameters, request.parameterSchema);
        const result = exactObject((await this.invokeArguments(args)).result);
        if (result.found !== true)
            return undefined;
        return decodeReactiveConsumerStatus(result.status);
    }
    async executeContextualReaction(request, reaction, command) {
        validateReactiveRequest(request);
        validateIdentity(command);
        if (reaction.commandName !== command.commandName) {
            throw new Error("contextual reaction command identity mismatch");
        }
        const input = encodeValue(command.input, command.inputSchema);
        const args = this.reactiveArguments(request);
        args.push("contextual", "react", "--module-hash", request.reactiveModuleHash, "--operation", request.operationName, "--consumer-name", request.consumerName, "--reaction", expectSymbol(reaction.name), "--causation-token", expectBoundedLowerHex(reaction.causationToken, 2_048), "--command-name", command.commandName, "--expected-version", String(command.contractVersion));
        addReactiveParameters(args, request.parameters, request.parameterSchema);
        const envelope = await this.invoke(args, input, command.decodeError, "input");
        return decodeTypedCommandResult(exactObject(envelope.result), command);
    }
    async *watchNamedQuery(request) {
        if (!HASH.test(request.reactiveModuleHash) || !SYMBOL.test(request.operationName)) {
            throw new Error("invalid reactive operation identity");
        }
        let cursor = request.cursor;
        while (true) {
            const args = this.baseArguments();
            args.push("query", "watch", request.operationName, "--module-hash", request.reactiveModuleHash);
            addReactiveParameters(args, request.parameters, request.parameterSchema);
            if (cursor !== undefined)
                args.push("--cursor", cursor);
            const result = exactObject((await this.invokeArguments(args)).result);
            const type = expectSymbol(result.type);
            if (type === "terminal") {
                yield {
                    type,
                    reason: expectSymbol(result.reason),
                    ...liveTerminalFrontier(result.last_frontier),
                };
                return;
            }
            cursor = expectBoundedString(result.cursor, 16_384);
            const frontier = exactObject(result.frontier);
            const applicationHead = nonnegativeBigInt(frontier.application_head);
            const historyIncarnation = positiveBigInt(frontier.history_incarnation);
            if (type === "snapshot") {
                yield { type, value: decodeLiveValue(result.result), cursor, applicationHead, historyIncarnation };
            }
            else if (type === "reset") {
                yield { type, reason: expectSymbol(result.reason), value: decodeLiveValue(result.result), cursor, applicationHead, historyIncarnation };
            }
            else if (type === "patch") {
                yield { type, resultField: expectSymbol(result.result_field), operations: expectArray(result.operations).map(decodeLivePatchOperation), cursor, applicationHead, historyIncarnation };
            }
            else if (type === "checkpoint") {
                yield { type, cursor, applicationHead, historyIncarnation };
            }
            else {
                throw new Error("invalid RiffDB live query update");
            }
        }
    }
    async mutateEventLease(action, request, delivery, retryDelayMs = 0) {
        validateReactiveRequest(request);
        const delay = boundedInteger(retryDelayMs, 0, 3_600_000);
        const args = this.reactiveArguments(request);
        args.push("event", action, "--module-hash", request.reactiveModuleHash, "--operation", request.operationName, "--consumer-name", request.consumerName, "--event-id", expectBoundedString(delivery.eventId, 64), "--lease-token", expectHash(delivery.leaseToken), "--history-incarnation", delivery.historyIncarnation.toString(), "--retry-delay-nanos", String(delay * 1_000_000));
        addReactiveParameters(args, request.parameters, request.parameterSchema);
        return decodeEventMutationResult((await this.invokeArguments(args, true)).result);
    }
    async mutateContextualItem(action, request, item, retryDelayMs = 0) {
        validateReactiveRequest(request);
        const delay = boundedInteger(retryDelayMs, 0, 3_600_000);
        const args = this.reactiveArguments(request);
        args.push("contextual", action, "--module-hash", request.reactiveModuleHash, "--operation", request.operationName, "--consumer-name", request.consumerName, "--event-id", expectBoundedString(item.delivery.eventId, 64), "--lease-token", expectHash(item.delivery.leaseToken), "--history-incarnation", item.delivery.historyIncarnation.toString());
        if (action === "nack")
            args.push("--retry-delay-nanos", String(delay * 1_000_000));
        addReactiveParameters(args, request.parameters, request.parameterSchema);
        return decodeEventMutationResult((await this.invokeArguments(args, true)).result);
    }
    reactiveArguments(request) {
        validateReactiveRequest(request);
        return this.baseArguments();
    }
    baseArguments(attemptBudget) {
        const args = [
            "--endpoint", this.options.endpoint,
            "--output", "json",
            "--credential-file", this.options.credentialFile,
        ];
        if (attemptBudget !== undefined)
            args.push("--max-attempts", String(attemptBudget));
        return args;
    }
    async invoke(args, input, decodeError, inputKind) {
        const directory = await mkdtemp(join(tmpdir(), "riffdb-typescript-"));
        const inputPath = join(directory, "input.json");
        try {
            await writeFile(inputPath, `${JSON.stringify(input)}\n`, { encoding: "utf8", mode: 0o600 });
            const commandArgs = [...args];
            const selectedInput = inputKind ?? (commandArgs.includes("command") ? "input" : "parameters");
            commandArgs.push(selectedInput === "input" ? "--input" : "--parameters", inputPath);
            const isMutatingCommand = selectedInput === "input";
            let stdout;
            try {
                ({ stdout } = await executeFile(this.options.riffdbPath, commandArgs, {
                    encoding: "utf8",
                    maxBuffer: MAX_OUTPUT_BYTES,
                    timeout: 330_000,
                }));
            }
            catch (error) {
                const candidate = exactObject(error);
                stdout = typeof candidate.stdout === "string" ? candidate.stdout : "";
            }
            if (stdout.trim().length === 0) {
                if (isMutatingCommand) {
                    throw new DriverApplicationError({
                        code: "RDB-UNCERTAIN-0101",
                        category: "uncertainty",
                        operation: "execute_command",
                        symbolPath: [],
                        message: "command outcome is not yet known",
                        retryability: "not_retryable",
                        recoveryAction: "resolve_with_same_idempotency_key",
                        outcomeUncertain: true,
                    });
                }
                throw new Error("RiffDB application transport failed");
            }
            const envelope = exactObject(JSON.parse(stdout));
            if (envelope.schema !== "riffdb.cli.output/v1")
                throw new Error("invalid RiffDB CLI envelope");
            if (envelope.ok !== true) {
                const raw = exactObject(envelope.error);
                if (raw.type === "application")
                    throw decodeError(normalizeError(raw));
                if (raw.type === "uncertain") {
                    throw new DriverApplicationError({
                        code: "RDB-UNCERTAIN-0101",
                        category: "uncertainty",
                        operation: isMutatingCommand ? "execute_command" : "execute_query",
                        symbolPath: [],
                        message: typeof raw.message === "string" ? raw.message : "command outcome is not yet known",
                        retryability: "not_retryable",
                        recoveryAction: typeof raw.recovery_action === "string"
                            ? raw.recovery_action
                            : "resolve_with_same_idempotency_key",
                        outcomeUncertain: true,
                    });
                }
                throw new Error("RiffDB application transport failed");
            }
            return envelope;
        }
        finally {
            await rm(directory, { recursive: true, force: true });
        }
    }
    async invokeArguments(args, mutating = false) {
        let stdout;
        try {
            ({ stdout } = await executeFile(this.options.riffdbPath, args, {
                encoding: "utf8", maxBuffer: MAX_OUTPUT_BYTES, timeout: 330_000,
            }));
        }
        catch (error) {
            const candidate = exactObject(error);
            stdout = typeof candidate.stdout === "string" ? candidate.stdout : "";
        }
        if (stdout.trim().length === 0) {
            if (mutating) {
                throw new DriverApplicationError({
                    code: "RDB-UNCERTAIN-0101",
                    category: "uncertainty",
                    operation: "reactive_operation",
                    symbolPath: [],
                    message: "operation outcome is not yet known",
                    retryability: "not_retryable",
                    recoveryAction: "inspect_status_before_retrying",
                    outcomeUncertain: true,
                });
            }
            throw new Error("RiffDB reactive operation failed");
        }
        const envelope = exactObject(JSON.parse(stdout));
        if (envelope.schema !== "riffdb.cli.output/v1")
            throw new Error("invalid RiffDB CLI envelope");
        if (envelope.ok !== true) {
            const raw = exactObject(envelope.error);
            if (raw.type === "uncertain") {
                throw new DriverApplicationError({
                    code: "RDB-UNCERTAIN-0101",
                    category: "uncertainty",
                    operation: "reactive_operation",
                    symbolPath: [],
                    message: typeof raw.message === "string" ? raw.message : "operation outcome is not yet known",
                    retryability: "not_retryable",
                    recoveryAction: typeof raw.recovery_action === "string"
                        ? raw.recovery_action
                        : "inspect_status_before_retrying",
                    outcomeUncertain: true,
                });
            }
            throw new Error("RiffDB reactive operation failed");
        }
        return envelope;
    }
}
/**
 * Generated-facade adapter for one retained Rust driver-host session.
 *
 * The adapter owns only checked value assembly and result decoding. Remote
 * trust, credentials, retries, pooling, and uncertainty remain in Rust.
 */
export class DriverGeneratedApplicationTransport {
    driver;
    constructor(driver) {
        this.driver = driver;
    }
    static async connect(options) {
        return new DriverGeneratedApplicationTransport(await DriverApplicationTransport.connect(options));
    }
    static async connectDirect(options) {
        return new DriverGeneratedApplicationTransport(await DriverApplicationTransport.connectDirect(options));
    }
    static async connectFromEnv(options = {}) {
        return new DriverGeneratedApplicationTransport(await DriverApplicationTransport.connectFromEnv(options));
    }
    /** Returns the bound tenant identifier when this session is tenant-scoped. */
    get tenant() {
        return this.driver.tenant;
    }
    /** Returns the resolved application identity verified during driver handshake. */
    get identity() {
        return this.driver.identity;
    }
    async invoke(operation, input, options = {}) {
        return this.driver.invoke(operation, input, options);
    }
    async batch(operation, items, concurrency, checkpoint, options = {}) {
        return this.driver.batch(operation, items, concurrency, checkpoint, options);
    }
    async shutdown() {
        await this.driver.shutdown();
    }
    async executeNamedQuery(request, options = {}) {
        validateIdentity(request);
        const native = getNativeBackend(this.driver);
        const encodedParams = encodeDriverRecord(request.parameters, request.parameterSchema);
        const result = native !== undefined
            ? await native.executeNamedQuery({
                contractLineage: request.contractLineage,
                contractVersion: BigInt(request.contractVersion),
                contractBundleHash: request.contractBundleHash,
                moduleHash: request.moduleHash,
                queryName: request.queryName,
                planHash: request.planHash,
                parameters: encodedParams,
                ...(options.cursor === undefined ? {} : { cursor: options.cursor }),
                ...(options.readAfterCommit === undefined ? {} : { readAfterCommit: options.readAfterCommit }),
                ...(options.consistency === undefined ? {} : { queryConsistency: options.consistency }),
                maximumAttempts: options.maximumAttempts === undefined ? 3 : boundedInteger(options.maximumAttempts, 1, 10),
                ...(request.compactDecoder === undefined ? {} : { acceptCompactResult: true }),
                ...(request.packedDecoder === undefined ? {} : { acceptPackedResult: true }),
                ...(options.signal === undefined ? {} : { signal: options.signal }),
            })
            : await this.driver.invoke(requireDriverOperation(request.driverOperation), encodedParams, {
                ...(options.cursor === undefined ? {} : { cursor: options.cursor }),
                ...(options.readAfterCommit === undefined ? {} : { readAfterCommit: options.readAfterCommit }),
                ...(options.consistency === undefined ? {} : { queryConsistency: options.consistency }),
                ...(options.maximumAttempts === undefined ? {} : { maximumAttempts: boundedInteger(options.maximumAttempts, 1, 10) }),
                ...(request.compactDecoder === undefined ? {} : { acceptCompactResult: true }),
                ...(request.packedDecoder === undefined ? {} : { acceptPackedResult: true }),
                ...(options.signal === undefined ? {} : { signal: options.signal }),
            });
        if (result.applicationHead === undefined)
            throw new Error("RiffDB driver omitted the query frontier");
        let value;
        if (result.packed !== undefined) {
            if (request.packedDecoder === undefined || result.value !== undefined || result.compact !== undefined)
                throw new Error("RiffDB driver returned an unexpected packed result");
            value = request.packedDecoder(result.packed);
        }
        else if (result.compact !== undefined) {
            if (request.compactDecoder === undefined || result.value !== undefined)
                throw new Error("RiffDB driver returned an unexpected compact result");
            value = request.compactDecoder(result.compact);
        }
        else {
            const raw = requireDriverValue(result);
            const outcome = driverOutcome(raw);
            const resultSchema = request.resultSchemas[outcome];
            if (resultSchema === undefined)
                throw new Error("RiffDB driver returned an unknown query outcome");
            value = decodeDriverValue(raw, {
                kind: "record",
                fields: [
                    { name: "outcome", schema: { kind: "enum" } },
                    ...recordFields(resultSchema),
                ],
            });
        }
        return attachRecordToJson({
            identity: {
                contractLineage: request.contractLineage,
                contractVersion: request.contractVersion,
                contractBundleHash: request.contractBundleHash,
                moduleHash: request.moduleHash,
                queryName: request.queryName,
                planHash: request.planHash,
            },
            value,
            applicationHead: result.applicationHead,
            disposition: result.disposition ?? "page",
            ...(result.cursor === undefined ? {} : { nextCursor: result.cursor }),
        });
    }
    async executeCommand(request, attemptBudget, options) {
        validateIdentity(request);
        const native = getNativeBackend(this.driver);
        const encodedInput = encodeDriverRecord(request.input, request.inputSchema);
        const attempts = boundedInteger(attemptBudget, 1, 10);
        const result = native !== undefined
            ? await native.executeCommand({
                contractLineage: request.contractLineage,
                contractVersion: BigInt(request.contractVersion),
                commandName: request.commandName,
                planHash: request.planHash,
                input: encodedInput,
                ...(request.byIdentity === true ? { byIdentity: true } : {}),
                maximumAttempts: attempts,
                ...(options?.deadlineMillis === undefined ? {} : { deadlineMillis: options.deadlineMillis }),
                ...(options?.signal === undefined ? {} : { signal: options.signal }),
            })
            : await this.driver.invoke(requireDriverOperation(request.driverOperation), encodedInput, {
                maximumAttempts: attempts,
                ...(options?.deadlineMillis === undefined ? {} : { deadlineMillis: options.deadlineMillis }),
                ...(options?.signal === undefined ? {} : { signal: options.signal }),
            });
        return decodeDriverCommandResult(request, requireDriverValue(result), result.applicationHead, result.cursor, result.replayed);
    }
    async executeVectorInspection(request, options = {}) {
        validateIdentity(request);
        const native = getNativeBackend(this.driver);
        const partition = encodeDriverValue(request.partition, request.partitionSchema);
        const limit = boundedInteger(request.limit, 1, 500);
        const result = native !== undefined
            ? await native.executeVectorInspection({
                contractLineage: request.contractLineage,
                contractVersion: BigInt(request.contractVersion),
                contractBundleHash: request.contractBundleHash,
                entityName: request.entity,
                fieldName: request.field,
                kind: request.inspectionKind,
                partition,
                limit,
                ...(options.cursor === undefined ? {} : { cursor: options.cursor }),
            })
            : await this.driver.invoke(requireDriverOperation(request.driverOperation), {
                partition,
                limit: { type: "u64", value: BigInt(limit).toString() },
            }, { ...(options.cursor === undefined ? {} : { cursor: options.cursor }) });
        const value = decodeDriverVectorInspection(requireDriverValue(result));
        return attachRecordToJson({
            value,
            ...(result.applicationHead === undefined ? {} : { applicationHead: result.applicationHead }),
            ...(result.cursor === undefined ? {} : { nextCursor: result.cursor }),
        });
    }
    async executeCommandBatch(request, inputs, concurrency, checkpoint, attemptBudget) {
        validateIdentity(request);
        const native = getNativeBackend(this.driver);
        const encodedItems = inputs.map((input) => encodeDriverRecord(input, request.inputSchema));
        const attempts = boundedInteger(attemptBudget, 1, 10);
        const result = native !== undefined
            ? await native.executeCommandBatch({
                contractLineage: request.contractLineage,
                contractVersion: BigInt(request.contractVersion),
                commandName: request.commandName,
                planHash: request.planHash,
                items: encodedItems,
                concurrency,
                checkpoint,
                maximumAttempts: attempts,
            })
            : await this.driver.batch(requireDriverOperation(request.driverOperation), encodedItems, concurrency, checkpoint, { maximumAttempts: attempts });
        return {
            checkpoint: result.checkpoint,
            items: result.items.map((item) => item.result === undefined
                ? { index: item.index, ...(item.error === undefined ? {} : { error: item.error }) }
                : {
                    index: item.index,
                    result: decodeDriverCommandResult(request, item.result.value, item.result.commitSequence, item.result.outcomeUri, item.result.replayed),
                }),
        };
    }
    async *consumeEventStream(request, options = {}) {
        validateDriverReactiveRequest(request);
        const batchLimit = boundedInteger(options.batchLimit ?? 1, 1, 64);
        const inFlightLimit = boundedInteger(options.inFlightLimit ?? 16, 1, 64);
        const leaseSeconds = boundedInteger(options.leaseSeconds ?? 60, 5, 900);
        const maximumWaitMs = boundedInteger(options.maximumWaitMs ?? 30_000, 0, 30_000);
        const native = getNativeBackend(this.driver);
        while (options.signal?.aborted !== true) {
            const input = reactiveDriverInput(request);
            input.batch_limit = driverU64(BigInt(batchLimit));
            input.in_flight_limit = driverU64(BigInt(inFlightLimit));
            input.lease_seconds = driverU64(BigInt(leaseSeconds));
            const result = native !== undefined
                ? await native.executeReactive({
                    action: "stream_next",
                    reactiveModuleHash: request.reactiveModuleHash,
                    operationName: request.operationName,
                    consumerName: request.consumerName,
                    input,
                    deadlineMillis: Math.max(1, maximumWaitMs),
                    ...(options.signal === undefined ? {} : { signal: options.signal }),
                })
                : await this.driver[invokeReactiveNext](requireReactiveDriverOperation(request, "next"), input, { deadlineMillis: Math.max(1, maximumWaitMs), ...(options.signal === undefined ? {} : { signal: options.signal }) });
            yield decodeDriverEventBatch(requireDriverValue(result));
        }
    }
    /** Acknowledges one delivery: a batch of one (ADR-0421). */
    async acknowledgeEvent(request, delivery) {
        return singleAcknowledgement(await this.acknowledgeEvents(request, [delivery]));
    }
    /**
     * Acknowledges 1 to 64 deliveries of this consumer in one request, in
     * strictly ascending event order as a pull returns them (ADR-0421).
     * Returns one answer per delivery, in order.
     */
    async acknowledgeEvents(request, deliveries) {
        const batch = acknowledgementBatch(deliveries);
        const input = reactiveDriverInput(request);
        input.leases = {
            type: "list",
            value: batch.leases.map((lease) => ({
                type: "record",
                value: {
                    event_id: { type: "string", value: lease.eventId },
                    lease_token: { type: "string", value: expectBoundedString(lease.leaseToken, 16_384) },
                },
            })),
        };
        input.history_incarnation = driverU64(batch.historyIncarnation);
        const native = getNativeBackend(this.driver);
        const result = native !== undefined
            ? await native.executeReactive({
                action: "stream_ack",
                reactiveModuleHash: request.reactiveModuleHash,
                operationName: request.operationName,
                consumerName: request.consumerName,
                input,
            })
            : await this.driver.invoke(requireReactiveDriverOperation(request, "ack"), input);
        const answers = driverRecord(requireDriverValue(result));
        const list = requiredDriverField(answers, "acknowledgements");
        if (list.type !== "list" || Object.keys(answers).length !== 1) {
            throw new Error("invalid RiffDB driver mutation result");
        }
        return decodeAcknowledgements(list.value.map((value) => {
            const answer = driverRecord(value);
            const eventId = requiredDriverField(answer, "event_id");
            return {
                eventId: eventId.type === "string" ? eventId.value : undefined,
                result: decodeDriverMutationResult(requiredDriverField(answer, "result")),
            };
        }), batch.leases);
    }
    async negativeAcknowledgeEvent(request, delivery, retryDelayMs = 0) {
        const delay = boundedInteger(retryDelayMs, 0, 300_000);
        return this.mutateDriverLease("nack", request, delivery, BigInt(delay) * 1000000n);
    }
    async seekEventConsumer(request, checkpoint) {
        const input = reactiveDriverInput(request);
        input.checkpoint = { type: "string", value: expectBoundedString(checkpoint, 256) };
        const native = getNativeBackend(this.driver);
        const result = native !== undefined
            ? await native.executeReactive({
                action: "stream_seek",
                reactiveModuleHash: request.reactiveModuleHash,
                operationName: request.operationName,
                consumerName: request.consumerName,
                input,
            })
            : await this.driver.invoke(requireReactiveDriverOperation(request, "seek"), input);
        return decodeDriverMutationResult(requireDriverValue(result));
    }
    async eventConsumerStatus(request) {
        const input = reactiveDriverInput(request);
        const native = getNativeBackend(this.driver);
        const result = native !== undefined
            ? await native.executeReactive({
                action: "stream_status",
                reactiveModuleHash: request.reactiveModuleHash,
                operationName: request.operationName,
                consumerName: request.consumerName,
                input,
            })
            : await this.driver.invoke(requireReactiveDriverOperation(request, "status"), input);
        const value = requireDriverValue(result);
        return value.type === "null" ? undefined : decodeDriverConsumerStatus(value);
    }
    async consumeContextualSubscription(request, maximumWaitMs = 30_000, signal) {
        const wait = boundedInteger(maximumWaitMs, 0, 30_000);
        const input = reactiveDriverInput(request);
        const native = getNativeBackend(this.driver);
        const result = native !== undefined
            ? await native.executeReactive({
                action: "subscription_next",
                reactiveModuleHash: request.reactiveModuleHash,
                operationName: request.operationName,
                consumerName: request.consumerName,
                input,
                deadlineMillis: Math.max(1, wait),
                ...(signal === undefined ? {} : { signal }),
            })
            : await this.driver[invokeReactiveNext](requireReactiveDriverOperation(request, "next"), input, { deadlineMillis: Math.max(1, wait), ...(signal === undefined ? {} : { signal }) });
        return decodeDriverContextualBatch(requireDriverValue(result));
    }
    async acknowledgeContextualItem(request, item) {
        return this.mutateDriverLease("ack", request, item.delivery, undefined, true);
    }
    async negativeAcknowledgeContextualItem(request, item, retryDelayMs = 0) {
        const delay = boundedInteger(retryDelayMs, 0, 300_000);
        return this.mutateDriverLease("nack", request, item.delivery, BigInt(delay) * 1000000n, true);
    }
    async contextualSubscriptionStatus(request) {
        const native = getNativeBackend(this.driver);
        if (native !== undefined) {
            const result = await native.executeReactive({
                action: "subscription_status",
                reactiveModuleHash: request.reactiveModuleHash,
                operationName: request.operationName,
                consumerName: request.consumerName,
                input: reactiveDriverInput(request),
            });
            const value = requireDriverValue(result);
            return value.type === "null" ? undefined : decodeDriverConsumerStatus(value);
        }
        return this.eventConsumerStatus(request);
    }
    async executeContextualReaction(request, reaction, command) {
        validateIdentity(command);
        if (reaction.commandName !== command.commandName) {
            throw new Error("contextual reaction command identity mismatch");
        }
        const action = `react_${snakeDriverAction(reaction.name)}`;
        const input = reactiveDriverInput(request);
        input.causation_token = { type: "string", value: expectBoundedString(reaction.causationToken, 16_384) };
        input.input = encodeDriverValue(command.input, command.inputSchema);
        const native = getNativeBackend(this.driver);
        const result = native !== undefined
            ? await native.executeReactive({
                action: "subscription_react",
                reactiveModuleHash: request.reactiveModuleHash,
                operationName: request.operationName,
                consumerName: request.consumerName,
                input,
                contractVersion: BigInt(command.contractVersion),
                reactionName: reaction.name,
                reactionCommandName: reaction.commandName,
                reactionCommandId: reaction.commandId,
                causationToken: reaction.causationToken,
            })
            : await this.driver.invoke(requireReactiveDriverOperation(request, action), input);
        return decodeDriverCommandResult(command, requireDriverValue(result), result.applicationHead, result.cursor, result.replayed);
    }
    async *watchNamedQuery(request) {
        validateDriverReactiveRequest(request);
        const native = getNativeBackend(this.driver);
        let cursor = request.cursor;
        while (request.signal?.aborted !== true) {
            const input = reactiveDriverInput(request);
            if (cursor !== undefined)
                input.cursor = { type: "string", value: expectBoundedString(cursor, 16_384) };
            const result = native !== undefined
                ? await native.executeReactive({
                    action: "watch_next",
                    reactiveModuleHash: request.reactiveModuleHash,
                    operationName: request.operationName,
                    input,
                    ...(cursor === undefined ? {} : { cursor }),
                    ...(request.signal === undefined ? {} : { signal: request.signal }),
                })
                : await this.driver.invoke(requireReactiveDriverOperation(request, "watch"), input, { ...(cursor === undefined ? {} : { cursor }), ...(request.signal === undefined ? {} : { signal: request.signal }) });
            const update = decodeDriverLiveUpdate(requireDriverValue(result), result.applicationHead, result.cursor);
            yield update;
            if (update.type === "terminal")
                return;
            cursor = update.cursor;
        }
    }
    // Stream `ack` carries a batch (`acknowledgeEvents`); contextual `ack`
    // and every `nack` carry one lease.
    async mutateDriverLease(action, request, delivery, retryDelayNanos, contextual = false) {
        const input = reactiveDriverInput(request);
        input.event_id = { type: "string", value: expectBoundedString(delivery.eventId, 256) };
        input.lease_token = { type: "string", value: expectBoundedString(delivery.leaseToken, 16_384) };
        input.history_incarnation = driverU64(delivery.historyIncarnation);
        if (action === "nack")
            input.retry_delay_nanos = driverU64(retryDelayNanos ?? 0n);
        const native = getNativeBackend(this.driver);
        const result = native !== undefined
            ? await native.executeReactive({
                action: `${contextual ? "subscription" : "stream"}_${action}`,
                reactiveModuleHash: request.reactiveModuleHash,
                operationName: request.operationName,
                consumerName: request.consumerName,
                input,
            })
            : await this.driver.invoke(requireReactiveDriverOperation(request, action), input);
        return decodeDriverMutationResult(requireDriverValue(result));
    }
}
for (const methodName of [
    "executeNamedQuery",
    "executeCommand",
    "executeVectorInspection",
    "executeCommandBatch",
    "consumeEventStream",
    "acknowledgeEvent",
    "acknowledgeEvents",
    "negativeAcknowledgeEvent",
    "seekEventConsumer",
    "eventConsumerStatus",
    "consumeContextualSubscription",
    "acknowledgeContextualItem",
    "negativeAcknowledgeContextualItem",
    "contextualSubscriptionStatus",
    "executeContextualReaction",
    "watchNamedQuery",
]) {
    Object.defineProperty(DriverApplicationTransport.prototype, methodName, {
        configurable: true,
        writable: true,
        value(...args) {
            const adapter = new DriverGeneratedApplicationTransport(this);
            const fn = adapter[methodName];
            return fn.apply(adapter, args);
        },
    });
}
// ADR-0454: attach direct in-process Rust N-API transport support while keeping
// `driver.ts` free of remote/credential surfaces.
Object.defineProperty(DriverApplicationTransport, "connectDirect", {
    configurable: true,
    writable: true,
    value(options) {
        return connectDirectNativeTransport(options);
    },
});
const originalConnectFromEnv = DriverApplicationTransport.connectFromEnv;
Object.defineProperty(DriverApplicationTransport, "connectFromEnv", {
    configurable: true,
    writable: true,
    value(options = {}) {
        const direct = resolveDirectOptionsFromEnv(options);
        if (direct !== undefined) {
            return connectDirectNativeTransport(direct);
        }
        return originalConnectFromEnv.call(DriverApplicationTransport, options);
    },
});
function validateDriverReactiveRequest(value) {
    if (!HASH.test(value.reactiveModuleHash) || !SYMBOL.test(value.operationName)) {
        throw new Error("invalid generated reactive operation identity");
    }
    if (value.parameterSchema.kind !== "record") {
        throw new Error("invalid generated reactive parameter schema");
    }
    if (value.consumerName !== undefined)
        expectSymbol(value.consumerName);
    if (value.driverOperations === undefined || Object.keys(value.driverOperations).length < 1
        || Object.keys(value.driverOperations).length > 16) {
        throw new Error("generated reactive binding has no driver operation identities");
    }
    for (const [action, operation] of Object.entries(value.driverOperations)) {
        if (!/^[a-z][a-z0-9_]{0,127}$/.test(action))
            throw new Error("invalid generated reactive action");
        requireDriverOperation(operation);
    }
}
function requireReactiveDriverOperation(request, action) {
    const operation = request.driverOperations?.[action];
    if (operation === undefined)
        throw new Error("generated reactive binding has no driver action identity");
    return requireDriverOperation(operation);
}
function reactiveDriverInput(request) {
    const input = {
        parameters: encodeDriverValue(request.parameters, request.parameterSchema),
    };
    if (request.consumerName !== undefined) {
        input.consumer_name = { type: "string", value: expectSymbol(request.consumerName) };
    }
    return input;
}
function driverU64(value) {
    if (value < 0n || value > (1n << 64n) - 1n)
        throw new Error("invalid generated RiffDB u64 value");
    return { type: "u64", value: value.toString() };
}
function decodeDriverMutationResult(value) {
    if (value.type !== "enum" || ![
        "applied", "already_resolved", "state_changed", "not_found", "outstanding_lease",
        "stale_lease", "lease_expired",
    ].includes(value.value)) {
        throw new Error("invalid RiffDB driver mutation result");
    }
    return value.value;
}
function decodeDriverConsumerStatus(value) {
    const status = driverRecord(value);
    if (status.kind !== undefined) {
        const kind = driverEnum(status.kind);
        if (kind === "protected") {
            const historyIncarnation = driverPositiveU64(requiredDriverField(status, "history_incarnation"));
            const rawCursor = requiredDriverField(status, "progress_cursor");
            let progressCursor;
            if (rawCursor.type === "bytes") {
                if (rawCursor.value.length < 1 || rawCursor.value.length > 512) {
                    throw new Error("invalid RiffDB driver consumer status");
                }
                progressCursor = rawCursor.value;
            }
            else if (rawCursor.type === "string") {
                progressCursor = expectBoundedString(rawCursor.value, 512);
                if (progressCursor.length < 1) {
                    throw new Error("invalid RiffDB driver consumer status");
                }
            }
            else {
                throw new Error("invalid RiffDB driver consumer status");
            }
            return {
                kind: "protected",
                revision: 0n,
                checkpoint: progressCursor,
                progressCursor,
                historyIncarnation,
                liveLeases: 0,
                retries: 0,
                deadLetters: 0,
            };
        }
        if (kind !== "exact") {
            throw new Error("invalid RiffDB driver consumer status");
        }
    }
    return {
        revision: driverPositiveU64(requiredDriverField(status, "revision")),
        checkpoint: driverString(requiredDriverField(status, "checkpoint"), 256),
        historyIncarnation: driverPositiveU64(requiredDriverField(status, "history_incarnation")),
        liveLeases: driverBoundedU32(requiredDriverField(status, "live_leases")),
        retries: driverBoundedU32(requiredDriverField(status, "retries")),
        deadLetters: driverBoundedU32(requiredDriverField(status, "dead_letters")),
    };
}
function decodeDriverEventBatch(value) {
    const batch = driverRecord(value);
    const events = driverList(requiredDriverField(batch, "events")).map(decodeDriverDelivery);
    const timedOut = requiredDriverField(batch, "wait_timed_out");
    if (timedOut.type !== "bool")
        throw new Error("invalid RiffDB driver event batch");
    return {
        events,
        waitTimedOut: timedOut.value,
        status: decodeDriverConsumerStatus(requiredDriverField(batch, "status")),
    };
}
function decodeDriverDelivery(value) {
    const delivery = driverRecord(value);
    const eventName = driverEnum(requiredDriverField(delivery, "event_name"));
    const fields = driverRecord(requiredDriverField(delivery, "fields"));
    const expiration = requiredDriverField(delivery, "expires_at");
    if (expiration.type !== "timestamp")
        throw new Error("invalid RiffDB driver event lease");
    return {
        eventId: driverString(requiredDriverField(delivery, "event_id"), 256),
        event: { type: eventName, ...decodeDriverDynamicRecord(fields) },
        attempt: driverBoundedU32(requiredDriverField(delivery, "attempt")),
        leaseToken: driverString(requiredDriverField(delivery, "lease_token"), 16_384),
        expiresAt: `${expiration.value.seconds}.${String(expiration.value.nanos).padStart(9, "0")}`,
        historyIncarnation: driverPositiveU64(requiredDriverField(delivery, "history_incarnation")),
    };
}
function decodeDriverContextualBatch(value) {
    const batch = driverRecord(value);
    const timedOut = requiredDriverField(batch, "wait_timed_out");
    if (timedOut.type !== "bool")
        throw new Error("invalid RiffDB driver contextual batch");
    return {
        items: driverList(requiredDriverField(batch, "items")).map((raw) => {
            const item = driverRecord(raw);
            return {
                delivery: decodeDriverDelivery(requiredDriverField(item, "delivery")),
                contextHead: driverPositiveU64(requiredDriverField(item, "context_head")),
                hydrations: driverList(requiredDriverField(item, "hydrations")).map((rawHydration) => {
                    const hydration = driverRecord(rawHydration);
                    const fields = {};
                    for (const [name, field] of Object.entries(hydration)) {
                        if (name !== "name" && name !== "outcome")
                            fields[name] = decodeDriverDynamic(field);
                    }
                    return {
                        name: driverString(requiredDriverField(hydration, "name"), 256),
                        outcome: driverEnum(requiredDriverField(hydration, "outcome")),
                        fields,
                    };
                }),
                availableReactions: driverList(requiredDriverField(item, "available_reactions")).map((rawReaction) => {
                    const reaction = driverRecord(rawReaction);
                    return {
                        name: driverString(requiredDriverField(reaction, "name"), 256),
                        commandName: driverString(requiredDriverField(reaction, "command_name"), 256),
                        commandId: driverBoundedU32(requiredDriverField(reaction, "command_id")),
                        causationToken: driverString(requiredDriverField(reaction, "causation_token"), 16_384),
                    };
                }),
            };
        }),
        waitTimedOut: timedOut.value,
        status: decodeDriverConsumerStatus(requiredDriverField(batch, "status")),
    };
}
function decodeDriverLiveUpdate(value, applicationHead, responseCursor) {
    const update = driverRecord(value);
    const kind = driverEnum(requiredDriverField(update, "kind"));
    if (kind === "terminal") {
        const reason = driverEnum(requiredDriverField(update, "reason"));
        const frontier = requiredDriverField(update, "last_frontier");
        if (frontier.type === "null")
            return { type: "terminal", reason };
        const record = driverRecord(frontier);
        return {
            type: "terminal",
            reason,
            lastApplicationHead: driverNonnegativeU64(requiredDriverField(record, "application_head")),
            historyIncarnation: driverPositiveU64(requiredDriverField(record, "history_incarnation")),
        };
    }
    const checkpoint = driverRecord(requiredDriverField(update, "checkpoint"));
    const cursor = driverString(requiredDriverField(checkpoint, "cursor"), 16_384);
    const head = driverNonnegativeU64(requiredDriverField(checkpoint, "application_head"));
    const history = driverPositiveU64(requiredDriverField(checkpoint, "history_incarnation"));
    if (applicationHead !== head || responseCursor !== cursor) {
        throw new Error("RiffDB driver live frontier is inconsistent");
    }
    if (kind === "snapshot") {
        return { type: "snapshot", value: decodeDriverDynamic(requiredDriverField(update, "result")), cursor, applicationHead: head, historyIncarnation: history };
    }
    if (kind === "reset") {
        return { type: "reset", reason: driverEnum(requiredDriverField(update, "reason")), value: decodeDriverDynamic(requiredDriverField(update, "result")), cursor, applicationHead: head, historyIncarnation: history };
    }
    if (kind === "checkpoint") {
        return { type: "checkpoint", cursor, applicationHead: head, historyIncarnation: history };
    }
    if (kind !== "patch")
        throw new Error("invalid RiffDB driver live update");
    return {
        type: "patch",
        resultField: driverString(requiredDriverField(update, "result_field"), 256),
        operations: driverList(requiredDriverField(update, "operations")).map(decodeDriverPatchOperation),
        cursor,
        applicationHead: head,
        historyIncarnation: history,
    };
}
function decodeDriverPatchOperation(value) {
    const operation = driverRecord(value);
    const kind = driverEnum(requiredDriverField(operation, "operation"));
    if (kind === "insert" || kind === "replace") {
        const record = decodeDriverDynamic(requiredDriverField(operation, "record"));
        if (!isPlainRecord(record))
            throw new Error("invalid RiffDB driver live record");
        return { type: kind, index: driverBoundedU32(requiredDriverField(operation, "index")), record };
    }
    const key = decodeDriverDynamic(requiredDriverField(operation, "key"));
    if (!isPlainRecord(key))
        throw new Error("invalid RiffDB driver live key");
    if (kind === "remove") {
        return { type: "remove", index: driverBoundedU32(requiredDriverField(operation, "index")), key };
    }
    if (kind === "move") {
        return { type: "move", from: driverBoundedU32(requiredDriverField(operation, "from")), to: driverBoundedU32(requiredDriverField(operation, "to")), key };
    }
    throw new Error("invalid RiffDB driver live patch operation");
}
function decodeDriverDynamic(value) {
    switch (value.type) {
        case "null": return null;
        case "bool": return value.value;
        case "i64":
        case "u64": return BigInt(value.value);
        case "string":
        case "uuid":
        case "enum": return value.value;
        case "bytes": return Uint8Array.from(Buffer.from(value.value, "base64"));
        case "date": return Number(value.value);
        case "timestamp": return { seconds: BigInt(value.value.seconds), nanos: value.value.nanos };
        case "decimal": {
            if (value.value.precision === undefined)
                throw new Error("invalid RiffDB driver decimal");
            return { coefficientTwosComplement: Uint8Array.from(Buffer.from(value.value.coefficient, "base64")), scale: value.value.scale, precision: value.value.precision };
        }
        case "money": {
            if (value.value.amount.precision === undefined)
                throw new Error("invalid RiffDB driver money");
            return { currency: value.value.currency, amount: { coefficientTwosComplement: Uint8Array.from(Buffer.from(value.value.amount.coefficient, "base64")), scale: value.value.amount.scale, precision: value.value.amount.precision } };
        }
        case "vector": return decodeVectorBits(value.value.component_bits, value.value.component_bits.length);
        case "list": return value.value.map(decodeDriverDynamic);
        case "record": return decodeDriverDynamicRecord(value.value);
    }
}
function decodeDriverDynamicRecord(value) {
    return Object.fromEntries(Object.entries(value).map(([name, field]) => [name, decodeDriverDynamic(field)]));
}
function driverRecord(value) {
    if (value.type !== "record")
        throw new Error("invalid RiffDB driver record");
    return value.value;
}
function driverList(value) {
    if (value.type !== "list")
        throw new Error("invalid RiffDB driver list");
    return value.value;
}
function requiredDriverField(value, name) {
    const field = value[name];
    if (field === undefined)
        throw new Error("RiffDB driver result is missing a field");
    return field;
}
function driverPositiveU64(value) {
    if (value.type !== "u64")
        throw new Error("invalid RiffDB driver u64");
    const parsed = BigInt(value.value);
    if (parsed < 1n || parsed > (1n << 64n) - 1n)
        throw new Error("invalid RiffDB driver u64");
    return parsed;
}
function driverNonnegativeU64(value) {
    if (value.type !== "u64")
        throw new Error("invalid RiffDB driver u64");
    const parsed = BigInt(value.value);
    if (parsed < 0n || parsed > (1n << 64n) - 1n)
        throw new Error("invalid RiffDB driver u64");
    return parsed;
}
function driverBoundedU32(value) {
    if (value.type !== "u64")
        throw new Error("invalid RiffDB driver u32");
    const parsed = BigInt(value.value);
    if (parsed < 0n)
        throw new Error("invalid RiffDB driver u32");
    if (parsed > 4294967295n)
        throw new Error("invalid RiffDB driver u32");
    return Number(parsed);
}
function driverString(value, maximum) {
    if (value.type !== "string")
        throw new Error("invalid RiffDB driver string");
    return expectBoundedString(value.value, maximum);
}
function driverEnum(value) {
    if (value.type !== "enum")
        throw new Error("invalid RiffDB driver enum");
    return expectSymbol(value.value);
}
function snakeDriverAction(value) {
    const result = value.replace(/([a-z0-9])([A-Z])/g, "$1_$2").replace(/[^A-Za-z0-9]+/g, "_").toLowerCase();
    if (!/^[a-z][a-z0-9_]{0,127}$/.test(result))
        throw new Error("invalid contextual reaction identity");
    return result;
}
function isPlainRecord(value) {
    return typeof value === "object" && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}
function requireDriverOperation(operation) {
    if (operation === undefined)
        throw new Error("generated RiffDB binding has no driver operation identity");
    return operation;
}
function encodeDriverRecord(value, schema) {
    if (schema.kind !== "record")
        throw new Error("invalid generated RiffDB record schema");
    const encoded = encodeDriverValue(value, schema);
    if (encoded.type !== "record")
        throw new Error("invalid generated RiffDB record");
    return encoded.value;
}
function encodeDriverValue(value, schema, budgetPath) {
    if (schema.kind === "optional") {
        return value === null || value === undefined ? { type: "null" } : encodeDriverValue(value, schema.value, budgetPath);
    }
    if (schema.kind === "patch") {
        const input = exactObject(value);
        const keys = Object.keys(input);
        if (input.op === "keep" || input.op === "clear") {
            if (keys.length !== 1)
                throw new Error("invalid generated RiffDB patch input");
            return { type: "record", value: { op: { type: "string", value: input.op } } };
        }
        if (input.op === "set") {
            if (keys.length !== 2 || !Object.prototype.hasOwnProperty.call(input, "value") || input.value === undefined) {
                throw new Error("invalid generated RiffDB patch input");
            }
            return {
                type: "record",
                value: {
                    op: { type: "string", value: "set" },
                    value: encodeDriverValue(input.value, schema.value, budgetPath),
                },
            };
        }
        throw new Error("invalid generated RiffDB patch input");
    }
    if (schema.kind === "list") {
        if (!Array.isArray(value)
            || value.length < (schema.minimum ?? 0)
            || value.length > (schema.maximum ?? 4_096)) {
            if (budgetPath !== undefined)
                throw new InputBudgetError("collection_count", budgetPath);
            throw new Error("invalid generated RiffDB list input");
        }
        const encoded = value.map((item, index) => encodeDriverValue(item, schema.value, budgetPath === undefined ? undefined : { ...budgetPath, index }));
        if (schema.aggregateCanonicalElementBytes !== undefined) {
            let aggregate = 0;
            for (const item of value) {
                aggregate += canonicalValueEncodedLength(item, schema.value);
                if (!Number.isSafeInteger(aggregate) || aggregate > schema.aggregateCanonicalElementBytes) {
                    if (budgetPath !== undefined)
                        throw new InputBudgetError("aggregate_canonical_element_bytes", budgetPath);
                    throw new Error("invalid generated RiffDB input");
                }
            }
        }
        return { type: "list", value: encoded };
    }
    if (schema.kind === "record") {
        const input = exactObject(value);
        const fields = new Map(schema.fields.map((field) => [field.name, field]));
        if (Object.keys(input).some((name) => !fields.has(name)))
            throw new Error("invalid generated RiffDB record input");
        const output = {};
        for (const [name, field] of fields) {
            const fieldSchema = field.schema;
            const fieldValue = input[name];
            // An omitted optional value, or an omitted parameter with a compiled
            // default, stays off the wire; the server supplies null or the default.
            if (fieldValue === undefined && (fieldSchema.kind === "optional" || field.defaulted === true))
                continue;
            if (fieldValue === undefined)
                throw new Error("generated RiffDB input is missing a field");
            const childPath = budgetPath === undefined
                ? (fieldSchema.kind === "list" && fieldSchema.aggregateCanonicalElementBytes !== undefined
                    ? { collection: name }
                    : undefined)
                : { ...budgetPath, leaf: name };
            output[name] = encodeDriverValue(fieldValue, fieldSchema, childPath);
        }
        return { type: "record", value: output };
    }
    switch (schema.kind) {
        case "bool":
            if (typeof value !== "boolean")
                throw new Error("invalid generated RiffDB bool input");
            return { type: "bool", value };
        case "i64": {
            const parsed = coerceI64Input(value, "invalid generated RiffDB i64 input");
            return { type: "i64", value: parsed.toString() };
        }
        case "u64": {
            const parsed = coerceU64Input(value, "invalid generated RiffDB u64 input");
            return { type: "u64", value: parsed.toString() };
        }
        case "string": {
            const string = expectBoundedString(value, 1_048_576);
            if (schema.maximumBytes !== undefined && new TextEncoder().encode(string).length > schema.maximumBytes && budgetPath !== undefined) {
                throw new InputBudgetError("individual_value_bytes", budgetPath);
            }
            return { type: "string", value: string };
        }
        case "cursor": return { type: "string", value: expectBoundedString(value, 1_048_576) };
        case "uuid":
            if (typeof value !== "string" || !UUID.test(value))
                throw new Error("invalid generated RiffDB UUID input");
            return { type: "uuid", value };
        case "enum": return { type: "enum", value: expectSymbol(value) };
        case "bytes":
            if (!(value instanceof Uint8Array) || value.byteLength > 1_048_576)
                throw new Error("invalid generated RiffDB bytes input");
            if (schema.maximumBytes !== undefined && value.byteLength > schema.maximumBytes && budgetPath !== undefined) {
                throw new InputBudgetError("individual_value_bytes", budgetPath);
            }
            return { type: "bytes", value: Buffer.from(value).toString("base64") };
        case "date":
            if (!Number.isInteger(value) || value < -2_147_483_648 || value > 2_147_483_647)
                throw new Error("invalid generated RiffDB date input");
            return { type: "date", value: String(value) };
        case "timestamp": {
            const timestamp = coerceTimestampInput(value, "invalid generated RiffDB timestamp input");
            return { type: "timestamp", value: { seconds: timestamp.seconds.toString(), nanos: timestamp.nanos } };
        }
        case "decimal": return { type: "decimal", value: encodeDriverDecimal(value, schema) };
        case "money": {
            const money = exactObject(value);
            const currency = expectCurrency(money.currency);
            if (currency !== schema.currency)
                throw new Error("generated RiffDB money currency does not match");
            return { type: "money", value: { currency, amount: encodeDriverDecimal(money.amount, schema) } };
        }
        case "vector": return {
            type: "vector",
            value: { component_bits: encodeVectorBits(value, schema.dimension) },
        };
        case "limit": return { type: "u64", value: String(boundedInteger(value, 1, limitMaximum(schema))) };
    }
}
function encodeDriverDecimal(value, schema) {
    const decimal = encodeDecimal(value);
    if (schema.precision === undefined || schema.scale === undefined || decimal.scale !== schema.scale
        || (decimal.precision !== undefined && decimal.precision !== schema.precision)) {
        throw new Error("generated RiffDB decimal does not match its schema");
    }
    return { coefficient: decimal.coefficient_twos_complement, precision: schema.precision, scale: schema.scale };
}
function driverOutcome(value) {
    if (value.type !== "record")
        throw new Error("RiffDB driver returned a non-record application result");
    const outcome = value.value.outcome;
    if (outcome?.type !== "enum")
        throw new Error("RiffDB driver returned no declared outcome");
    return expectSymbol(outcome.value);
}
function requireDriverValue(result) {
    if (result.value === undefined || result.compact !== undefined) {
        throw new Error("RiffDB driver returned an unexpected compact result");
    }
    return result.value;
}
function decodeDriverVectorInspection(value) {
    if (value.type !== "record")
        throw new Error("RiffDB driver returned invalid vector inspection");
    const kindValue = value.value.kind;
    if (kindValue?.type !== "enum")
        throw new Error("RiffDB driver returned invalid vector inspection");
    const u64 = (name, optional = false) => {
        const field = value.value[name];
        if (optional && field?.type === "null")
            return null;
        if (field?.type !== "u64" || !/^(?:0|[1-9][0-9]*)$/.test(field.value))
            throw new Error("RiffDB driver returned invalid vector inspection");
        return BigInt(field.value);
    };
    const items = () => {
        const field = value.value.items;
        if (field?.type !== "list" || field.value.length > 500 || field.value.some((item) => item.type !== "record")) {
            throw new Error("RiffDB driver returned invalid vector inspection");
        }
        return field.value.map((item) => item.value);
    };
    switch (kindValue.value) {
        case "staleness_summary": {
            const breached = value.value.slo_breached;
            if (breached?.type !== "bool")
                throw new Error("RiffDB driver returned invalid vector inspection");
            return { kind: "staleness_summary", totalEntities: u64("total_entities"), staleCount: u64("stale_count"), staleEntityCountThreshold: u64("stale_entity_count_threshold"), sloBreached: breached.value };
        }
        case "model_version_summary":
            return { kind: "model_version_summary", currentCount: u64("current_count"), outdatedCount: u64("outdated_count") };
        case "stale_entities":
            return {
                kind: "stale_entities",
                items: items().map((item) => ({
                    entityKey: decodeDriverBytes(item.entity_key),
                    newestSourceWrite: decodeDriverU64(item.newest_source_write),
                    embeddingWrite: item.embedding_write?.type === "null" ? null : decodeDriverU64(item.embedding_write),
                })),
                observedFrontier: u64("observed_frontier", true),
            };
        case "outdated_model_entities":
            return {
                kind: "outdated_model_entities",
                items: items().map((item) => ({
                    entityKey: decodeDriverBytes(item.entity_key),
                    model: decodeDriverString(item.model),
                    modelVersion: decodeDriverString(item.model_version),
                    embeddingWrite: decodeDriverU64(item.embedding_write),
                })),
                observedFrontier: u64("observed_frontier", true),
            };
        default: throw new Error("RiffDB driver returned invalid vector inspection");
    }
}
function decodeDriverU64(value) {
    if (value?.type !== "u64" || !/^(?:0|[1-9][0-9]*)$/.test(value.value))
        throw new Error("RiffDB driver returned invalid vector inspection");
    return BigInt(value.value);
}
function decodeDriverString(value) {
    if (value?.type !== "string")
        throw new Error("RiffDB driver returned invalid vector inspection");
    return expectBoundedString(value.value, 256);
}
function decodeDriverBytes(value) {
    if (value?.type !== "bytes")
        throw new Error("RiffDB driver returned invalid vector inspection");
    const bytes = Uint8Array.from(Buffer.from(value.value, "base64"));
    if (bytes.byteLength < 1 || bytes.byteLength > 1_048_576)
        throw new Error("RiffDB driver returned invalid vector inspection");
    return bytes;
}
function decodePlainVectorInspection(value) {
    switch (value.kind) {
        case "staleness_summary":
            return { kind: value.kind, totalEntities: positiveOrZeroBigInt(value.total_entities), staleCount: positiveOrZeroBigInt(value.stale_count), staleEntityCountThreshold: positiveOrZeroBigInt(value.stale_entity_count_threshold), sloBreached: value.slo_breached === true };
        case "model_version_summary":
            return { kind: value.kind, currentCount: positiveOrZeroBigInt(value.current_count), outdatedCount: positiveOrZeroBigInt(value.outdated_count) };
        case "stale_entities":
            return { kind: value.kind, items: boundedPlainInspectionItems(value.items).map((item) => ({ entityKey: lowerHexBytes(item.entity_key), newestSourceWrite: positiveBigInt(item.newest_source_write), embeddingWrite: item.embedding_write === null ? null : positiveBigInt(item.embedding_write) })), observedFrontier: value.observed_frontier === null ? null : positiveBigInt(value.observed_frontier) };
        case "outdated_model_entities":
            return { kind: value.kind, items: boundedPlainInspectionItems(value.items).map((item) => ({ entityKey: lowerHexBytes(item.entity_key), model: expectBoundedString(item.model, 256), modelVersion: expectBoundedString(item.model_version, 256), embeddingWrite: positiveBigInt(item.embedding_write) })), observedFrontier: value.observed_frontier === null ? null : positiveBigInt(value.observed_frontier) };
        default: throw new Error("RiffDB CLI returned invalid vector inspection");
    }
}
function boundedPlainInspectionItems(value) {
    if (!Array.isArray(value) || value.length > 500)
        throw new Error("RiffDB CLI returned invalid vector inspection");
    return value.map(exactObject);
}
function positiveOrZeroBigInt(value) {
    if (typeof value !== "string" || !/^(?:0|[1-9][0-9]*)$/.test(value))
        throw new Error("invalid nonnegative integer");
    return BigInt(value);
}
function lowerHexBytes(value) {
    const text = expectBoundedString(value, 2_097_152);
    if (text.length < 2 || text.length % 2 !== 0 || !/^[0-9a-f]+$/.test(text))
        throw new Error("invalid lower-hex bytes");
    return Uint8Array.from(text.match(/../g).map((byte) => Number.parseInt(byte, 16)));
}
function decodeDriverCommandResult(request, value, commitSequence, outcomeUri, replayed) {
    const outcome = driverOutcome(value);
    const schema = request.outcomeSchemas[outcome];
    if (schema === undefined)
        throw new Error("RiffDB driver returned an unknown command outcome");
    return attachRecordToJson({
        outcome: decodeDriverValue(value, {
            kind: "record",
            fields: [{ name: "outcome", schema: { kind: "enum" } }, ...recordFields(schema)],
        }),
        contractVersion: request.contractVersion,
        planHash: request.planHash,
        replayed,
        ...(commitSequence === undefined ? {} : { commitSequence }),
        ...(outcomeUri === undefined ? {} : { outcomeUri }),
    });
}
function decodeDriverValue(value, schema) {
    if (schema.kind === "optional")
        return value.type === "null" ? null : decodeDriverValue(value, schema.value);
    if (schema.kind === "patch")
        throw new Error("patch values are command inputs only");
    if (schema.kind === "list") {
        if (value.type !== "list"
            || value.value.length < (schema.minimum ?? 0)
            || value.value.length > (schema.maximum ?? 4_096)) {
            throw new Error("invalid RiffDB driver list result");
        }
        return value.value.map((item) => decodeDriverValue(item, schema.value));
    }
    if (schema.kind === "record") {
        if (value.type !== "record")
            throw new Error("invalid RiffDB driver record result");
        const allowed = new Set(schema.fields.map((field) => field.name));
        if (Object.keys(value.value).some((name) => !allowed.has(name)))
            throw new Error("invalid RiffDB driver record result");
        const output = {};
        for (const field of schema.fields) {
            const fieldValue = value.value[field.name];
            if (fieldValue === undefined && field.schema.kind === "optional") {
                output[field.name] = null;
                continue;
            }
            if (fieldValue === undefined)
                throw new Error("invalid RiffDB driver record result");
            output[field.name] = decodeDriverValue(fieldValue, field.schema);
        }
        return attachRecordToJson(output);
    }
    switch (schema.kind) {
        case "bool":
            if (value.type === "bool")
                return value.value;
            break;
        case "i64":
            if (value.type === "i64") {
                const parsed = BigInt(value.value);
                if (parsed >= -(1n << 63n) && parsed <= (1n << 63n) - 1n)
                    return parsed;
            }
            break;
        case "u64":
            if (value.type === "u64") {
                const parsed = BigInt(value.value);
                if (parsed >= 0n && parsed <= (1n << 64n) - 1n)
                    return parsed;
            }
            break;
        case "string":
        case "cursor":
            if (value.type === "string")
                return expectBoundedString(value.value, 1_048_576);
            break;
        case "uuid":
            if (value.type === "uuid" && UUID.test(value.value))
                return value.value;
            break;
        case "enum":
            if (value.type === "enum")
                return expectSymbol(value.value);
            break;
        case "bytes":
            if (value.type === "bytes")
                return Uint8Array.from(Buffer.from(value.value, "base64"));
            break;
        case "date":
            if (value.type === "date") {
                const parsed = Number(value.value);
                if (Number.isInteger(parsed) && parsed >= -2_147_483_648 && parsed <= 2_147_483_647)
                    return parsed;
            }
            break;
        case "timestamp":
            if (value.type === "timestamp")
                return createTimestampValue(BigInt(value.value.seconds), boundedInteger(value.value.nanos, 0, 999_999_999));
            break;
        case "decimal":
            if (value.type === "decimal")
                return decodeDriverDecimal(value.value, schema);
            break;
        case "money":
            if (value.type === "money" && value.value.currency === schema.currency)
                return attachMoneyToJson({ currency: value.value.currency, amount: decodeDriverDecimal(value.value.amount, schema) });
            break;
        case "vector":
            if (value.type === "vector")
                return decodeVectorBits(value.value.component_bits, schema.dimension);
            break;
        case "limit":
            if (value.type === "u64")
                return boundedInteger(Number(value.value), 1, limitMaximum(schema));
            break;
    }
    throw new Error("RiffDB driver result does not match the generated schema");
}
function decodeDriverDecimal(value, schema) {
    if (schema.precision === undefined || schema.scale === undefined
        || (value.precision !== undefined && value.precision !== null && value.precision !== schema.precision)
        || value.scale !== schema.scale)
        throw new Error("RiffDB driver decimal does not match its schema");
    const coefficient = Uint8Array.from(Buffer.from(value.coefficient, "base64"));
    if (coefficient.byteLength < 1 || coefficient.byteLength > 16)
        throw new Error("RiffDB driver decimal coefficient is invalid");
    return attachDecimalToJson({ coefficientTwosComplement: coefficient, precision: schema.precision, scale: schema.scale });
}
function decodeTypedCommandResult(result, request) {
    const planHash = expectHash(result.plan_hash);
    if (request.byIdentity !== true && planHash !== request.planHash) {
        throw new Error("RiffDB application identity mismatch");
    }
    const outcomeName = expectSymbol(result.outcome_type);
    const schema = request.outcomeSchemas[outcomeName];
    if (schema === undefined)
        throw new Error("RiffDB application response has an unknown outcome");
    const payload = decodeWire(result.outcome, schema);
    const outcome = attachRecordToJson({ outcome: outcomeName, ...exactObject(payload) });
    const typed = {
        outcome,
        contractVersion: positiveNumber(result.contract_version),
        planHash,
        replayed: result.status === "replayed",
    };
    if (result.commit_sequence === undefined)
        return attachRecordToJson(typed);
    return attachRecordToJson({
        ...typed,
        commitSequence: positiveBigInt(result.commit_sequence),
        ...(result.outcome_uri === undefined
            ? {}
            : { outcomeUri: expectBoundedString(result.outcome_uri, 4096) }),
    });
}
function decodeContextualItem(value) {
    const item = exactObject(value);
    return {
        delivery: decodeContextualDelivery(item.delivery),
        contextHead: positiveBigInt(item.context_head),
        hydrations: expectArray(item.hydrations).map(decodeContextualHydration),
        availableReactions: expectArray(item.available_reactions).map((raw) => {
            const reaction = exactObject(raw);
            return {
                name: expectSymbol(reaction.name),
                commandName: expectSymbol(reaction.command_name),
                commandId: positiveNumber(reaction.command_id),
                causationToken: expectBoundedLowerHex(reaction.causation_token, 2_048),
            };
        }),
    };
}
function decodeContextualDelivery(value) {
    const delivery = exactObject(value);
    const fields = Object.fromEntries(expectArray(delivery.fields).map((raw) => {
        const field = exactObject(raw);
        return [expectSymbol(field.name), decodeTagged(field.value)];
    }));
    const expiration = exactObject(delivery.expires_at);
    return {
        eventId: expectBoundedString(delivery.event_id, 64),
        event: { type: expectSymbol(delivery.event_name), ...fields },
        attempt: positiveNumber(delivery.attempt),
        leaseToken: expectHash(delivery.lease_token),
        expiresAt: `${expectBoundedString(expiration.seconds, 32)}.${String(boundedInteger(expiration.nanos, 0, 999_999_999)).padStart(9, "0")}`,
        historyIncarnation: positiveBigInt(delivery.history_incarnation),
    };
}
function decodeContextualHydration(value) {
    const hydration = exactObject(value);
    const fields = Object.fromEntries(expectArray(hydration.fields).map((raw) => {
        const field = exactObject(raw);
        const rows = expectArray(field.rows).map((rawRow) => {
            const row = exactObject(rawRow);
            expectBoundedString(row.entity, 256);
            return Object.fromEntries(expectArray(row.fields).map((rawValue) => {
                const item = exactObject(rawValue);
                return [expectSymbol(item.name), decodeTagged(item.value)];
            }));
        });
        const cardinality = boundedInteger(field.cardinality, 1, 3);
        if ((cardinality === 1 && rows.length !== 1) || (cardinality === 2 && rows.length > 1)) {
            throw new Error("invalid RiffDB contextual cardinality");
        }
        return [expectSymbol(field.name), cardinality === 3 ? rows : (rows[0] ?? null)];
    }));
    return {
        name: expectSymbol(hydration.name),
        outcome: expectSymbol(hydration.outcome),
        fields,
    };
}
function expectBoundedLowerHex(value, maximum) {
    const text = expectBoundedString(value, maximum);
    if (text.length <= 64 || text.length % 2 !== 0 || !/^[0-9a-f]+$/.test(text)) {
        throw new Error("invalid opaque RiffDB token");
    }
    return text;
}
function validateIdentity(value) {
    expectSymbol(value.contractLineage);
    positiveNumber(value.contractVersion);
    if (value.moduleHash !== undefined)
        expectHash(value.moduleHash);
    if (value.planHash !== undefined)
        expectHash(value.planHash);
    if (value.queryName !== undefined)
        expectSymbol(value.queryName);
    if (value.commandName !== undefined)
        expectSymbol(value.commandName);
}
function encodeValue(value, schema, budgetPath) {
    if (schema.kind === "optional") {
        return value === null || value === undefined ? null : encodeValue(value, schema.value, budgetPath);
    }
    if (schema.kind === "patch") {
        const input = exactObject(value);
        const keys = Object.keys(input);
        if (input.op === "keep" || input.op === "clear") {
            if (keys.length !== 1)
                throw new Error("invalid generated application input");
            return { op: input.op };
        }
        if (input.op === "set") {
            if (keys.length !== 2 || !Object.prototype.hasOwnProperty.call(input, "value") || input.value === undefined) {
                throw new Error("invalid generated application input");
            }
            return { op: "set", value: encodeValue(input.value, schema.value, budgetPath) };
        }
        throw new Error("invalid generated application input");
    }
    if (schema.kind === "list") {
        if (!Array.isArray(value)
            || (schema.minimum !== undefined && value.length < schema.minimum)
            || (schema.maximum !== undefined && value.length > schema.maximum)) {
            if (budgetPath !== undefined)
                throw new InputBudgetError("collection_count", budgetPath);
            throw new Error("invalid generated application input");
        }
        const encoded = value.map((item, index) => encodeValue(item, schema.value, budgetPath === undefined ? undefined : { ...budgetPath, index }));
        if (schema.aggregateCanonicalElementBytes !== undefined) {
            let aggregate = 0;
            for (const item of value) {
                aggregate += canonicalValueEncodedLength(item, schema.value);
                if (!Number.isSafeInteger(aggregate) || aggregate > schema.aggregateCanonicalElementBytes) {
                    if (budgetPath !== undefined)
                        throw new InputBudgetError("aggregate_canonical_element_bytes", budgetPath);
                    throw new Error("invalid generated application input");
                }
            }
        }
        return encoded;
    }
    if (schema.kind === "record") {
        const input = exactObject(value);
        const allowed = new Set(schema.fields.map((field) => field.name));
        if (Object.keys(input).some((name) => !allowed.has(name))) {
            throw new Error("invalid generated application input");
        }
        const output = {};
        for (const field of schema.fields) {
            const fieldValue = input[field.name];
            if (fieldValue === undefined && field.schema.kind === "optional")
                continue;
            if (fieldValue === undefined)
                continue;
            const childPath = budgetPath === undefined
                ? (field.schema.kind === "list" && field.schema.aggregateCanonicalElementBytes !== undefined
                    ? { collection: field.name }
                    : undefined)
                : { ...budgetPath, leaf: field.name };
            output[field.name] = encodeValue(fieldValue, field.schema, childPath);
        }
        return output;
    }
    switch (schema.kind) {
        case "uuid":
            if (typeof value !== "string" || !UUID.test(value))
                throw new Error("invalid UUID input");
            return { $uuid: value };
        case "enum":
            return { $enum: expectSymbol(value) };
        case "string": {
            const string = expectBoundedString(value, 1_048_576);
            if (schema.maximumBytes !== undefined && new TextEncoder().encode(string).length > schema.maximumBytes && budgetPath !== undefined) {
                throw new InputBudgetError("individual_value_bytes", budgetPath);
            }
            return string;
        }
        case "cursor": return expectBoundedString(value, 1_048_576);
        case "bool":
            if (typeof value !== "boolean")
                throw new Error("invalid boolean input");
            return value;
        case "i64": {
            const parsed = coerceI64Input(value, "invalid i64 input");
            return { $i64: parsed.toString() };
        }
        case "u64": {
            const parsed = coerceU64Input(value, "invalid u64 input");
            return { $u64: parsed.toString() };
        }
        case "decimal": {
            const decimal = encodeDecimal(value);
            if (schema.precision === undefined || schema.scale === undefined
                || decimal.scale !== schema.scale
                || (decimal.precision !== undefined && decimal.precision !== schema.precision)) {
                throw new Error("decimal input does not match the generated type");
            }
            return { $decimal: { ...decimal, precision: schema.precision } };
        }
        case "money": {
            const input = exactObject(value);
            const currency = expectCurrency(input.currency);
            const amount = encodeDecimal(input.amount);
            if (schema.currency === undefined || schema.precision === undefined || schema.scale === undefined
                || currency !== schema.currency || amount.scale !== schema.scale
                || (amount.precision !== undefined && amount.precision !== schema.precision)) {
                throw new Error("money input does not match the generated type");
            }
            return {
                $money: {
                    currency,
                    amount: { ...amount, precision: schema.precision },
                },
            };
        }
        case "bytes":
            if (!(value instanceof Uint8Array) || value.byteLength > 1_048_576) {
                throw new Error("invalid bytes input");
            }
            if (schema.maximumBytes !== undefined && value.byteLength > schema.maximumBytes && budgetPath !== undefined) {
                throw new InputBudgetError("individual_value_bytes", budgetPath);
            }
            return { $bytes: Buffer.from(value).toString("base64") };
        case "date":
            if (!Number.isInteger(value) || value < -2_147_483_648 || value > 2_147_483_647) {
                throw new Error("invalid date input");
            }
            return { $date: value };
        case "timestamp": {
            const timestamp = coerceTimestampInput(value, "invalid timestamp input");
            return { $timestamp: { seconds: timestamp.seconds.toString(), nanos: timestamp.nanos } };
        }
        case "vector": return { $vector: encodeVector(value, schema.dimension) };
        case "limit":
            if (!Number.isInteger(value) || value < 1 || value > limitMaximum(schema)) {
                throw new Error("invalid limit input");
            }
            return value;
        default:
            throw new Error("generated application scalar is not supported by the CLI transport");
    }
}
function canonicalValueEncodedLength(value, schema) {
    if (schema.kind === "optional") {
        return value === null || value === undefined ? 2 : canonicalValueEncodedLength(value, schema.value);
    }
    if (schema.kind === "patch") {
        const input = exactObject(value);
        if (input.op === "keep" || input.op === "clear")
            return 20;
        if (input.op === "set")
            return 20 + 4 + canonicalValueEncodedLength(input.value, schema.value);
        throw new Error("invalid generated application input");
    }
    if (schema.kind === "list") {
        if (!Array.isArray(value))
            throw new Error("invalid generated application input");
        return value.reduce((total, item) => total + canonicalValueEncodedLength(item, schema.value), 6);
    }
    if (schema.kind === "record") {
        const input = exactObject(value);
        return schema.fields.reduce((total, field) => {
            const fieldValue = input[field.name];
            if (fieldValue === undefined && field.schema.kind !== "optional") {
                throw new Error("invalid generated application input");
            }
            return total + 4 + canonicalValueEncodedLength(fieldValue, field.schema);
        }, 6);
    }
    switch (schema.kind) {
        case "bool": return 3;
        case "i64":
        case "u64": return 10;
        case "decimal": return 20;
        case "money": return 23;
        case "string":
        case "cursor": return 6 + new TextEncoder().encode(expectBoundedString(value, 1_048_576)).byteLength;
        case "bytes": {
            if (!(value instanceof Uint8Array))
                throw new Error("invalid generated application input");
            return 6 + value.byteLength;
        }
        case "timestamp": return 14;
        case "date": return 6;
        case "uuid": return 18;
        case "enum": return 10;
        case "vector": {
            if (!Array.isArray(value))
                throw new Error("invalid generated application input");
            return 6 + value.length * 4;
        }
        default: throw new Error("invalid generated application input");
    }
}
function normalizeQueryFields(value) {
    if (!Array.isArray(value) || value.length > 4096)
        throw new Error("invalid RiffDB query fields");
    const output = {};
    for (const item of value) {
        const field = exactObject(item);
        const name = expectSymbol(field.name);
        if (name in output || !Array.isArray(field.records))
            throw new Error("invalid RiffDB query fields");
        const records = field.records.map((record) => {
            const raw = exactObject(record);
            if (!Array.isArray(raw.fields))
                throw new Error("invalid RiffDB query record");
            const result = {};
            for (const item of raw.fields) {
                const entry = exactObject(item);
                const fieldName = expectSymbol(entry.name);
                if (fieldName in result)
                    throw new Error("duplicate RiffDB query field");
                result[fieldName] = decodeTagged(entry.value);
            }
            return attachRecordToJson(result);
        });
        switch (field.cardinality) {
            case "one":
                if (records.length !== 1)
                    throw new Error("invalid one cardinality");
                output[name] = records[0];
                break;
            case "maybe":
                if (records.length > 1)
                    throw new Error("invalid maybe cardinality");
                output[name] = records[0] ?? null;
                break;
            case "many":
                output[name] = records;
                break;
            default:
                throw new Error("invalid RiffDB query cardinality");
        }
    }
    return output;
}
function decodeTagged(value) {
    const input = exactObject(value);
    switch (input.type) {
        case "null": return null;
        case "bool": return input.value === true ? true : input.value === false ? false : fail();
        case "i64":
        case "u64": return BigInt(expectDecimal(input.value));
        case "string":
        case "uuid": return expectBoundedString(input.value, 1_048_576);
        case "enum": return expectSymbol(input.name);
        case "date": return Number(expectDecimal(input.days_since_unix_epoch));
        case "timestamp": return createTimestampValue(BigInt(expectDecimal(input.seconds)), nonnegativeNumber(input.nanos));
        case "bytes": return Uint8Array.from(Buffer.from(expectBoundedString(input.value, MAX_OUTPUT_BYTES), "base64"));
        case "decimal": return decodeDecimal(input);
        case "money": return attachMoneyToJson({
            currency: expectCurrency(input.currency),
            amount: decodeDecimal(exactObject(input.amount)),
        });
        case "vector": return decodeVector(input.components, undefined);
        case "list":
            if (!Array.isArray(input.values))
                return fail();
            return input.values.map(decodeTagged);
        default: return fail();
    }
}
function encodeDecimal(value) {
    const input = exactObject(value);
    const coefficient = input.coefficientTwosComplement;
    if (!(coefficient instanceof Uint8Array) || coefficient.byteLength < 1 || coefficient.byteLength > 16
        || !Number.isInteger(input.scale) || input.scale < 0
        || input.scale > 4_294_967_295) {
        throw new Error("invalid decimal input");
    }
    const output = {
        coefficient_twos_complement: Buffer.from(coefficient).toString("base64"),
        scale: input.scale,
    };
    if (input.precision !== undefined) {
        if (!Number.isInteger(input.precision) || input.precision < 1
            || input.precision > 4_294_967_295) {
            throw new Error("invalid decimal precision");
        }
        output.precision = input.precision;
    }
    return output;
}
function decodeDecimal(input) {
    const coefficient = Uint8Array.from(Buffer.from(expectBoundedString(input.coefficient_twos_complement, 24), "base64"));
    const scale = nonnegativeNumber(input.scale);
    if (coefficient.byteLength < 1 || coefficient.byteLength > 16)
        return fail();
    if (input.precision === undefined)
        return attachDecimalToJson({ coefficientTwosComplement: coefficient, scale });
    const precision = positiveNumber(input.precision);
    return attachDecimalToJson({ coefficientTwosComplement: coefficient, scale, precision });
}
function decodePlain(value, schema) {
    if (schema.kind === "optional")
        return value === null ? null : decodePlain(value, schema.value);
    if (schema.kind === "patch")
        throw new Error("patch values are command inputs only");
    if (schema.kind === "list") {
        if (!Array.isArray(value)
            || (schema.minimum !== undefined && value.length < schema.minimum)
            || (schema.maximum !== undefined && value.length > schema.maximum))
            return fail();
        return value.map((item) => decodePlain(item, schema.value));
    }
    if (schema.kind === "record") {
        const input = exactObject(value);
        const output = {};
        if (Object.keys(input).length !== schema.fields.length)
            return fail();
        for (const field of schema.fields)
            output[field.name] = decodePlain(input[field.name], field.schema);
        return attachRecordToJson(output);
    }
    switch (schema.kind) {
        case "bool":
            if (typeof value === "boolean")
                return value;
            break;
        case "i64":
        case "u64":
            if (typeof value === "bigint")
                return value;
            break;
        case "string":
        case "enum":
        case "cursor":
            if (typeof value === "string")
                return value;
            break;
        case "uuid":
            if (typeof value === "string" && UUID.test(value))
                return value;
            break;
        case "date":
        case "limit":
            if (Number.isInteger(value))
                return value;
            break;
        case "timestamp": {
            const input = exactObject(value);
            if (typeof input.seconds === "bigint" && Number.isInteger(input.nanos)) {
                return createTimestampValue(input.seconds, input.nanos);
            }
            break;
        }
        case "bytes":
            if (value instanceof Uint8Array)
                return value;
            break;
        case "decimal": {
            return normalizeDecodedDecimal(value, schema.precision, schema.scale);
        }
        case "money": {
            const input = exactObject(value);
            const currency = expectCurrency(input.currency);
            if (schema.currency !== undefined && currency !== schema.currency)
                return fail();
            return attachMoneyToJson({
                currency,
                amount: normalizeDecodedDecimal(input.amount, schema.precision, schema.scale),
            });
        }
        case "vector": return decodeVector(value, schema.dimension);
        default: break;
    }
    return fail();
}
function normalizeDecodedDecimal(value, expectedPrecision, expectedScale) {
    const input = exactObject(value);
    const encoded = encodeDecimal(value);
    if ((expectedPrecision !== undefined && encoded.precision !== undefined
        && encoded.precision !== expectedPrecision)
        || (expectedScale !== undefined && encoded.scale !== expectedScale))
        return fail();
    const precision = expectedPrecision ?? encoded.precision;
    return attachDecimalToJson({
        coefficientTwosComplement: input.coefficientTwosComplement,
        scale: encoded.scale,
        ...(precision === undefined ? {} : { precision }),
    });
}
function decodeWire(value, schema) {
    if (schema.kind !== "record")
        return decodePlain(decodeTagged(value), schema);
    const input = exactObject(value);
    if (input.type !== "record" || !Array.isArray(input.fields))
        return fail();
    const fields = new Map();
    for (const item of input.fields) {
        const field = exactObject(item);
        const id = positiveNumber(field.field_id);
        if (fields.has(id))
            return fail();
        fields.set(id, field.value);
    }
    const output = {};
    for (const field of schema.fields) {
        if (field.wireId === undefined)
            return fail();
        const raw = fields.get(field.wireId);
        if (raw === undefined)
            return fail();
        output[field.name] = decodeWire(raw, field.schema);
        fields.delete(field.wireId);
    }
    if (fields.size !== 0)
        return fail();
    return output;
}
function normalizeError(input) {
    const output = {
        type: input.type,
        code: input.code,
        message: input.message,
        category: input.category,
        recoveryAction: input.recovery_action,
        operation: input.operation,
        symbolPath: input.symbol_path ?? [],
        fixes: input.fixes,
    };
    if (input.contract_lineage !== undefined)
        output.contractLineage = input.contract_lineage;
    if (input.contract_version !== undefined)
        output.contractVersion = Number(expectDecimal(input.contract_version));
    if (input.operation_symbol !== undefined)
        output.operationSymbol = input.operation_symbol;
    if (input.authorization_diagnostic !== undefined)
        output.authorizationDiagnostic = input.authorization_diagnostic;
    if (input.idempotency_diagnostic !== undefined)
        output.idempotencyDiagnostic = input.idempotency_diagnostic;
    if (input.resource !== undefined && input.resource !== null) {
        if (input.code !== "RDB-COMMAND-0102" || input.resource !== "hidden work ceiling") {
            throw new Error("invalid RiffDB application error resource");
        }
        output.resource = input.resource;
    }
    if (input.source_span !== undefined) {
        const span = exactObject(input.source_span);
        output.sourceSpan = { start: Number(expectDecimal(span.start)), end: Number(expectDecimal(span.end)) };
    }
    if (input.trace_id !== undefined)
        output.traceId = input.trace_id;
    if (input.incident_id !== undefined)
        output.incidentId = input.incident_id;
    return output;
}
function recordFields(schema) {
    if (schema.kind !== "record")
        return fail();
    return schema.fields;
}
function exactObject(value) {
    if (typeof value !== "object" || value === null || Array.isArray(value))
        return fail();
    return value;
}
function expectArray(value) {
    if (!Array.isArray(value) || value.length > 100_000)
        throw new Error("invalid RiffDB collection");
    return value;
}
// A query page limit has the language's implicit minimum of one. `Limit<MAX>`
// carries its declared inclusive maximum (1 through 65,534); a bare `Limit`
// is bounded by the 65,534-row structural page-take ceiling.
const MAX_QUERY_PAGE_TAKE = 65_534;
function limitMaximum(schema) {
    return schema.maximum === undefined ? MAX_QUERY_PAGE_TAKE : boundedInteger(schema.maximum, 1, MAX_QUERY_PAGE_TAKE);
}
function boundedInteger(value, minimum, maximum) {
    if (typeof value !== "number" || !Number.isInteger(value) || value < minimum || value > maximum) {
        throw new Error("invalid bounded integer");
    }
    return value;
}
function nonnegativeBigInt(value) {
    if (typeof value !== "string" || !/^(0|[1-9][0-9]{0,19})$/.test(value)) {
        throw new Error("invalid nonnegative integer");
    }
    return BigInt(value);
}
function validateReactiveRequest(request) {
    if (!HASH.test(request.reactiveModuleHash)
        || !SYMBOL.test(request.operationName)
        || !/^[A-Za-z][A-Za-z0-9_-]{0,63}$/.test(request.consumerName)) {
        throw new Error("invalid reactive consumer identity");
    }
}
function addReactiveParameters(args, parameters, parameterSchema) {
    const values = exactObject(parameters);
    if (parameterSchema.kind !== "record")
        throw new Error("invalid reactive parameter schema");
    const schemas = new Map(parameterSchema.fields.map((field) => [field.name, field.schema]));
    const entries = Object.entries(values).sort(([left], [right]) => left.localeCompare(right));
    if (entries.length > 256 || entries.length !== schemas.size) {
        throw new Error("invalid reactive parameters");
    }
    for (const [name, value] of entries) {
        const schema = schemas.get(name);
        if (!SYMBOL.test(name) || schema === undefined) {
            throw new Error("invalid reactive parameter name");
        }
        args.push("--parameter", `${name}=${JSON.stringify(encodeCliReactiveValue(value, schema))}`);
    }
}
function encodeCliReactiveValue(value, schema) {
    switch (schema.kind) {
        case "bool":
            if (typeof value !== "boolean")
                return fail();
            return { type: "bool", value };
        case "i64":
            if (typeof value !== "bigint" || value < -(1n << 63n) || value > (1n << 63n) - 1n)
                return fail();
            return { type: "i64", value: value.toString() };
        case "u64":
            if (typeof value !== "bigint" || value < 0n || value > (1n << 64n) - 1n)
                return fail();
            return { type: "u64", value: value.toString() };
        case "string":
        case "cursor":
            return { type: "string", value: expectBoundedString(value, 1_048_576) };
        case "uuid":
            if (typeof value !== "string" || !UUID.test(value))
                return fail();
            return { type: "uuid", value };
        case "enum":
            {
                const name = expectSymbol(value);
                const variantId = schema.variants?.[name];
                if (schema.typeId === undefined || variantId === undefined)
                    return fail();
                return { type: "enum", type_id: positiveNumber(schema.typeId), variant_id: positiveNumber(variantId), name };
            }
        case "bytes":
            if (!(value instanceof Uint8Array) || value.byteLength > 1_048_576)
                return fail();
            return { type: "bytes", value: Buffer.from(value).toString("base64") };
        case "date":
            return { type: "date", days_since_unix_epoch: boundedInteger(value, -2_147_483_648, 2_147_483_647) };
        case "timestamp": {
            const timestamp = exactObject(value);
            if (typeof timestamp.seconds !== "bigint"
                || timestamp.seconds < -(1n << 63n)
                || timestamp.seconds > (1n << 63n) - 1n)
                return fail();
            return {
                type: "timestamp",
                seconds: timestamp.seconds.toString(),
                nanos: boundedInteger(timestamp.nanos, 0, 999_999_999),
            };
        }
        case "decimal": {
            const decimal = encodeDecimal(value);
            if (schema.precision === undefined || schema.scale === undefined
                || decimal.scale !== schema.scale
                || (decimal.precision !== undefined && decimal.precision !== schema.precision))
                return fail();
            return { type: "decimal", ...decimal, precision: schema.precision };
        }
        case "money": {
            const money = exactObject(value);
            return {
                type: "money",
                currency: schema.currency === undefined ? fail() : expectCurrency(schema.currency),
                amount: (() => {
                    const amount = encodeDecimal(money.amount);
                    if (money.currency !== schema.currency || schema.precision === undefined || schema.scale === undefined
                        || amount.scale !== schema.scale
                        || (amount.precision !== undefined && amount.precision !== schema.precision))
                        return fail();
                    return { ...amount, precision: schema.precision };
                })(),
            };
        }
        case "vector": return {
            type: "vector",
            components: encodeVector(value, schema.dimension),
        };
        case "limit":
            return { type: "u64", value: String(boundedInteger(value, 1, limitMaximum(schema))) };
        case "optional":
        case "patch":
        case "list":
        case "record":
            throw new Error("invalid reactive parameter schema");
    }
}
function encodeVector(value, dimension) {
    if (!Array.isArray(value) || !Number.isInteger(dimension) || dimension < 1
        || dimension > 4_096 || value.length !== dimension)
        return fail();
    return value.map((component) => {
        if (typeof component !== "number" || !Number.isFinite(component))
            return fail();
        const rounded = Math.fround(component === 0 ? 0 : component);
        if (!Number.isFinite(rounded))
            return fail();
        return rounded;
    });
}
function encodeVectorBits(value, dimension) {
    const vector = encodeVector(value, dimension);
    const float = new Float32Array(1);
    const bits = new Uint32Array(float.buffer);
    return vector.map((component) => {
        float[0] = component;
        return bits[0];
    });
}
function decodeVectorBits(value, dimension) {
    if (!Array.isArray(value) || dimension < 1 || dimension > 4_096 || value.length !== dimension)
        return fail();
    const float = new Float32Array(1);
    const bits = new Uint32Array(float.buffer);
    return value.map((componentBits) => {
        bits[0] = boundedInteger(componentBits, 0, 4_294_967_295);
        const component = float[0];
        if (!Number.isFinite(component))
            return fail();
        return component === 0 ? 0 : component;
    });
}
function decodeVector(value, dimension) {
    if (!Array.isArray(value) || value.length < 1 || value.length > 4_096
        || (dimension !== undefined && value.length !== dimension))
        return fail();
    return value.map((component) => {
        if (typeof component !== "number" || !Number.isFinite(component))
            return fail();
        const rounded = Math.fround(component);
        if (!Number.isFinite(rounded) || rounded !== component)
            return fail();
        return component === 0 ? 0 : component;
    });
}
function decodeReactiveConsumerStatus(value) {
    const status = exactObject(value);
    if (status.kind !== undefined) {
        const kind = expectSymbol(status.kind);
        if (kind === "protected") {
            const progressCursor = expectBoundedString(status.progress_cursor, 512);
            if (progressCursor.length < 1)
                return fail();
            return {
                kind: "protected",
                revision: 0n,
                checkpoint: progressCursor,
                progressCursor,
                historyIncarnation: positiveBigInt(status.history_incarnation),
                liveLeases: 0,
                retries: 0,
                deadLetters: 0,
            };
        }
        if (kind !== "exact")
            return fail();
    }
    return {
        revision: positiveBigInt(status.revision),
        checkpoint: expectBoundedString(status.checkpoint, 64),
        historyIncarnation: positiveBigInt(status.history_incarnation),
        liveLeases: nonnegativeNumber(status.live_leases),
        retries: nonnegativeNumber(status.retries),
        deadLetters: nonnegativeNumber(status.dead_letters),
    };
}
// The most leases one acknowledgement carries: one pull's bound (ADR-0421).
const MAX_ACKNOWLEDGEMENT_LEASES = 64;
/**
 * Checks a batched acknowledgement before it is sent: 1 to 64 deliveries of
 * one history incarnation in strictly ascending event order (ADR-0421). The
 * service checks the same bounds again.
 */
function acknowledgementBatch(deliveries) {
    if (!Array.isArray(deliveries) || deliveries.length < 1
        || deliveries.length > MAX_ACKNOWLEDGEMENT_LEASES) {
        throw new Error("an acknowledgement carries 1 to 64 deliveries");
    }
    const historyIncarnation = deliveries[0].historyIncarnation;
    let previous;
    const leases = deliveries.map((delivery) => {
        if (delivery.historyIncarnation !== historyIncarnation) {
            throw new Error("an acknowledgement carries deliveries of one history incarnation");
        }
        const eventId = expectBoundedString(delivery.eventId, 64);
        const match = /^([1-9][0-9]{0,19}):(0|[1-9][0-9]{0,9})$/.exec(eventId);
        if (match === null)
            throw new Error("invalid RiffDB event id");
        const key = [BigInt(match[1]), BigInt(match[2])];
        if (previous !== undefined
            && (key[0] < previous[0] || (key[0] === previous[0] && key[1] <= previous[1]))) {
            throw new Error("an acknowledgement carries deliveries in strictly ascending event order");
        }
        previous = key;
        return { eventId, leaseToken: delivery.leaseToken };
    });
    return { leases, historyIncarnation };
}
/** Checks that the answers name the request's leases, in order. */
function decodeAcknowledgements(answers, leases) {
    if (answers.length !== leases.length
        || answers.some((answer, index) => answer.eventId !== leases[index].eventId)) {
        throw new Error("invalid RiffDB consumer mutation result");
    }
    return answers.map((answer) => ({ eventId: answer.eventId, result: answer.result }));
}
function singleAcknowledgement(answers) {
    if (answers.length !== 1)
        throw new Error("invalid RiffDB consumer mutation result");
    return answers[0].result;
}
function decodeEventMutationResult(value) {
    const result = expectSymbol(exactObject(value).result);
    if (result === "applied" || result === "state_changed" || result === "not_found"
        || result === "outstanding_lease" || result === "stale_lease" || result === "lease_expired"
        || result === "already_resolved") {
        return result;
    }
    throw new Error("invalid RiffDB consumer mutation result");
}
function decodeLiveValue(value) {
    const result = exactObject(value);
    const output = { outcome: expectSymbol(result.outcome) };
    for (const rawField of expectArray(result.fields)) {
        const field = exactObject(rawField);
        const name = expectSymbol(field.name);
        const records = expectArray(field.records).map((rawRecord) => {
            const record = exactObject(rawRecord);
            return Object.fromEntries(expectArray(record.fields).map((rawValue) => {
                const item = exactObject(rawValue);
                return [expectSymbol(item.name), decodeTagged(item.value)];
            }));
        });
        const cardinality = boundedInteger(field.cardinality, 1, 3);
        if ((cardinality === 1 && records.length !== 1) || (cardinality === 2 && records.length > 1)) {
            throw new Error("invalid RiffDB live query cardinality");
        }
        output[name] = cardinality === 3 ? records : (records[0] ?? null);
    }
    return output;
}
function decodeLivePatchOperation(value) {
    const operation = exactObject(value);
    const type = expectSymbol(operation.type);
    if (type === "insert" || type === "replace") {
        return {
            type,
            index: boundedInteger(operation.index, 0, 65_535),
            record: decodeLiveRecord(operation.record),
        };
    }
    if (type === "remove") {
        return {
            type,
            index: boundedInteger(operation.index, 0, 65_535),
            key: decodeLiveValueRecord(operation.key),
        };
    }
    if (type === "move") {
        return {
            type,
            from: boundedInteger(operation.from, 0, 65_535),
            to: boundedInteger(operation.to, 0, 65_535),
            key: decodeLiveValueRecord(operation.key),
        };
    }
    throw new Error("invalid RiffDB live patch operation");
}
function decodeLiveRecord(value) {
    const record = exactObject(value);
    expectSymbol(record.entity);
    return decodeLiveValueRecord(record.fields);
}
function decodeLiveValueRecord(value) {
    const record = exactObject(value);
    return Object.fromEntries(Object.entries(record).map(([name, field]) => {
        expectSymbol(name);
        return [name, decodeTagged(field)];
    }));
}
function liveTerminalFrontier(value) {
    if (value === null || value === undefined)
        return {};
    const frontier = exactObject(value);
    return {
        lastApplicationHead: nonnegativeBigInt(frontier.application_head),
        historyIncarnation: positiveBigInt(frontier.history_incarnation),
    };
}
function expectSymbol(value) {
    if (typeof value !== "string" || !SYMBOL.test(value))
        return fail();
    return value;
}
function expectHash(value) {
    if (typeof value !== "string" || !HASH.test(value))
        return fail();
    return value;
}
function expectDecimal(value) {
    if (typeof value !== "string" || !/^-?[0-9]+$/.test(value))
        return fail();
    return value;
}
function expectBoundedString(value, maximum) {
    if (typeof value !== "string" || value.length > maximum)
        return fail();
    return value;
}
function expectCurrency(value) {
    if (typeof value !== "string" || !/^[A-Z]{3}$/.test(value))
        return fail();
    return value;
}
function signedTwosComplement(value) {
    for (let width = 1; width <= 16; width += 1) {
        const bits = BigInt(width * 8);
        const minimum = -(1n << (bits - 1n));
        const maximum = (1n << (bits - 1n)) - 1n;
        if (value < minimum || value > maximum)
            continue;
        let encoded = value < 0n ? (1n << bits) + value : value;
        const bytes = new Uint8Array(width);
        for (let index = width - 1; index >= 0; index -= 1) {
            bytes[index] = Number(encoded & 0xffn);
            encoded >>= 8n;
        }
        return bytes;
    }
    return fail();
}
function decodeSignedTwosComplement(bytes) {
    if (bytes.byteLength < 1 || bytes.byteLength > 16)
        return fail();
    let value = 0n;
    for (const byte of bytes) {
        value = (value << 8n) | BigInt(byte);
    }
    if ((bytes[0] & 0x80) !== 0) {
        value -= 1n << BigInt(bytes.byteLength * 8);
    }
    return value;
}
function coerceI64Input(value, errorMessage) {
    let parsed;
    if (typeof value === "bigint") {
        parsed = value;
    }
    else if (typeof value === "number") {
        if (!Number.isSafeInteger(value))
            throw new Error(errorMessage);
        parsed = BigInt(value);
    }
    else if (typeof value === "string" && /^-?(?:0|[1-9][0-9]*)$/.test(value)) {
        parsed = BigInt(value);
    }
    else {
        throw new Error(errorMessage);
    }
    if (parsed < -(1n << 63n) || parsed > (1n << 63n) - 1n) {
        throw new Error(errorMessage);
    }
    return parsed;
}
function coerceU64Input(value, errorMessage) {
    let parsed;
    if (typeof value === "bigint") {
        parsed = value;
    }
    else if (typeof value === "number") {
        if (!Number.isSafeInteger(value) || value < 0)
            throw new Error(errorMessage);
        parsed = BigInt(value);
    }
    else if (typeof value === "string" && /^(?:0|[1-9][0-9]*)$/.test(value)) {
        parsed = BigInt(value);
    }
    else {
        throw new Error(errorMessage);
    }
    if (parsed < 0n || parsed > (1n << 64n) - 1n) {
        throw new Error(errorMessage);
    }
    return parsed;
}
function coerceTimestampInput(value, errorMessage) {
    if (value instanceof Date) {
        const ms = value.getTime();
        if (!Number.isFinite(ms))
            throw new Error(errorMessage);
        const seconds = BigInt(Math.floor(ms / 1000));
        const nanos = (((ms % 1000) + 1000) % 1000) * 1_000_000;
        return { seconds, nanos };
    }
    if (typeof value === "string") {
        const match = /^([+-]?\d{4,19})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|([+-])(\d{2}):(\d{2}))$/.exec(value);
        if (match === null)
            throw new Error(errorMessage);
        const rawYear = match[1];
        if (/^-0+$/.test(rawYear))
            throw new Error(errorMessage);
        const year = BigInt(rawYear);
        const month = Number(match[2]);
        const day = Number(match[3]);
        const hour = Number(match[4]);
        const minute = Number(match[5]);
        const second = Number(match[6]);
        if (month < 1
            || month > 12
            || day < 1
            || day > daysInGregorianMonth(year, month)
            || hour > 23
            || minute > 59
            || second > 59) {
            throw new Error(errorMessage);
        }
        let offsetSeconds = 0n;
        if (match[8] !== "Z") {
            const offsetSign = match[9] === "-" ? -1n : 1n;
            const offsetHours = Number(match[10]);
            const offsetMinutes = Number(match[11]);
            if (offsetHours > 23 || offsetMinutes > 59) {
                throw new Error(errorMessage);
            }
            offsetSeconds = offsetSign * BigInt((offsetHours * 60 + offsetMinutes) * 60);
        }
        const seconds = daysFromCivil(year, month, day) * 86400n + BigInt(hour * 3600 + minute * 60 + second) - offsetSeconds;
        if (seconds < -(1n << 63n) || seconds > (1n << 63n) - 1n) {
            throw new Error(errorMessage);
        }
        const nanos = match[7] === undefined ? 0 : Number(match[7].padEnd(9, "0"));
        if (!Number.isInteger(nanos) || nanos < 0 || nanos > 999_999_999) {
            throw new Error(errorMessage);
        }
        return { seconds, nanos };
    }
    if (typeof value === "object" && value !== null && !Array.isArray(value)) {
        const input = value;
        const seconds = coerceI64Input(input.seconds, errorMessage);
        const rawNanos = input.nanos === undefined ? 0 : input.nanos;
        if (typeof rawNanos !== "number" || !Number.isInteger(rawNanos) || rawNanos < 0 || rawNanos > 999_999_999) {
            throw new Error(errorMessage);
        }
        return { seconds, nanos: rawNanos };
    }
    throw new Error(errorMessage);
}
function positiveNumber(value) {
    const number = typeof value === "string" ? Number(expectDecimal(value)) : value;
    if (!Number.isSafeInteger(number) || number < 1)
        return fail();
    return number;
}
function nonnegativeNumber(value) {
    if (!Number.isSafeInteger(value) || value < 0)
        return fail();
    return value;
}
function positiveBigInt(value) {
    const number = BigInt(expectDecimal(value));
    if (number < 1n)
        return fail();
    return number;
}
function fail() {
    throw new Error("invalid RiffDB application response");
}
export { BearerCredential, } from "./native.js";
export { DRIVER_ERROR_REGISTRY_HASH, DRIVER_PROTOCOL_VERSION, DRIVER_VALUE_REGISTRY_HASH, DriverApplicationError, DriverApplicationError as RiffDbApplicationError, DriverApplicationTransport, resolveTransportOptionsFromEnv, } from "./driver.js";
