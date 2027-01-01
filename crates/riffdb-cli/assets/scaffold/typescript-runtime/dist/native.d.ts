import { type DriverApplicationIdentity, type DriverApplicationTransport, type DriverConnectFromEnvOptions } from "./driver.js";
declare const INSPECT_CUSTOM: unique symbol;
declare const UNWRAP_NATIVE_CREDENTIAL: unique symbol;
interface NativeBearerCredentialBinding {
    hasSamePresentation(other: NativeBearerCredentialBinding): boolean;
    toString(): string;
    toJSON(): string;
}
/**
 * Opaque, Rust-held bearer credential handle for direct in-process connections (ADR-0454).
 *
 * Never exposes credential material through `toString()`, `toJSON()`, or `util.inspect()`.
 */
export declare class BearerCredential {
    #private;
    constructor(token: string);
    static fromProtectedFile(path: string): BearerCredential;
    [UNWRAP_NATIVE_CREDENTIAL](): NativeBearerCredentialBinding;
    hasSamePresentation(other: BearerCredential): boolean;
    toString(): string;
    toJSON(): string;
    [INSPECT_CUSTOM](): string;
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
export declare function connectDirectNativeTransport(options: DriverDirectConnectOptions): Promise<DriverApplicationTransport>;
export declare function resolveDirectOptionsFromEnv(options?: DriverConnectFromEnvOptions): DriverDirectConnectOptions | undefined;
export {};
