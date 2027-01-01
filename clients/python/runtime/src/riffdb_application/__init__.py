from __future__ import annotations

import json
import os
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import date, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Final, Generic, Literal, Never, Self, TypeVar, cast, get_args
from uuid import UUID

from . import _native

T = TypeVar("T")
U = TypeVar("U")


def _validate_tenant(value: str) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= 128
        or any(ord(ch) <= 0x20 or ord(ch) > 0x7E for ch in value)
    ):
        raise InvalidInput("RiffDB tenant must be 1..128 visible ASCII characters")
    return value


@dataclass(frozen=True, slots=True)
class RiffDate:
    days_since_unix_epoch: int

    def __post_init__(self) -> None:
        if type(self.days_since_unix_epoch) is not int or not (
            -(2**31) <= self.days_since_unix_epoch < 2**31
        ):
            raise InvalidInput("RiffDB date is outside the signed epoch-day range")

    @classmethod
    def from_date(cls, value: date) -> Self:
        return cls((value - date(1970, 1, 1)).days)

    def to_date(self) -> date:
        try:
            return date.fromordinal(date(1970, 1, 1).toordinal() + self.days_since_unix_epoch)
        except (OverflowError, ValueError):
            raise InvalidInput("RiffDB date is outside Python's calendar range") from None


@dataclass(frozen=True, slots=True)
class Timestamp:
    seconds: int
    nanos: int

    def __post_init__(self) -> None:
        if (
            type(self.seconds) is not int
            or type(self.nanos) is not int
            or not -(2**63) <= self.seconds < 2**63
            or not 0 <= self.nanos < 1_000_000_000
        ):
            raise InvalidInput("RiffDB timestamp is outside its exact range")


PATCH_MISSING: Final[object] = object()


@dataclass(frozen=True, slots=True)
class Patch(Generic[T]):
    """Closed three-state patch input for nullable command fields (ADR-0453)."""

    op: Literal["keep", "clear", "set"]
    value: T | None = None

    def __post_init__(self) -> None:
        if self.op in ("keep", "clear"):
            if self.value is not None:
                raise InvalidInput(f"RiffDB Patch.{self.op}() does not accept a value")
        elif self.op == "set":
            if self.value is None:
                raise InvalidInput("RiffDB Patch.set() requires a non-None value")
        else:
            raise InvalidInput("RiffDB Patch op must be 'keep', 'clear', or 'set'")

    @classmethod
    def keep(cls) -> Patch[T]:
        return cls("keep")

    @classmethod
    def clear(cls) -> Patch[T]:
        return cls("clear")

    @classmethod
    def set(cls, value: T) -> Patch[T]:
        if value is None:
            raise InvalidInput("RiffDB Patch.set() requires a non-None value")
        return cls("set", value)

    @classmethod
    def from_nullable(
        cls,
        value: T | None | object,
        *,
        missing: object = PATCH_MISSING,
    ) -> Patch[T]:
        """Map an HTTP/JSON nullable field into keep/clear/set (ADR-0455)."""
        if value is missing:
            return cls.keep()
        if value is None:
            return cls.clear()
        return cls.set(cast(T, value))

    @classmethod
    def from_json(
        cls,
        raw: object,
        decode: Callable[[object], T] | None = None,
    ) -> Patch[T]:
        """Decode a closed JSON patch object {'op': 'keep'|'clear'|'set', ...} fail-closed (ADR-0455)."""
        if not isinstance(raw, dict):
            raise InvalidInput("RiffDB Patch JSON must be an object")
        op = raw.get("op")
        if op in ("keep", "clear"):
            if set(raw.keys()) != {"op"}:
                raise InvalidInput(f"RiffDB Patch JSON '{op}' must not include additional fields")
            return cls.keep() if op == "keep" else cls.clear()
        if op == "set":
            if set(raw.keys()) != {"op", "value"}:
                raise InvalidInput("RiffDB Patch JSON 'set' must contain only 'op' and 'value'")
            raw_value = raw["value"]
            if raw_value is None:
                raise InvalidInput("RiffDB Patch JSON 'set' value must not be null")
            decoded = decode(raw_value) if decode is not None else cast(T, raw_value)
            return cls.set(decoded)
        raise InvalidInput("RiffDB Patch JSON op must be 'keep', 'clear', or 'set'")


@dataclass(frozen=True, slots=True)
class Money:
    currency: str
    amount: Decimal

    def __post_init__(self) -> None:
        if (
            not isinstance(self.currency, str)
            or len(self.currency) != 3
            or not self.currency.isascii()
            or not self.currency.isupper()
        ):
            raise InvalidInput("RiffDB money currency must be three uppercase ASCII letters")
        if not isinstance(self.amount, Decimal) or not self.amount.is_finite():
            raise InvalidInput("RiffDB money amount must be finite")


class BearerCredential:
    __slots__ = ("__native",)

    def __init__(self, token: str) -> None:
        try:
            self.__native = _native._BearerCredential(token)
        except BaseException as error:
            raise _translate_native(error) from None

    @classmethod
    def from_protected_file(cls, path: str) -> Self:
        try:
            value = cls.__new__(cls)
            value.__native = _native._BearerCredential.from_protected_file(path)
            return value
        except BaseException as error:
            raise _translate_native(error) from None

    def has_same_presentation(self, other: BearerCredential) -> bool:
        try:
            return bool(self.__native.has_same_presentation(other.__native))
        except BaseException as error:
            raise _translate_native(error) from None

    def _native_value(self) -> _native._BearerCredential:
        return self.__native

    def __repr__(self) -> str:
        return "BearerCredential([REDACTED])"

    def __reduce__(self) -> Never:
        raise TypeError("bearer credentials cannot be serialized")


@dataclass(frozen=True, slots=True)
class DatabaseAlias:
    value: str


@dataclass(frozen=True, slots=True)
class TraceParent:
    value: str


@dataclass(frozen=True, slots=True)
class CallMetadata:
    credential: BearerCredential | None = None
    database: DatabaseAlias | None = None
    trace_parent: TraceParent | None = None
    tenant: str | None = None
    role: str | None = None

    def __post_init__(self) -> None:
        if self.tenant is not None:
            _validate_tenant(self.tenant)
        if self.role is not None:
            _validate_tenant(self.role)

    @classmethod
    def authenticated(cls, credential: BearerCredential, *, tenant: str | None = None) -> Self:
        resolved_tenant = tenant if tenant is not None else os.environ.get("RIFFDB_TENANT")
        return cls(credential=credential, tenant=resolved_tenant)

    def with_database(self, database: DatabaseAlias) -> Self:
        return replace(self, database=database)

    def with_trace_parent(self, trace_parent: TraceParent) -> Self:
        return replace(self, trace_parent=trace_parent)

    def with_tenant(self, tenant: str) -> Self:
        return replace(self, tenant=_validate_tenant(tenant))

    def with_role(self, role: str) -> Self:
        return replace(self, role=_validate_tenant(role))

    def _native_value(self) -> _native._CallMetadata:
        return _native._CallMetadata(
            None if self.credential is None else self.credential._native_value(),
            None if self.database is None else self.database.value,
            None if self.trace_parent is None else self.trace_parent.value,
            self.role,
        )


@dataclass(frozen=True, slots=True)
class AttemptBudget:
    maximum_submissions: int

    def __post_init__(self) -> None:
        if type(self.maximum_submissions) is not int or not (
            1 <= self.maximum_submissions <= 2**32 - 1
        ):
            raise InvalidInput("attempt budget must be a positive u32")


class QueryConsistency(StrEnum):
    ADMISSION_HEAD = "admission_head"


@dataclass(frozen=True, slots=True)
class QueryOptions:
    cursor: str | None = None
    read_after_commit: int | None = None
    consistency: QueryConsistency | None = None
    maximum_attempts: int = 3

    def __post_init__(self) -> None:
        if type(self.maximum_attempts) is not int or not (1 <= self.maximum_attempts <= 10):
            raise InvalidInput("query maximum_attempts must be an int in 1..=10")


@dataclass(frozen=True, slots=True)
class VectorInspectionOptions:
    cursor: bytes | None = None


@dataclass(frozen=True, slots=True)
class VectorStalenessItem:
    entity_key: bytes
    newest_source_write: int
    embedding_write: int | None


@dataclass(frozen=True, slots=True)
class VectorStalenessSummary:
    total_entities: int
    stale_count: int
    stale_entity_count_threshold: int
    slo_breached: bool


@dataclass(frozen=True, slots=True)
class VectorStaleEntities:
    items: tuple[VectorStalenessItem, ...]
    observed_frontier: int


@dataclass(frozen=True, slots=True)
class VectorModelVersionItem:
    entity_key: bytes
    model: str
    model_version: str
    embedding_write: int


@dataclass(frozen=True, slots=True)
class VectorModelVersionSummary:
    current_count: int
    outdated_count: int


@dataclass(frozen=True, slots=True)
class VectorOutdatedModelEntities:
    items: tuple[VectorModelVersionItem, ...]
    observed_frontier: int


VectorStalenessResult = VectorStalenessSummary | VectorStaleEntities
VectorModelVersionResult = VectorModelVersionSummary | VectorOutdatedModelEntities


@dataclass(frozen=True, slots=True)
class TypedVectorInspectionResult(Generic[T]):
    value: T
    next_cursor: bytes | None = None


@dataclass(frozen=True, slots=True)
class VerifiedTlsConfig:
    endpoint: str
    trust_root: str = ""
    server_name: str = ""
    pool_connections: int = 4
    streams_per_connection: int = 64

    def __post_init__(self) -> None:
        if (
            not isinstance(self.endpoint, str)
            or not isinstance(self.trust_root, str)
            or not isinstance(self.server_name, str)
            or type(self.pool_connections) is not int
            or type(self.streams_per_connection) is not int
            or not 1 <= self.pool_connections <= 16
            or not 1 <= self.streams_per_connection <= 256
        ):
            raise InvalidInput("verified TLS configuration is invalid")


_ENV_PREFIX_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _resolve_client_env(
    prefix: str | None = None,
    *,
    driver_socket: str | None = None,
    endpoint: str | None = None,
    credential: BearerCredential | None = None,
    credential_file: str | None = None,
    database: DatabaseAlias | str | None = None,
    trust_root: str | None = None,
    server_name: str | None = None,
    tenant: str | None = None,
    role: str | None = None,
    pool_connections: int = 4,
    streams_per_connection: int = 64,
) -> tuple[str, VerifiedTlsConfig | None, CallMetadata]:
    if prefix is None or prefix == "":
        candidate_prefixes = ["RIFFDB_"]
    else:
        if not isinstance(prefix, str) or not _ENV_PREFIX_RE.match(prefix):
            raise InvalidInput("invalid RiffDB environment prefix")
        normalized = prefix if prefix.endswith("_") else f"{prefix}_"
        if normalized == "RIFFDB_" or normalized.endswith("RIFFDB_"):
            candidate_prefixes = [normalized]
        else:
            candidate_prefixes = [f"{normalized}RIFFDB_", normalized]

    def read_env(*suffixes: str) -> str | None:
        for candidate_prefix in candidate_prefixes:
            for suffix in suffixes:
                raw = os.environ.get(f"{candidate_prefix}{suffix}")
                if raw is not None and raw.strip():
                    return raw.strip()
        return None

    resolved_socket = (
        driver_socket if driver_socket is not None else read_env("DRIVER_SOCKET")
    )
    resolved_endpoint = endpoint if endpoint is not None else read_env("ENDPOINT")
    if resolved_socket and endpoint is None:
        resolved_endpoint = (
            resolved_socket
            if resolved_socket.startswith("unix://")
            else f"unix://{resolved_socket}"
        )
    if not resolved_endpoint:
        raise InvalidInput("missing RiffDB endpoint or driver socket in environment")

    is_unix_socket = resolved_endpoint.startswith("unix://") or resolved_endpoint.startswith("/")

    resolved_credential = credential
    if resolved_credential is None and not is_unix_socket:
        resolved_cred_file = (
            credential_file
            if credential_file is not None
            else read_env("CREDENTIAL_FILE")
        )
        if resolved_cred_file is not None:
            resolved_credential = BearerCredential.from_protected_file(resolved_cred_file)
        elif (raw_cred := read_env("CREDENTIAL")) is not None:
            resolved_credential = BearerCredential(raw_cred)

    resolved_db: DatabaseAlias | None
    if isinstance(database, DatabaseAlias):
        resolved_db = database
    elif isinstance(database, str):
        resolved_db = DatabaseAlias(database)
    elif (raw_db := read_env("DATABASE")) is not None:
        resolved_db = DatabaseAlias(raw_db)
    else:
        resolved_db = None

    resolved_tenant = tenant if tenant is not None else read_env("TENANT")
    resolved_role = role if role is not None else read_env("ROLE")
    metadata = CallMetadata(
        credential=resolved_credential,
        database=resolved_db,
        tenant=resolved_tenant,
        role=resolved_role,
    )
    if is_unix_socket:
        return (resolved_endpoint, None, metadata)

    resolved_trust_root = (
        trust_root
        if trust_root is not None
        else read_env("TLS_TRUST_ROOT", "TRUST_ROOT_FILE", "CA_CERT_FILE")
    )
    resolved_server_name = (
        server_name
        if server_name is not None
        else read_env("TLS_SERVER_NAME", "SERVER_NAME")
    )
    if (
        resolved_endpoint.startswith("https://")
        or resolved_trust_root is not None
        or resolved_server_name is not None
    ):
        tls_config = VerifiedTlsConfig(
            endpoint=resolved_endpoint,
            trust_root=resolved_trust_root or "",
            server_name=resolved_server_name or "",
            pool_connections=pool_connections,
            streams_per_connection=streams_per_connection,
        )
        return (resolved_endpoint, tls_config, metadata)
    return (resolved_endpoint, None, metadata)


MAX_COMMAND_BATCH_CONCURRENCY = 384


@dataclass(frozen=True, slots=True)
class CommandBatchOptions:
    concurrency: int
    checkpoint: int = 0


@dataclass(frozen=True, slots=True)
class CommandBatchProgress:
    completed: int
    total: int
    checkpoint: int


@dataclass(frozen=True, slots=True)
class CommandBatchItem(Generic[T]):
    index: int
    result: TypedCommandResult[T] | None = None
    error: Exception | None = None


@dataclass(frozen=True, slots=True)
class CommandBatchResult(Generic[T]):
    items: tuple[CommandBatchItem[T], ...]
    checkpoint: int


@dataclass(frozen=True, slots=True)
class EventAcknowledgement:
    """The answer for one lease of a batched acknowledgement (ADR-0421)."""

    event_id: str
    result: str


# The most leases one acknowledgement carries: one pull's bound (ADR-0421).
MAX_ACKNOWLEDGEMENT_LEASES = 64


@dataclass(frozen=True, slots=True)
class QueryResponseIdentity:
    contract_lineage: str
    contract_version: int
    contract_bundle_hash: str
    module_hash: str
    query_name: str
    plan_hash: str


@dataclass(frozen=True, slots=True)
class TypedQueryResult(Generic[T]):
    identity: QueryResponseIdentity
    value: T
    application_head: int
    next_cursor: str | None = None
    disposition: Literal["page", "bounded_progress"] = "page"

    @property
    def outcome(self) -> str:
        return str(getattr(self.value, "outcome"))

    def is_outcome(self, expected: str) -> bool:
        return self.outcome == expected

    def unwrap_found(self) -> T:
        if self.outcome.lower() == "found":
            return self.value
        raise ValueError(
            f"expected query outcome 'found' for {self.identity.query_name}, got '{self.outcome}'"
        )

    def _map_value(self, transform: Callable[[T], U]) -> TypedQueryResult[U]:
        return TypedQueryResult(
            self.identity, transform(self.value), self.application_head, self.next_cursor, self.disposition
        )


@dataclass(frozen=True, slots=True)
class WorkflowSuccessorRevision:
    binding: str
    revision: int


@dataclass(frozen=True, slots=True)
class TypedCommandResult(Generic[T]):
    outcome: T
    commit_sequence: int | None
    contract_version: int
    plan_hash: str
    replayed: bool
    outcome_uri: str | None = None
    workflow_revisions: tuple[WorkflowSuccessorRevision, ...] = ()

    @property
    def outcome_name(self) -> str:
        return str(getattr(self.outcome, "outcome"))

    def is_outcome(self, expected: str) -> bool:
        return self.outcome_name == expected

    def _map_outcome(self, transform: Callable[[T], U]) -> TypedCommandResult[U]:
        return TypedCommandResult(
            transform(self.outcome),
            self.commit_sequence,
            self.contract_version,
            self.plan_hash,
            self.replayed,
            self.outcome_uri,
            self.workflow_revisions,
        )

    def _with_workflow_revisions(
        self, revisions: tuple[WorkflowSuccessorRevision, ...]
    ) -> TypedCommandResult[T]:
        return TypedCommandResult(
            self.outcome,
            self.commit_sequence,
            self.contract_version,
            self.plan_hash,
            self.replayed,
            self.outcome_uri,
            revisions,
        )


class ApplicationErrorCode(StrEnum):
    INVALID_REQUEST = "RDB-APP-0001"
    INPUT_INVALID = "RDB-INPUT-0101"
    AUTHORIZATION_DENIED = "RDB-AUTH-0214"
    CONTRACT_MISMATCH = "RDB-CONTRACT-0101"
    QUERY_INVALID = "RDB-QUERY-0101"
    QUERY_UNAVAILABLE = "RDB-QUERY-0102"
    MODULE_UNAVAILABLE = "RDB-MODULE-0101"
    CURSOR_INVALID = "RDB-CURSOR-0101"
    RESPONSE_TOO_LARGE = "RDB-RESOURCE-0101"
    STORAGE_UNAVAILABLE = "RDB-STORAGE-0101"
    OUTCOME_UNKNOWN = "RDB-UNCERTAIN-0101"
    OPERATION_CANCELLED = "RDB-APP-0002"
    DEADLINE_EXCEEDED = "RDB-APP-0003"
    INTERNAL_DEFECT = "RDB-INTERNAL-0001"
    IDEMPOTENCY_KEY_REUSE = "RDB-COMMAND-0101"
    COMMAND_EXECUTION_FAILED = "RDB-COMMAND-0102"
    CAPABILITY_REVOKED = "RDB-AUTH-0215"
    PROTOCOL_INVALID = "RDB-PROTOCOL-0101"
    HISTORY_INCARNATION_MISMATCH = "RDB-HISTORY-0101"
    HISTORY_PRUNED = "RDB-HISTORY-0102"
    OVERLOADED = "RDB-CAPACITY-0101"
    PROJECTION_DIVERGED = "RDB-PROJECTION-0101"
    SNAPSHOT_RETIRED = "RDB-PROJECTION-0102"
    FRESHNESS_UNSATISFIED = "RDB-PROJECTION-0103"
    PROJECTED_SOURCE_REQUIRED = "RDB-PROJECTION-0104"
    FOLLOWER_MODE = "RDB-REP-0101"
    PRIMARY_FENCED = "RDB-REP-0102"
    STORAGE_CAPACITY_EXHAUSTED = "RDB-CAPACITY-0102"


@dataclass(frozen=True, slots=True)
class SourceSpan:
    start: int
    end: int


class ExecutionLimitResource(StrEnum):
    """Closed resource named by a deterministic execution refusal."""

    HIDDEN_WORK_CEILING = "hidden work ceiling"


@dataclass(frozen=True, slots=True)
class ApplicationErrorDetails:
    code: ApplicationErrorCode
    message: str
    category: str
    recovery_action: str
    operation: str
    contract_lineage: str | None
    contract_version: int | None
    operation_symbol: str | None
    symbol_path: tuple[str, ...]
    source_span: SourceSpan | None
    fixes: tuple[str, ...]
    trace_id: UUID | None
    incident_id: UUID | None
    authorization_diagnostic: str | None = None
    idempotency_diagnostic: str | None = None
    resource: ExecutionLimitResource | None = None


class RiffDbApplicationError(Exception):
    def __init__(self, details: ApplicationErrorDetails) -> None:
        self.details = details
        suffix = f" ({'.'.join(details.symbol_path)})" if details.symbol_path else ""
        diagnostic = details.authorization_diagnostic or details.idempotency_diagnostic
        diag = f" [diagnostic: {diagnostic}]" if diagnostic else ""
        super().__init__(
            f"{details.code.value}: {details.message}{suffix}{diag} [{details.operation}]"
        )


class InvalidInput(Exception):
    pass


class ProtocolError(Exception):
    pass


class ConnectionFailure(Exception):
    pass

# Compiled saga views (ADR-0334, ADR-0409). The generated saga facade sends
# the request the Rust client sends and decodes the result here, so every
# binding shares one closed status and disposition set.
MAX_SAGA_WAIT: timedelta = timedelta(seconds=30)
_MAX_SAGA_JSON_CHARS = 65536

SagaStatus = Literal[
    "running_forward",
    "compensating",
    "completed",
    "aborted_clean",
    "aborted_uncompensated",
    "compensated",
    "blocked_retryable",
    "blocked_authority",
    "compensation_failed",
]
SagaDisposition = Literal["admitted", "replayed", "observed"]
_SAGA_STATUSES: frozenset[str] = frozenset(get_args(SagaStatus))
_SAGA_DISPOSITIONS: frozenset[str] = frozenset(get_args(SagaDisposition))


@dataclass(frozen=True, slots=True, kw_only=True)
class SagaStep:
    step_index: int
    step_name: str
    direction: str
    command_name: str
    outcome_id: int
    outcome_name: str
    effect_disposition: str
    step_idempotency_key: str


@dataclass(frozen=True, slots=True, kw_only=True)
class SagaInstanceView:
    saga_id: str
    saga_name: str
    execution_role: str
    status: SagaStatus
    disposition: SagaDisposition
    revision: int
    fencing_token: int
    current_step_index: int
    cancel_requested: bool
    retry_count: int
    step_count: int
    terminal_outcome_name: str | None
    diagnostic_reason: str | None
    step_ledger: tuple[SagaStep, ...]
    step_ledger_json: str
    terminal_outcome_json: str
    # The contract version and saga plan hash the instance was started under
    # and stays pinned to (ADR-0409 Amendment 1): data about the instance,
    # never checked against the facade's own identity.
    contract_version: int
    plan_hash: str


@dataclass(frozen=True, slots=True, kw_only=True)
class SagaStartResult:
    disposition: SagaDisposition
    instance: SagaInstanceView


def saga_wait_millis(wait: timedelta) -> int:
    """Encodes a saga wait as `__await_millis`, refusing one above 30 s."""
    if not isinstance(wait, timedelta) or wait < timedelta(0) or wait > MAX_SAGA_WAIT:
        raise InvalidInput("saga wait must be between zero and 30 seconds")
    return wait // timedelta(milliseconds=1)


def saga_operation_input(
    operation: str, saga_id: str, wait: timedelta | None = None
) -> dict[str, object]:
    """Builds the get, await, cancel or resume request for one saga identity."""
    if operation not in ("get", "await", "cancel", "resume") or not isinstance(saga_id, str):
        raise InvalidInput("invalid generated saga operation")
    if (operation == "await") != (wait is not None):
        raise InvalidInput("only a saga await carries a wait")
    request: dict[str, object] = {
        "__saga_op": {"kind": "string", "value": operation},
        "saga_id": {"kind": "string", "value": saga_id},
    }
    if wait is not None:
        request["__await_millis"] = {"kind": "u64", "value": saga_wait_millis(wait)}
    return request


def _saga_text(fields: dict[str, object], name: str) -> str:
    value = fields[name]
    if not isinstance(value, str):
        raise ValueError
    return value


def _saga_unsigned(fields: dict[str, object], name: str, maximum: int) -> int:
    value = fields[name]
    if type(value) is not int or not 0 <= value <= maximum:
        raise ValueError
    return value


def _saga_optional_text(fields: dict[str, object], name: str) -> str | None:
    value = fields[name]
    if value is None or isinstance(value, str):
        return value
    raise ValueError


def _saga_ledger(text: str) -> tuple[SagaStep, ...]:
    if len(text) > _MAX_SAGA_JSON_CHARS:
        raise ValueError
    entries = json.loads(text)
    if not isinstance(entries, list):
        raise ValueError
    steps = []
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError
        steps.append(
            SagaStep(
                step_index=_saga_unsigned(entry, "step_index", 0xFFFF),
                step_name=_saga_text(entry, "step_name"),
                direction=_saga_text(entry, "direction"),
                command_name=_saga_text(entry, "command_name"),
                outcome_id=_saga_unsigned(entry, "outcome_id", 0xFFFF_FFFF),
                outcome_name=_saga_text(entry, "outcome_name"),
                effect_disposition=_saga_text(entry, "effect_disposition"),
                step_idempotency_key=_saga_text(entry, "step_idempotency_key"),
            )
        )
    return tuple(steps)


def decode_saga_view(outcome: object) -> SagaInstanceView | None:
    """Decodes a saga result: None for `not_found`, ProtocolError for anything
    outside the closed status and disposition sets (ADR-0409 decisions 4, 5)."""
    try:
        if not isinstance(outcome, dict):
            raise ValueError
        disposition = _saga_text(outcome, "disposition")
        status = _saga_text(outcome, "status")
        if disposition == "not_found":
            if status != "not_found":
                raise ValueError
            return None
        if disposition not in _SAGA_DISPOSITIONS or status not in _SAGA_STATUSES:
            raise ValueError
        step_ledger_json = _saga_text(outcome, "step_ledger_json")
        terminal_outcome_json = _saga_text(outcome, "terminal_outcome_json")
        if len(terminal_outcome_json) > _MAX_SAGA_JSON_CHARS:
            raise ValueError
        step_count = _saga_unsigned(outcome, "step_count", 2**64 - 1)
        cancel_requested = outcome["cancel_requested"]
        if not isinstance(cancel_requested, bool):
            raise ValueError
        view = SagaInstanceView(
            saga_id=_saga_text(outcome, "saga_id"),
            saga_name=_saga_text(outcome, "saga_name"),
            execution_role=_saga_text(outcome, "execution_role"),
            status=status,  # type: ignore[arg-type]
            disposition=disposition,  # type: ignore[arg-type]
            revision=_saga_unsigned(outcome, "revision", 2**64 - 1),
            fencing_token=_saga_unsigned(outcome, "fencing_token", 2**64 - 1),
            current_step_index=_saga_unsigned(outcome, "current_step_index", 0xFFFF),
            cancel_requested=cancel_requested,
            retry_count=_saga_unsigned(outcome, "retry_count", 0xFF),
            step_count=step_count,
            terminal_outcome_name=_saga_optional_text(outcome, "terminal_outcome_name"),
            diagnostic_reason=_saga_optional_text(outcome, "diagnostic_reason"),
            step_ledger=_saga_ledger(step_ledger_json),
            step_ledger_json=step_ledger_json,
            terminal_outcome_json=terminal_outcome_json,
            contract_version=_saga_unsigned(outcome, "contract_version", 2**64 - 1),
            plan_hash=_saga_text(outcome, "plan_hash"),
        )
        if len(view.step_ledger) != step_count or view.contract_version == 0:
            raise ValueError
        if len(view.plan_hash) != 64 or any(c not in "0123456789abcdef" for c in view.plan_hash):
            raise ValueError
        return view
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ProtocolError("RiffDB returned an invalid saga view") from None


def decode_saga_start(outcome: object, *, contract_version: int, plan_hash: str) -> SagaStartResult:
    """Decodes a saga start result, which always carries an instance.

    The instance must name the caller's own contract version and saga plan
    hash (ADR-0409 Amendment 1); any other identity is a protocol error.
    """
    view = decode_saga_view(outcome)
    if view is None:
        raise ProtocolError("RiffDB returned no saga instance for a start")
    if view.contract_version != contract_version or view.plan_hash != plan_hash:
        raise ProtocolError("RiffDB returned a saga start under another identity")
    return SagaStartResult(disposition=view.disposition, instance=view)



class OutcomeUnknown(Exception):
    pass


class OutcomeRecoveryUnsupported(OutcomeUnknown):
    """The command outcome is unknown and the server cannot recover it.

    The server predates the outcome recovery call. Nothing else was tried in
    its place: upgrade the server.
    """


class UnsupportedTransportOperation(Exception):
    """The connected transport cannot carry this operation.

    Raised before any request is sent, so no command was submitted. The local
    driver socket carries named queries, commands, and vector inspection only;
    event consumers, contextual subscriptions and reactions, and live queries
    require a gRPC endpoint (``connect_uri``/``connect_verified_tls``).
    """


_AUTHORIZATION_DIAGNOSTIC_CODES: frozenset[str] = frozenset(
    {
        "missing_permission",
        "scan_budget_exceeded",
        "tenant_scope_mismatch",
        "partition_scope_mismatch",
        "field_visibility_denied",
        "row_policy_denied",
        "approval_required",
        "delegation_exceeds_authority",
        "inactive_or_stale_capability",
    }
)

_IDEMPOTENCY_DIAGNOSTIC_CODES: frozenset[str] = frozenset(
    {
        "key_held_by_another_capability",
    }
)


def _translate_native(error: BaseException, *, mutating: bool = False) -> Exception:
    error_type = type(error)
    if not isinstance(error, Exception):
        if (
            error_type.__module__ == "pyo3_runtime"
            and error_type.__name__ == "PanicException"
        ):
            if mutating:
                return OutcomeUnknown("the command outcome remains unknown")
            return ProtocolError("the native RiffDB client failed")
        raise error
    if not isinstance(error, _native.NativeError) or len(error.args) != 2:
        if mutating:
            return OutcomeUnknown("the command outcome remains unknown")
        return ProtocolError("the native RiffDB client failed")
    kind, encoded = error.args
    if kind == "invalid_input":
        return InvalidInput("application input is invalid")
    if kind == "protocol_error":
        return ProtocolError("the RiffDB peer returned an invalid application response")
    if kind == "connection_failure":
        return ConnectionFailure("the RiffDB transport is unavailable")
    if kind == "outcome_unknown":
        return OutcomeUnknown("the command outcome remains unknown")
    if kind == "outcome_recovery_unsupported":
        return OutcomeRecoveryUnsupported(
            "the server does not support outcome recovery; upgrade the server"
        )
    if kind == "unsupported_transport":
        return UnsupportedTransportOperation(
            "reactive operations (event consumers, contextual subscriptions and "
            "reactions, live queries) are not supported over the RiffDB driver "
            "socket; connect to a gRPC endpoint to use them"
        )
    if kind == "application":
        try:
            value = json.loads(encoded)
            span = value.get("source_span")
            auth_diag = value.get("authorization_diagnostic")
            if auth_diag is not None and (
                value["code"] != "RDB-AUTH-0214"
                or not isinstance(auth_diag, str)
                or auth_diag not in _AUTHORIZATION_DIAGNOSTIC_CODES
            ):
                raise ValueError("invalid authorization_diagnostic")
            idem_diag = value.get("idempotency_diagnostic")
            if idem_diag is not None and (
                value["code"] != "RDB-COMMAND-0101"
                or not isinstance(idem_diag, str)
                or idem_diag not in _IDEMPOTENCY_DIAGNOSTIC_CODES
            ):
                raise ValueError("invalid idempotency_diagnostic")
            code = ApplicationErrorCode(value["code"])
            raw_resource = value.get("resource")
            resource = None if raw_resource is None else ExecutionLimitResource(raw_resource)
            if resource is not None and code is not ApplicationErrorCode.COMMAND_EXECUTION_FAILED:
                raise ValueError("invalid execution resource")
            details = ApplicationErrorDetails(
                code=code,
                message=value["message"],
                category=value["category"],
                recovery_action=value["recovery_action"],
                operation=value["operation"],
                contract_lineage=value.get("contract_lineage"),
                contract_version=value.get("contract_version"),
                operation_symbol=value.get("operation_symbol"),
                symbol_path=tuple(value["symbol_path"]),
                source_span=None if span is None else SourceSpan(span["start"], span["end"]),
                fixes=tuple(value["fixes"]),
                trace_id=None if value.get("trace_id") is None else UUID(value["trace_id"]),
                incident_id=(
                    None if value.get("incident_id") is None else UUID(value["incident_id"])
                ),
                authorization_diagnostic=auth_diag,
                idempotency_diagnostic=idem_diag,
                resource=resource,
            )
            return RiffDbApplicationError(details)
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            return ProtocolError("the native RiffDB error response was invalid")
    return ProtocolError("the native RiffDB error classification was invalid")


class SyncApplicationTransport:
    __slots__ = ("_client", "_closed", "_tenant")

    def __init__(
        self,
        client: _native._SyncClient,
        tenant: str | None = None,
    ) -> None:
        resolved_tenant = tenant if tenant is not None else os.environ.get("RIFFDB_TENANT")
        self._client = client
        self._closed = False
        self._tenant = None if resolved_tenant is None else _validate_tenant(resolved_tenant)

    @property
    def tenant(self) -> str | None:
        return self._tenant

    @classmethod
    def connect_driver_socket(
        cls,
        socket_path: str,
        metadata: CallMetadata = CallMetadata(),
        *,
        role: str | None = None,
    ) -> Self:
        try:
            return cls(
                _native._SyncClient.connect_driver_socket(
                    socket_path, metadata._native_value(), role
                ),
                tenant=metadata.tenant,
            )
        except BaseException as error:
            raise _translate_native(error) from None

    @classmethod
    def connect_uri(cls, endpoint: str, metadata: CallMetadata) -> Self:
        try:
            return cls(
                _native._SyncClient.connect_uri(endpoint, metadata._native_value()),
                tenant=metadata.tenant,
            )
        except BaseException as error:
            raise _translate_native(error) from None

    @classmethod
    def connect_verified_tls(cls, config: VerifiedTlsConfig, metadata: CallMetadata) -> Self:
        try:
            return cls(
                _native._SyncClient.connect_verified_tls(
                    config.endpoint,
                    config.trust_root,
                    config.server_name,
                    config.pool_connections,
                    config.streams_per_connection,
                    metadata._native_value(),
                ),
                tenant=metadata.tenant,
            )
        except BaseException as error:
            raise _translate_native(error) from None

    @classmethod
    def connect_from_env(
        cls,
        prefix: str | None = None,
        *,
        driver_socket: str | None = None,
        endpoint: str | None = None,
        credential: BearerCredential | None = None,
        credential_file: str | None = None,
        database: DatabaseAlias | str | None = None,
        trust_root: str | None = None,
        server_name: str | None = None,
        tenant: str | None = None,
        role: str | None = None,
        pool_connections: int = 4,
        streams_per_connection: int = 64,
    ) -> Self:
        resolved_endpoint, tls_config, metadata = _resolve_client_env(
            prefix,
            driver_socket=driver_socket,
            endpoint=endpoint,
            credential=credential,
            credential_file=credential_file,
            database=database,
            trust_root=trust_root,
            server_name=server_name,
            tenant=tenant,
            role=role,
            pool_connections=pool_connections,
            streams_per_connection=streams_per_connection,
        )
        if tls_config is not None:
            return cls.connect_verified_tls(tls_config, metadata)
        return cls.connect_uri(resolved_endpoint, metadata)

    def close(self) -> None:
        if not self._closed:
            try:
                self._client.close()
                self._closed = True
            except BaseException as error:
                raise _translate_native(error) from None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    def _execute_named_query(self, **request: object) -> TypedQueryResult[dict[str, object]]:
        self._require_open()
        options = request.pop("options")
        assert isinstance(options, QueryOptions)
        request["cursor"] = options.cursor
        request["read_after_commit"] = options.read_after_commit
        request["query_consistency"] = options.consistency
        request["maximum_attempts"] = options.maximum_attempts
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            return _query_result(json.loads(self._client.execute_named_query(encoded)))
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    def _execute_command(self, **request: object) -> TypedCommandResult[dict[str, object]]:
        self._require_open()
        attempts = request.pop("attempts")
        assert isinstance(attempts, AttemptBudget)
        request["maximum_submissions"] = attempts.maximum_submissions
        expected_plan = request["plan_hash"]
        expected_version = request["contract_version"]
        # A saga get, await, cancel, or resume answers with the instance's own
        # identity, so its result is not checked against the facade's
        # (ADR-0409 Amendment 1); the instance identity is in the saga view.
        by_identity = request.get("by_identity") is True
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            result = _command_result(json.loads(self._client.execute_command(encoded)))
            if not by_identity and (
                result.plan_hash != expected_plan or result.contract_version != expected_version
            ):
                raise ProtocolError("RiffDB application identity mismatch")
            return result
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error, mutating=True) from None

    def _inspect_vector_state(
        self, **request: object
    ) -> TypedVectorInspectionResult[VectorStalenessResult | VectorModelVersionResult]:
        self._require_open()
        options = request.pop("options")
        assert isinstance(options, VectorInspectionOptions)
        request["cursor"] = None if options.cursor is None else options.cursor.hex()
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            return _vector_inspection_result(
                json.loads(self._client.inspect_vector_state(encoded))
            )
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    def _command_batch(
        self,
        inputs: Sequence[T],
        options: CommandBatchOptions,
        operation: Callable[[T], TypedCommandResult[U]],
        progress: Callable[[CommandBatchProgress], None] | None,
    ) -> CommandBatchResult[U]:
        return _sync_batch(inputs, options, operation, progress)

    def _require_open(self) -> None:
        if self._closed:
            raise ConnectionFailure("transport is closed")


class AsyncApplicationTransport:
    __slots__ = ("_client", "_closed", "_tenant")

    def __init__(
        self,
        client: _native._AsyncClient,
        tenant: str | None = None,
    ) -> None:
        resolved_tenant = tenant if tenant is not None else os.environ.get("RIFFDB_TENANT")
        self._client = client
        self._closed = False
        self._tenant = None if resolved_tenant is None else _validate_tenant(resolved_tenant)

    @property
    def tenant(self) -> str | None:
        return self._tenant

    @classmethod
    async def connect_driver_socket(
        cls,
        socket_path: str,
        metadata: CallMetadata = CallMetadata(),
        *,
        role: str | None = None,
    ) -> Self:
        try:
            return cls(
                await _native.connect_async_driver_socket(
                    socket_path, metadata._native_value(), role
                ),
                tenant=metadata.tenant,
            )
        except BaseException as error:
            raise _translate_native(error) from None

    @classmethod
    async def connect_uri(cls, endpoint: str, metadata: CallMetadata) -> Self:
        try:
            return cls(
                await _native.connect_async(endpoint, metadata._native_value()),
                tenant=metadata.tenant,
            )
        except BaseException as error:
            raise _translate_native(error) from None

    @classmethod
    async def connect_verified_tls(
        cls, config: VerifiedTlsConfig, metadata: CallMetadata
    ) -> Self:
        try:
            return cls(
                await _native.connect_async_verified_tls(
                    config.endpoint,
                    config.trust_root,
                    config.server_name,
                    config.pool_connections,
                    config.streams_per_connection,
                    metadata._native_value(),
                ),
                tenant=metadata.tenant,
            )
        except BaseException as error:
            raise _translate_native(error) from None

    @classmethod
    async def connect_from_env(
        cls,
        prefix: str | None = None,
        *,
        driver_socket: str | None = None,
        endpoint: str | None = None,
        credential: BearerCredential | None = None,
        credential_file: str | None = None,
        database: DatabaseAlias | str | None = None,
        trust_root: str | None = None,
        server_name: str | None = None,
        tenant: str | None = None,
        role: str | None = None,
        pool_connections: int = 4,
        streams_per_connection: int = 64,
    ) -> Self:
        resolved_endpoint, tls_config, metadata = _resolve_client_env(
            prefix,
            driver_socket=driver_socket,
            endpoint=endpoint,
            credential=credential,
            credential_file=credential_file,
            database=database,
            trust_root=trust_root,
            server_name=server_name,
            tenant=tenant,
            role=role,
            pool_connections=pool_connections,
            streams_per_connection=streams_per_connection,
        )
        if tls_config is not None:
            return await cls.connect_verified_tls(tls_config, metadata)
        return await cls.connect_uri(resolved_endpoint, metadata)

    async def close(self) -> None:
        if not self._closed:
            try:
                await self._client.close()
                self._closed = True
            except BaseException as error:
                raise _translate_native(error) from None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        await self.close()

    async def _execute_named_query(self, **request: object) -> TypedQueryResult[dict[str, object]]:
        self._require_open()
        options = request.pop("options")
        assert isinstance(options, QueryOptions)
        request["cursor"] = options.cursor
        request["read_after_commit"] = options.read_after_commit
        request["query_consistency"] = options.consistency
        request["maximum_attempts"] = options.maximum_attempts
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            return _query_result(json.loads(await self._client.execute_named_query(encoded)))
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    async def _execute_command(self, **request: object) -> TypedCommandResult[dict[str, object]]:
        self._require_open()
        attempts = request.pop("attempts")
        assert isinstance(attempts, AttemptBudget)
        request["maximum_submissions"] = attempts.maximum_submissions
        expected_plan = request["plan_hash"]
        expected_version = request["contract_version"]
        # A saga get, await, cancel, or resume answers with the instance's own
        # identity, so its result is not checked against the facade's
        # (ADR-0409 Amendment 1); the instance identity is in the saga view.
        by_identity = request.get("by_identity") is True
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            result = _command_result(json.loads(await self._client.execute_command(encoded)))
            if not by_identity and (
                result.plan_hash != expected_plan or result.contract_version != expected_version
            ):
                raise ProtocolError("RiffDB application identity mismatch")
            return result
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error, mutating=True) from None

    async def _inspect_vector_state(
        self, **request: object
    ) -> TypedVectorInspectionResult[VectorStalenessResult | VectorModelVersionResult]:
        self._require_open()
        options = request.pop("options")
        assert isinstance(options, VectorInspectionOptions)
        request["cursor"] = None if options.cursor is None else options.cursor.hex()
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            return _vector_inspection_result(
                json.loads(await self._client.inspect_vector_state(encoded))
            )
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    async def _consume_event_batch(self, **request: object) -> dict[str, object]:
        self._require_open()
        request.setdefault("batch_limit", 1)
        request.setdefault("in_flight_limit", 16)
        request.setdefault("lease_seconds", 60)
        request.setdefault("maximum_wait_nanos", 0)
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            batch = json.loads(await self._client.consume_event_stream(encoded))
            if (
                not isinstance(batch, dict)
                or not isinstance(batch.get("events"), list)
                or not isinstance(batch.get("status"), dict)
                or batch.get("disposition")
                not in {"ready", "wait_timed_out", "bounded_progress"}
                or not isinstance(batch.get("wait_timed_out"), bool)
            ):
                raise ProtocolError("the native RiffDB event response was invalid")
            events: list[dict[str, object]] = []
            for raw in batch["events"]:
                if not isinstance(raw, dict) or not isinstance(raw.get("fields"), dict):
                    raise ProtocolError("the native RiffDB event delivery was invalid")
                events.append(
                    {
                        "type": raw.get("type"),
                        **raw["fields"],
                        "_delivery": {
                            key: value for key, value in raw.items() if key != "fields"
                        },
                    }
                )
            return {**batch, "events": events}
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    async def _consume_event_stream(self, **request: object) -> AsyncIterator[dict[str, object]]:
        request.setdefault("maximum_wait_nanos", 30_000_000_000)
        while not self._closed:
            batch = await self._consume_event_batch(**request)
            events = batch["events"]
            assert isinstance(events, list)
            for event in events:
                yield event

    async def _consume_contextual_subscription(
        self, **request: object
    ) -> dict[str, object] | None:
        self._require_open()
        request.setdefault("maximum_wait_nanos", 30_000_000_000)
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            batch = json.loads(await self._client.consume_contextual_subscription(encoded))
            if not isinstance(batch, dict) or not isinstance(batch.get("items"), list):
                raise ProtocolError("the native RiffDB contextual response was invalid")
            items = batch["items"]
            if len(items) > 1 or any(not isinstance(item, dict) for item in items):
                raise ProtocolError("the native RiffDB contextual work item was invalid")
            return items[0] if items else None
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    async def _acknowledge_contextual_item(self, **request: object) -> str:
        return await self._mutate_contextual_item(request, "ack", 0)

    async def _negative_acknowledge_contextual_item(self, **request: object) -> str:
        retry_delay = request.pop("retry_delay_nanos", 0)
        if type(retry_delay) is not int:
            raise InvalidInput("contextual retry delay is invalid")
        return await self._mutate_contextual_item(request, "nack", retry_delay)

    async def _mutate_contextual_item(
        self, request: dict[str, object], action: str, retry_delay_nanos: int
    ) -> str:
        self._require_open()
        item = request.pop("item", None)
        try:
            request.update(
                action=action,
                event_id=getattr(item, "event_id"),
                lease_token=getattr(item, "lease_token"),
                history_incarnation=getattr(item, "history_incarnation"),
                retry_delay_nanos=retry_delay_nanos,
            )
            encoded = json.dumps(request, separators=(",", ":"))
            result = json.loads(await self._client.mutate_contextual_subscription(encoded))
            if not isinstance(result, dict) or not isinstance(result.get("result"), str):
                raise ProtocolError("the native RiffDB contextual mutation was invalid")
            return str(result["result"])
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except (AttributeError, TypeError):
            raise InvalidInput("contextual work item evidence is invalid") from None
        except BaseException as error:
            raise _translate_native(error) from None

    async def _contextual_subscription_status(
        self, **request: object
    ) -> dict[str, object] | None:
        self._require_open()
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            result = json.loads(await self._client.contextual_subscription_status(encoded))
            if result is not None and not isinstance(result, dict):
                raise ProtocolError("the native RiffDB contextual status was invalid")
            return result
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    async def _execute_contextual_reaction(
        self, **request: object
    ) -> TypedCommandResult[dict[str, object]]:
        self._require_open()
        expected_plan = request["plan_hash"]
        expected_version = request["contract_version"]
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            result = _command_result(
                json.loads(await self._client.execute_contextual_reaction(encoded))
            )
            if result.plan_hash != expected_plan or result.contract_version != expected_version:
                raise ProtocolError("RiffDB contextual reaction identity mismatch")
            return result
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error, mutating=True) from None

    async def _acknowledge_event(
        self,
        *,
        event_id: str,
        lease_token: str,
        history_incarnation: int,
        **identity: object,
    ) -> str:
        """Acknowledges one lease: a batch of one (ADR-0421)."""
        answers = await self._acknowledge_events(
            leases=[{"event_id": event_id, "lease_token": lease_token}],
            history_incarnation=history_incarnation,
            **identity,
        )
        if len(answers) != 1:
            raise ProtocolError("the native RiffDB consumer mutation was invalid")
        return answers[0].result

    async def _acknowledge_events(
        self,
        *,
        leases: list[dict[str, str]],
        history_incarnation: int,
        **identity: object,
    ) -> tuple[EventAcknowledgement, ...]:
        """Acknowledges 1 to 64 leases of one consumer in one request, in
        strictly ascending event order, answered per lease in order
        (ADR-0421)."""
        self._require_open()
        if not 1 <= len(leases) <= MAX_ACKNOWLEDGEMENT_LEASES:
            raise InvalidInput("an acknowledgement carries 1 to 64 leases")
        try:
            encoded = json.dumps(
                {**identity, "leases": leases, "history_incarnation": history_incarnation},
                separators=(",", ":"),
            )
            result = json.loads(await self._client.acknowledge_events(encoded))
            answers = result.get("acknowledgements") if isinstance(result, dict) else None
            if (
                not isinstance(answers, list)
                or len(answers) != len(leases)
                or any(
                    not isinstance(answer, dict)
                    or answer.get("event_id") != lease["event_id"]
                    or not isinstance(answer.get("result"), str)
                    for answer, lease in zip(answers, leases, strict=True)
                )
            ):
                raise ProtocolError("the native RiffDB consumer mutation was invalid")
            return tuple(
                EventAcknowledgement(event_id=str(answer["event_id"]), result=str(answer["result"]))
                for answer in answers
            )
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    async def _negative_acknowledge_event(self, **request: object) -> str:
        request["action"] = "nack"
        return await self._mutate_event_consumer(request)

    async def _mutate_event_consumer(self, request: dict[str, object]) -> str:
        self._require_open()
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            result = json.loads(await self._client.mutate_event_consumer(encoded))
            if not isinstance(result, dict) or not isinstance(result.get("result"), str):
                raise ProtocolError("the native RiffDB consumer mutation was invalid")
            return str(result["result"])
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    async def _seek_event_consumer(self, **request: object) -> str:
        self._require_open()
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            result = json.loads(await self._client.seek_event_consumer(encoded))
            if not isinstance(result, dict) or not isinstance(result.get("result"), str):
                raise ProtocolError("the native RiffDB consumer seek was invalid")
            return str(result["result"])
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    async def _event_consumer_status(self, **request: object) -> dict[str, object] | None:
        self._require_open()
        try:
            encoded = json.dumps(request, separators=(",", ":"))
            result = json.loads(await self._client.event_consumer_status(encoded))
            if result is not None and not isinstance(result, dict):
                raise ProtocolError("the native RiffDB consumer status was invalid")
            return result
        except (
            ProtocolError,
            InvalidInput,
            RiffDbApplicationError,
            ConnectionFailure,
            OutcomeUnknown,
        ):
            raise
        except BaseException as error:
            raise _translate_native(error) from None

    async def _watch_named_query(self, **request: object) -> AsyncIterator[dict[str, object]]:
        self._require_open()
        cursor = request.get("cursor")
        while not self._closed:
            request["cursor"] = cursor
            try:
                encoded = json.dumps(request, separators=(",", ":"))
                update = json.loads(await self._client.watch_named_query(encoded))
                if not isinstance(update, dict) or not isinstance(update.get("type"), str):
                    raise ProtocolError("the native RiffDB live update was invalid")
                yield update
                if update["type"] == "terminal":
                    return
                next_cursor = update.get("cursor")
                if not isinstance(next_cursor, str):
                    raise ProtocolError("the native RiffDB live cursor was invalid")
                cursor = next_cursor
            except (
                ProtocolError,
                InvalidInput,
                RiffDbApplicationError,
                ConnectionFailure,
                OutcomeUnknown,
            ):
                raise
            except BaseException as error:
                raise _translate_native(error) from None

    async def _command_batch(
        self,
        inputs: Sequence[T],
        options: CommandBatchOptions,
        operation: Callable[[T], Awaitable[TypedCommandResult[U]]],
        progress: Callable[[CommandBatchProgress], None] | None,
    ) -> CommandBatchResult[U]:
        import asyncio

        _validate_batch(inputs, options)
        semaphore = asyncio.Semaphore(options.concurrency)

        async def run(index: int, item: T) -> CommandBatchItem[U]:
            async with semaphore:
                try:
                    return CommandBatchItem(index=index, result=await operation(item))
                except Exception as error:
                    return CommandBatchItem(index=index, error=error)

        items = list(
            await asyncio.gather(
                *(run(index, inputs[index]) for index in range(options.checkpoint, len(inputs)))
            )
        )
        checkpoint = _report_batch(items, options.checkpoint, len(inputs), progress)
        return CommandBatchResult(tuple(items), checkpoint)

    def _require_open(self) -> None:
        if self._closed:
            raise ConnectionFailure("transport is closed")


def _query_result(value: object) -> TypedQueryResult[dict[str, object]]:
    if not isinstance(value, dict) or not isinstance(value.get("identity"), dict):
        raise ProtocolError("invalid RiffDB query response")
    identity = QueryResponseIdentity(**value["identity"])
    result = value.get("value")
    if not isinstance(result, dict):
        raise ProtocolError("invalid RiffDB query response")
    cursor = value.get("next_cursor")
    disposition = value.get("disposition", "page")
    if disposition not in ("page", "bounded_progress") or (
        disposition == "bounded_progress" and (not isinstance(cursor, str) or not cursor)
    ):
        raise ProtocolError("invalid RiffDB query page disposition")
    return TypedQueryResult(
        identity, result, int(value["application_head"]), cursor, disposition
    )


def _command_result(value: object) -> TypedCommandResult[dict[str, object]]:
    if not isinstance(value, dict) or not isinstance(value.get("outcome"), dict):
        raise ProtocolError("invalid RiffDB command response")
    return TypedCommandResult(
        value["outcome"],
        value.get("commit_sequence"),
        int(value["contract_version"]),
        str(value["plan_hash"]),
        bool(value["replayed"]),
        value.get("outcome_uri"),
    )


def _vector_inspection_result(
    value: object,
) -> TypedVectorInspectionResult[VectorStalenessResult | VectorModelVersionResult]:
    if not isinstance(value, dict) or not isinstance(value.get("kind"), str):
        raise ProtocolError("invalid RiffDB vector inspection response")
    try:
        kind = value["kind"]
        if kind == "staleness_summary":
            expected = {
                "kind",
                "total_entities",
                "stale_count",
                "stale_entity_count_threshold",
                "slo_breached",
            }
            if set(value) != expected:
                raise ValueError
            result: VectorStalenessResult | VectorModelVersionResult = VectorStalenessSummary(
                total_entities=_vector_u64(value["total_entities"]),
                stale_count=_vector_u64(value["stale_count"]),
                stale_entity_count_threshold=_vector_u64(
                    value["stale_entity_count_threshold"]
                ),
                slo_breached=_vector_bool(value["slo_breached"]),
            )
            cursor = None
        elif kind == "model_version_summary":
            expected = {"kind", "current_count", "outdated_count"}
            if set(value) != expected:
                raise ValueError
            result = VectorModelVersionSummary(
                current_count=_vector_u64(value["current_count"]),
                outdated_count=_vector_u64(value["outdated_count"]),
            )
            cursor = None
        elif kind in {"stale_entities", "outdated_model_entities"}:
            expected = {"kind", "items", "next_cursor", "observed_frontier"}
            if set(value) != expected or not isinstance(value["items"], list):
                raise ValueError
            cursor_value = value["next_cursor"]
            cursor = None if cursor_value is None else _vector_hex_bytes(cursor_value)
            if kind == "stale_entities":
                items = tuple(
                    VectorStalenessItem(
                        entity_key=_vector_hex_bytes(item["entity_key"]),
                        newest_source_write=_vector_u64(item["newest_source_write"]),
                        embedding_write=(
                            None
                            if item["embedding_write"] is None
                            else _vector_u64(item["embedding_write"])
                        ),
                    )
                    for item in value["items"]
                    if isinstance(item, dict)
                    and set(item)
                    == {"entity_key", "newest_source_write", "embedding_write"}
                )
                if len(items) != len(value["items"]):
                    raise ValueError
                result = VectorStaleEntities(
                    items, _vector_u64(value["observed_frontier"])
                )
            else:
                model_items = tuple(
                    VectorModelVersionItem(
                        entity_key=_vector_hex_bytes(item["entity_key"]),
                        model=_vector_string(item["model"]),
                        model_version=_vector_string(item["model_version"]),
                        embedding_write=_vector_u64(item["embedding_write"]),
                    )
                    for item in value["items"]
                    if isinstance(item, dict)
                    and set(item)
                    == {"entity_key", "model", "model_version", "embedding_write"}
                )
                if len(model_items) != len(value["items"]):
                    raise ValueError
                result = VectorOutdatedModelEntities(
                    model_items, _vector_u64(value["observed_frontier"])
                )
        else:
            raise ValueError
        return TypedVectorInspectionResult(result, cursor)
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ProtocolError("invalid RiffDB vector inspection response") from None


def _vector_u64(value: object) -> int:
    if type(value) is not int or not 0 <= value <= (1 << 64) - 1:
        raise ValueError
    return value


def _vector_bool(value: object) -> bool:
    if type(value) is not bool:
        raise ValueError
    return value


def _vector_string(value: object) -> str:
    if type(value) is not str:
        raise ValueError
    return value


def _vector_hex_bytes(value: object) -> bytes:
    return bytes.fromhex(_vector_string(value))


def _validate_batch(inputs: Sequence[object], options: CommandBatchOptions) -> None:
    if (
        not 1 <= len(inputs) <= 4096
        or type(options.concurrency) is not int
        or not 1 <= options.concurrency <= MAX_COMMAND_BATCH_CONCURRENCY
    ):
        raise InvalidInput("command batch bounds are invalid")
    if type(options.checkpoint) is not int or not 0 <= options.checkpoint <= len(inputs):
        raise InvalidInput("command batch checkpoint is invalid")


def _report_batch[T](
    items: Sequence[CommandBatchItem[T]],
    checkpoint: int,
    total: int,
    progress: Callable[[CommandBatchProgress], None] | None,
) -> int:
    completed = checkpoint
    contiguous = checkpoint
    succeeded_indexes: set[int] = set()
    for item in sorted(items, key=lambda value: value.index):
        completed += 1
        if item.error is None and item.result is not None:
            succeeded_indexes.add(item.index)
            while contiguous in succeeded_indexes:
                contiguous += 1
        if progress is not None:
            progress(CommandBatchProgress(completed, total, contiguous))
    return contiguous


def _sync_batch(
    inputs: Sequence[T],
    options: CommandBatchOptions,
    operation: Callable[[T], TypedCommandResult[U]],
    progress: Callable[[CommandBatchProgress], None] | None,
) -> CommandBatchResult[U]:
    from concurrent.futures import ThreadPoolExecutor, as_completed

    _validate_batch(inputs, options)
    items: list[CommandBatchItem[U]] = []
    with ThreadPoolExecutor(
        max_workers=options.concurrency, thread_name_prefix="riffdb-command"
    ) as pool:
        futures = {
            pool.submit(operation, inputs[index]): index
            for index in range(options.checkpoint, len(inputs))
        }
        for future in as_completed(futures):
            index = futures[future]
            try:
                items.append(CommandBatchItem(index=index, result=future.result()))
            except Exception as error:
                items.append(CommandBatchItem(index=index, error=error))
    items.sort(key=lambda value: value.index)
    checkpoint = _report_batch(items, options.checkpoint, len(inputs), progress)
    return CommandBatchResult(tuple(items), checkpoint)


__all__ = [
    "ApplicationErrorCode",
    "ApplicationErrorDetails",
    "AsyncApplicationTransport",
    "AttemptBudget",
    "BearerCredential",
    "CallMetadata",
    "CommandBatchItem",
    "CommandBatchOptions",
    "MAX_COMMAND_BATCH_CONCURRENCY",
    "CommandBatchProgress",
    "CommandBatchResult",
    "ConnectionFailure",
    "DatabaseAlias",
    "EventAcknowledgement",
    "ExecutionLimitResource",
    "InvalidInput",
    "MAX_ACKNOWLEDGEMENT_LEASES",
    "Money",
    "OutcomeRecoveryUnsupported",
    "OutcomeUnknown",
    "PATCH_MISSING",
    "Patch",
    "ProtocolError",
    "QueryOptions",
    "QueryConsistency",
    "QueryResponseIdentity",
    "RiffDate",
    "RiffDbApplicationError",
    "MAX_SAGA_WAIT",
    "SagaDisposition",
    "SagaInstanceView",
    "SagaStartResult",
    "SagaStatus",
    "SagaStep",
    "decode_saga_start",
    "decode_saga_view",
    "saga_operation_input",
    "saga_wait_millis",
    "SourceSpan",
    "SyncApplicationTransport",
    "Timestamp",
    "TraceParent",
    "TypedCommandResult",
    "TypedQueryResult",
    "TypedVectorInspectionResult",
    "UnsupportedTransportOperation",
    "VerifiedTlsConfig",
    "VectorInspectionOptions",
    "VectorModelVersionItem",
    "VectorModelVersionResult",
    "VectorModelVersionSummary",
    "VectorOutdatedModelEntities",
    "VectorStaleEntities",
    "VectorStalenessItem",
    "VectorStalenessResult",
    "VectorStalenessSummary",
    "WorkflowSuccessorRevision",
]
