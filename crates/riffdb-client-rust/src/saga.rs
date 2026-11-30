//! Typed client operations for compiled multi-step durable sagas (`ADR-0334`).

use std::collections::BTreeMap;
use std::time::Duration;

use crate::{
    ApplicationClientError, ApplicationCommand, ApplicationCommandResult, ApplicationValue,
    AttemptBudget, CallMetadata, ClientError, OutcomeUnknown, RiffDbClient,
    StableApplicationClient, application::raise_application_command_result,
};

/// Durable lifecycle status of a compiled saga instance (`ADR-0334`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClientSagaStatus {
    /// Forward execution is in progress or ready to advance.
    RunningForward,
    /// Reverse compensation is in progress in strict LIFO order.
    Compensating,
    /// Forward execution reached a terminal success branch.
    Completed,
    /// Forward execution aborted before any effectful step committed.
    AbortedClean,
    /// Forward execution explicitly transitioned to `abort_uncompensated`.
    AbortedUncompensated,
    /// All prior effectful forward steps have been compensated in reverse order.
    Compensated,
    /// Step execution encountered transient contention and is waiting for backoff or manual resume.
    BlockedRetryable,
    /// Step execution failed live capability/policy authorization and requires `resume_saga`.
    BlockedAuthority,
    /// A compensating command returned a non-success outcome and requires operator intervention.
    CompensationFailed,
}

impl ClientSagaStatus {
    /// Parses a canonical status string returned by the service.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "running_forward" => Some(Self::RunningForward),
            "compensating" => Some(Self::Compensating),
            "completed" => Some(Self::Completed),
            "aborted_clean" => Some(Self::AbortedClean),
            "aborted_uncompensated" => Some(Self::AbortedUncompensated),
            "compensated" => Some(Self::Compensated),
            "blocked_retryable" => Some(Self::BlockedRetryable),
            "blocked_authority" => Some(Self::BlockedAuthority),
            "compensation_failed" => Some(Self::CompensationFailed),
            _ => None,
        }
    }

    /// Stable wire string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RunningForward => "running_forward",
            Self::Compensating => "compensating",
            Self::Completed => "completed",
            Self::AbortedClean => "aborted_clean",
            Self::AbortedUncompensated => "aborted_uncompensated",
            Self::Compensated => "compensated",
            Self::BlockedRetryable => "blocked_retryable",
            Self::BlockedAuthority => "blocked_authority",
            Self::CompensationFailed => "compensation_failed",
        }
    }

    /// Whether this status is an immutable terminal state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::AbortedClean | Self::AbortedUncompensated | Self::Compensated
        )
    }

    /// Whether this status is paused in a blocked or failed state.
    #[must_use]
    pub const fn is_blocked(self) -> bool {
        matches!(
            self,
            Self::BlockedRetryable | Self::BlockedAuthority | Self::CompensationFailed
        )
    }
}

/// Admission or observation disposition of a saga operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClientSagaDisposition {
    /// A new saga instance was durably admitted.
    Admitted,
    /// An existing saga instance matched the caller's idempotency key and input.
    Replayed,
    /// An existing saga instance was read, awaited, cancelled, or resumed.
    Observed,
}

impl ClientSagaDisposition {
    /// Parses a canonical disposition string.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "admitted" => Some(Self::Admitted),
            "replayed" => Some(Self::Replayed),
            "observed" => Some(Self::Observed),
            _ => None,
        }
    }

    /// Stable wire string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::Replayed => "replayed",
            Self::Observed => "observed",
        }
    }
}

/// One committed forward or compensating step in a saga's durable step ledger.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientCommittedSagaStep {
    /// Zero-based topological step index.
    pub step_index: u16,
    /// Declared step symbol.
    pub step_name: String,
    /// `"forward"` or `"compensate"`.
    pub direction: String,
    /// Compiled command name executed by the step.
    pub command_name: String,
    /// Numeric outcome variant ID.
    pub outcome_id: u32,
    /// Declared outcome variant name.
    pub outcome_name: String,
    /// `"effectful"` or `"no_op"`.
    pub effect_disposition: String,
    /// Deterministic UUIDv5 step idempotency key.
    pub step_idempotency_key: String,
}

/// Public client view of one durable saga instance (`ADR-0334`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientSagaInstanceView {
    /// Durable UUIDv7 saga identifier.
    pub saga_id: String,
    /// Compiled saga symbol.
    pub saga_name: String,
    /// Declared execution role.
    pub execution_role: String,
    /// Current durable lifecycle status.
    pub status: ClientSagaStatus,
    /// Admission or observation disposition.
    pub disposition: ClientSagaDisposition,
    /// Monotonic saga state revision.
    pub revision: u64,
    /// Monotonic worker fencing token.
    pub fencing_token: u64,
    /// Current step index in the compiled saga plan.
    pub current_step_index: u16,
    /// Whether explicit cancellation has been requested.
    pub cancel_requested: bool,
    /// Current step retry count.
    pub retry_count: u8,
    /// Total committed step count in the durable ledger.
    pub step_count: u64,
    /// Terminal outcome variant name when completed, aborted, or compensated.
    pub terminal_outcome_name: Option<String>,
    /// Diagnostic reason when blocked or failed.
    pub diagnostic_reason: Option<String>,
    /// Committed forward and compensating steps in execution order.
    pub step_ledger: Vec<ClientCommittedSagaStep>,
    /// Raw JSON array of committed step ledger entries.
    pub step_ledger_json: String,
    /// Raw JSON object of terminal outcome fields when present.
    pub terminal_outcome_json: String,
    /// Contract version the instance was started under and stays pinned to
    /// (`ADR-0409` Amendment 1). Data about the instance, never checked
    /// against the facade's own contract version.
    pub contract_version: u64,
    /// Saga plan hash the instance was started under.
    pub plan_hash: [u8; 32],
}

/// Result of starting or replaying a compiled saga.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientStartSagaResult {
    /// Whether the saga was newly admitted or replayed.
    pub disposition: ClientSagaDisposition,
    /// Current durable saga instance view.
    pub instance: ClientSagaInstanceView,
}

impl ClientStartSagaResult {
    /// Refuses a start whose instance names another contract version or saga
    /// plan than the caller's own (`ADR-0409` Amendment 1). Every generated
    /// start facade checks the view it returns against its generated
    /// identity, on every transport.
    pub fn ensure_identity(
        &self,
        contract_version: u64,
        plan_hash: &[u8; 32],
    ) -> Result<(), ApplicationClientError> {
        if self.instance.contract_version == contract_version
            && &self.instance.plan_hash == plan_hash
        {
            Ok(())
        } else {
            Err(ApplicationClientError::InvalidResponse)
        }
    }
}

/// Decodes a [`ClientSagaInstanceView`] from an [`ApplicationCommandResult`] returned by saga dispatch.
pub fn decode_saga_command_result(
    result: &ApplicationCommandResult,
) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
    let Some(ApplicationValue::Record(fields)) = result.outcome_value.as_ref() else {
        return Err(ApplicationClientError::InvalidResponse);
    };
    let get_str = |key: &str| match fields.get(key) {
        Some(ApplicationValue::String(s)) => Ok(s.clone()),
        _ => Err(ApplicationClientError::InvalidResponse),
    };
    let get_opt_str = |key: &str| match fields.get(key) {
        Some(ApplicationValue::String(s)) => Ok(Some(s.clone())),
        Some(ApplicationValue::Null) | None => Ok(None),
        _ => Err(ApplicationClientError::InvalidResponse),
    };
    let get_u64 = |key: &str| match fields.get(key) {
        Some(ApplicationValue::U64(v)) => Ok(*v),
        Some(ApplicationValue::I64(v)) if *v >= 0 => Ok(*v as u64),
        _ => Err(ApplicationClientError::InvalidResponse),
    };
    let get_bool = |key: &str| match fields.get(key) {
        Some(ApplicationValue::Bool(v)) => Ok(*v),
        _ => Err(ApplicationClientError::InvalidResponse),
    };

    let disposition_str = get_str("disposition")?;
    let status_str = get_str("status")?;
    // The `not_found` disposition, and only it, is the absent view
    // (`ADR-0409` decision 4); its status is `not_found` as well.
    if disposition_str == "not_found" {
        return if status_str == "not_found" {
            Ok(None)
        } else {
            Err(ApplicationClientError::InvalidResponse)
        };
    }
    let disposition = ClientSagaDisposition::parse(&disposition_str)
        .ok_or(ApplicationClientError::InvalidResponse)?;
    let status =
        ClientSagaStatus::parse(&status_str).ok_or(ApplicationClientError::InvalidResponse)?;
    let saga_id = get_str("saga_id")?;
    let saga_name = get_str("saga_name")?;
    let execution_role = get_str("execution_role")?;
    let revision = get_u64("revision")?;
    let fencing_token = get_u64("fencing_token")?;
    let current_step_index = u16::try_from(get_u64("current_step_index")?)
        .map_err(|_| ApplicationClientError::InvalidResponse)?;
    let cancel_requested = get_bool("cancel_requested")?;
    let retry_count = u8::try_from(get_u64("retry_count")?)
        .map_err(|_| ApplicationClientError::InvalidResponse)?;
    let step_count = get_u64("step_count")?;
    let terminal_outcome_name = get_opt_str("terminal_outcome_name")?;
    let diagnostic_reason = get_opt_str("diagnostic_reason")?;
    let step_ledger_json = get_str("step_ledger_json")?;
    let terminal_outcome_json = get_str("terminal_outcome_json")?;
    let contract_version = match fields.get("contract_version") {
        Some(ApplicationValue::U64(v)) if *v > 0 => *v,
        _ => return Err(ApplicationClientError::InvalidResponse),
    };
    let plan_hash = parse_plan_hash_hex(&get_str("plan_hash")?)?;
    let step_ledger = parse_step_ledger_json(&step_ledger_json)?;
    if u64::try_from(step_ledger.len()).ok() != Some(step_count) {
        return Err(ApplicationClientError::InvalidResponse);
    }

    Ok(Some(ClientSagaInstanceView {
        saga_id,
        saga_name,
        execution_role,
        status,
        disposition,
        revision,
        fencing_token,
        current_step_index,
        cancel_requested,
        retry_count,
        step_count,
        terminal_outcome_name,
        diagnostic_reason,
        step_ledger,
        step_ledger_json,
        terminal_outcome_json,
        contract_version,
        plan_hash,
    }))
}

/// Parses a saga plan hash: exactly 64 lowercase hexadecimal digits.
fn parse_plan_hash_hex(text: &str) -> Result<[u8; 32], ApplicationClientError> {
    let digit = |byte: u8| match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(ApplicationClientError::InvalidResponse),
    };
    let bytes = text.as_bytes();
    if bytes.len() != 64 {
        return Err(ApplicationClientError::InvalidResponse);
    }
    let mut out = [0_u8; 32];
    for (index, pair) in bytes.chunks_exact(2).enumerate() {
        out[index] = (digit(pair[0])? << 4) | digit(pair[1])?;
    }
    Ok(out)
}

struct StrictJsonCursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> StrictJsonCursor<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            bytes: input.as_bytes(),
            pos: 0,
        }
    }

    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len()
            && matches!(self.bytes[self.pos], b' ' | b'\t' | b'\r' | b'\n')
        {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn expect_byte(&mut self, expected: u8) -> Result<(), ApplicationClientError> {
        self.skip_ws();
        if self.peek() == Some(expected) {
            self.pos += 1;
            Ok(())
        } else {
            Err(ApplicationClientError::InvalidResponse)
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, ApplicationClientError> {
        if self.pos + 4 > self.bytes.len() {
            return Err(ApplicationClientError::InvalidResponse);
        }
        let hex = std::str::from_utf8(&self.bytes[self.pos..self.pos + 4])
            .map_err(|_| ApplicationClientError::InvalidResponse)?;
        let value =
            u16::from_str_radix(hex, 16).map_err(|_| ApplicationClientError::InvalidResponse)?;
        self.pos += 4;
        Ok(value)
    }

    fn parse_string(&mut self) -> Result<String, ApplicationClientError> {
        self.expect_byte(b'"')?;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            match b {
                b'"' => {
                    self.pos += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.pos += 1;
                    if self.pos >= self.bytes.len() {
                        return Err(ApplicationClientError::InvalidResponse);
                    }
                    let esc = self.bytes[self.pos];
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let first = self.parse_hex4()?;
                            if (0xD800..=0xDBFF).contains(&first) {
                                if self.pos + 2 > self.bytes.len()
                                    || self.bytes[self.pos] != b'\\'
                                    || self.bytes[self.pos + 1] != b'u'
                                {
                                    return Err(ApplicationClientError::InvalidResponse);
                                }
                                self.pos += 2;
                                let second = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&second) {
                                    return Err(ApplicationClientError::InvalidResponse);
                                }
                                let codepoint = 0x10000
                                    + (((u32::from(first) - 0xD800) << 10)
                                        | (u32::from(second) - 0xDC00));
                                let ch = char::from_u32(codepoint)
                                    .ok_or(ApplicationClientError::InvalidResponse)?;
                                out.push(ch);
                            } else if (0xDC00..=0xDFFF).contains(&first) {
                                return Err(ApplicationClientError::InvalidResponse);
                            } else {
                                let ch = char::from_u32(u32::from(first))
                                    .ok_or(ApplicationClientError::InvalidResponse)?;
                                out.push(ch);
                            }
                        }
                        _ => return Err(ApplicationClientError::InvalidResponse),
                    }
                }
                0x00..=0x1F => return Err(ApplicationClientError::InvalidResponse),
                _ => {
                    let rest = std::str::from_utf8(&self.bytes[self.pos..])
                        .map_err(|_| ApplicationClientError::InvalidResponse)?;
                    let ch = rest
                        .chars()
                        .next()
                        .ok_or(ApplicationClientError::InvalidResponse)?;
                    out.push(ch);
                    self.pos += ch.len_utf8();
                }
            }
        }
        Err(ApplicationClientError::InvalidResponse)
    }

    fn parse_u64(&mut self) -> Result<u64, ApplicationClientError> {
        self.skip_ws();
        let start = self.pos;
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        if self.pos == start {
            return Err(ApplicationClientError::InvalidResponse);
        }
        let digits = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| ApplicationClientError::InvalidResponse)?;
        if digits.len() > 1 && digits.starts_with('0') {
            return Err(ApplicationClientError::InvalidResponse);
        }
        digits
            .parse::<u64>()
            .map_err(|_| ApplicationClientError::InvalidResponse)
    }

    fn skip_json_value(&mut self, depth: usize) -> Result<(), ApplicationClientError> {
        if depth > 16 {
            return Err(ApplicationClientError::InvalidResponse);
        }
        self.skip_ws();
        match self.peek().ok_or(ApplicationClientError::InvalidResponse)? {
            b'"' => {
                let _ = self.parse_string()?;
                Ok(())
            }
            b'{' => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    let _ = self.parse_string()?;
                    self.expect_byte(b':')?;
                    self.skip_json_value(depth + 1)?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b'}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(ApplicationClientError::InvalidResponse),
                    }
                }
            }
            b'[' => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.skip_json_value(depth + 1)?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err(ApplicationClientError::InvalidResponse),
                    }
                }
            }
            b't' if self.bytes[self.pos..].starts_with(b"true") => {
                self.pos += 4;
                Ok(())
            }
            b'f' if self.bytes[self.pos..].starts_with(b"false") => {
                self.pos += 5;
                Ok(())
            }
            b'n' if self.bytes[self.pos..].starts_with(b"null") => {
                self.pos += 4;
                Ok(())
            }
            b'-' | b'0'..=b'9' => {
                if self.peek() == Some(b'-') {
                    self.pos += 1;
                }
                let start = self.pos;
                while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                    self.pos += 1;
                }
                if self.pos == start {
                    return Err(ApplicationClientError::InvalidResponse);
                }
                if self.peek() == Some(b'.') {
                    self.pos += 1;
                    let frac = self.pos;
                    while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                        self.pos += 1;
                    }
                    if self.pos == frac {
                        return Err(ApplicationClientError::InvalidResponse);
                    }
                }
                if matches!(self.peek(), Some(b'e' | b'E')) {
                    self.pos += 1;
                    if matches!(self.peek(), Some(b'+' | b'-')) {
                        self.pos += 1;
                    }
                    let exp = self.pos;
                    while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                        self.pos += 1;
                    }
                    if self.pos == exp {
                        return Err(ApplicationClientError::InvalidResponse);
                    }
                }
                Ok(())
            }
            _ => Err(ApplicationClientError::InvalidResponse),
        }
    }

    fn parse_step_object(&mut self) -> Result<ClientCommittedSagaStep, ApplicationClientError> {
        self.expect_byte(b'{')?;
        let mut step_index = None;
        let mut step_name = None;
        let mut direction = None;
        let mut command_name = None;
        let mut outcome_id = None;
        let mut outcome_name = None;
        let mut effect_disposition = None;
        let mut step_idempotency_key = None;

        self.skip_ws();
        if self.peek() == Some(b'}') {
            return Err(ApplicationClientError::InvalidResponse);
        }
        loop {
            let key = self.parse_string()?;
            self.expect_byte(b':')?;
            match key.as_str() {
                "step_index" => {
                    step_index = Some(
                        u16::try_from(self.parse_u64()?)
                            .map_err(|_| ApplicationClientError::InvalidResponse)?,
                    );
                }
                "step_name" => step_name = Some(self.parse_string()?),
                "direction" => direction = Some(self.parse_string()?),
                "command_name" => command_name = Some(self.parse_string()?),
                "outcome_id" => {
                    outcome_id = Some(
                        u32::try_from(self.parse_u64()?)
                            .map_err(|_| ApplicationClientError::InvalidResponse)?,
                    );
                }
                "outcome_name" => outcome_name = Some(self.parse_string()?),
                "effect_disposition" => effect_disposition = Some(self.parse_string()?),
                "step_idempotency_key" => step_idempotency_key = Some(self.parse_string()?),
                _ => self.skip_json_value(0)?,
            }
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(ApplicationClientError::InvalidResponse),
            }
        }
        Ok(ClientCommittedSagaStep {
            step_index: step_index.ok_or(ApplicationClientError::InvalidResponse)?,
            step_name: step_name.ok_or(ApplicationClientError::InvalidResponse)?,
            direction: direction.ok_or(ApplicationClientError::InvalidResponse)?,
            command_name: command_name.ok_or(ApplicationClientError::InvalidResponse)?,
            outcome_id: outcome_id.ok_or(ApplicationClientError::InvalidResponse)?,
            outcome_name: outcome_name.ok_or(ApplicationClientError::InvalidResponse)?,
            effect_disposition: effect_disposition
                .ok_or(ApplicationClientError::InvalidResponse)?,
            step_idempotency_key: step_idempotency_key
                .ok_or(ApplicationClientError::InvalidResponse)?,
        })
    }
}

fn parse_step_ledger_json(
    json_str: &str,
) -> Result<Vec<ClientCommittedSagaStep>, ApplicationClientError> {
    let mut cursor = StrictJsonCursor::new(json_str);
    cursor.expect_byte(b'[')?;
    cursor.skip_ws();
    let mut entries = Vec::new();
    if cursor.peek() == Some(b']') {
        cursor.pos += 1;
    } else {
        loop {
            entries.push(cursor.parse_step_object()?);
            cursor.skip_ws();
            match cursor.peek() {
                Some(b',') => cursor.pos += 1,
                Some(b']') => {
                    cursor.pos += 1;
                    break;
                }
                _ => return Err(ApplicationClientError::InvalidResponse),
            }
        }
    }
    cursor.skip_ws();
    if cursor.pos != cursor.bytes.len() {
        return Err(ApplicationClientError::InvalidResponse);
    }
    Ok(entries)
}

/// Longest wait a caller may ask `start_saga` or `await_saga` to hold
/// (`ADR-0334`). A longer wait is refused before anything is sent
/// (`ADR-0409` decision 6).
pub(crate) const MAX_SAGA_WAIT: Duration = Duration::from_secs(30);

/// Encodes a bounded saga wait as the one `__await_millis` hint.
fn saga_wait_millis(wait: Duration) -> Result<u64, ApplicationClientError> {
    if wait > MAX_SAGA_WAIT {
        return Err(ApplicationClientError::InvalidInput);
    }
    u64::try_from(wait.as_millis()).map_err(|_| ApplicationClientError::InvalidInput)
}

fn decode_mutating_saga_result(
    result: &ApplicationCommandResult,
) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
    decode_saga_command_result(result)
        .map_err(|_| ApplicationClientError::Client(ClientError::OutcomeUnknown(OutcomeUnknown)))
}

impl StableApplicationClient {
    /// Starts or idempotently replays a compiled saga instance (`ADR-0334`).
    ///
    /// `expected_contract_version` names the contract version whose saga plan
    /// the start runs, as for any command; a generated facade passes its own
    /// version (`ADR-0409` decision 1).
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument is one independent part of the saga start request"
    )]
    pub async fn start_saga(
        &mut self,
        saga_name: &str,
        expected_contract_version: Option<u64>,
        saga_id: Option<&str>,
        mut input: BTreeMap<String, ApplicationValue>,
        await_window: Option<Duration>,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<ClientStartSagaResult, ApplicationClientError> {
        input.insert(
            "__saga_op".to_owned(),
            ApplicationValue::String("start".to_owned()),
        );
        if let Some(id) = saga_id {
            input.insert(
                "saga_id".to_owned(),
                ApplicationValue::String(id.to_owned()),
            );
        }
        if let Some(window) = await_window {
            let millis = saga_wait_millis(window)?;
            input.insert("__await_millis".to_owned(), ApplicationValue::U64(millis));
        }
        let cmd = ApplicationCommand::saga_operation(saga_name, expected_contract_version, input)?;
        let res = self.execute_command(cmd, attempts, metadata).await?;
        let view = decode_mutating_saga_result(&res)?.ok_or(ApplicationClientError::Client(
            ClientError::OutcomeUnknown(OutcomeUnknown),
        ))?;
        Ok(ClientStartSagaResult {
            disposition: view.disposition,
            instance: view,
        })
    }

    /// Reads the current durable status and step ledger of a saga instance.
    pub async fn get_saga(
        &mut self,
        saga_name: Option<&str>,
        saga_id: &str,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
        let mut input = BTreeMap::new();
        input.insert(
            "__saga_op".to_owned(),
            ApplicationValue::String("get".to_owned()),
        );
        input.insert(
            "saga_id".to_owned(),
            ApplicationValue::String(saga_id.to_owned()),
        );
        let cmd_name = saga_name.map_or_else(|| "__saga_get__".to_owned(), str::to_owned);
        // By-identity operations carry no contract version: the instance is
        // already pinned (`ADR-0409` Amendment 1 decision 1).
        let cmd = ApplicationCommand::saga_operation(cmd_name, None, input)?;
        let res = self.execute_command(cmd, attempts, metadata).await?;
        decode_saga_command_result(&res)
    }

    /// Awaits a saga instance for a bounded duration (`<= 30s`).
    pub async fn await_saga(
        &mut self,
        saga_name: Option<&str>,
        saga_id: &str,
        max_wait: Duration,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
        let millis = saga_wait_millis(max_wait)?;
        let mut input = BTreeMap::new();
        input.insert(
            "__saga_op".to_owned(),
            ApplicationValue::String("await".to_owned()),
        );
        input.insert(
            "saga_id".to_owned(),
            ApplicationValue::String(saga_id.to_owned()),
        );
        input.insert("__await_millis".to_owned(), ApplicationValue::U64(millis));
        let cmd_name = saga_name.map_or_else(|| "__saga_await__".to_owned(), str::to_owned);
        // By-identity operations carry no contract version: the instance is
        // already pinned (`ADR-0409` Amendment 1 decision 1).
        let cmd = ApplicationCommand::saga_operation(cmd_name, None, input)?;
        let res = self.execute_command(cmd, attempts, metadata).await?;
        decode_saga_command_result(&res)
    }

    /// Requests explicit cancellation and reverse LIFO compensation of a saga instance.
    pub async fn cancel_saga(
        &mut self,
        saga_name: Option<&str>,
        saga_id: &str,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
        let mut input = BTreeMap::new();
        input.insert(
            "__saga_op".to_owned(),
            ApplicationValue::String("cancel".to_owned()),
        );
        input.insert(
            "saga_id".to_owned(),
            ApplicationValue::String(saga_id.to_owned()),
        );
        let cmd_name = saga_name.map_or_else(|| "__saga_cancel__".to_owned(), str::to_owned);
        // By-identity operations carry no contract version: the instance is
        // already pinned (`ADR-0409` Amendment 1 decision 1).
        let cmd = ApplicationCommand::saga_operation(cmd_name, None, input)?;
        let res = self.execute_command(cmd, attempts, metadata).await?;
        decode_mutating_saga_result(&res)
    }

    /// Resumes a blocked or failed saga instance with fresh capability authority.
    pub async fn resume_saga(
        &mut self,
        saga_name: Option<&str>,
        saga_id: &str,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
        let mut input = BTreeMap::new();
        input.insert(
            "__saga_op".to_owned(),
            ApplicationValue::String("resume".to_owned()),
        );
        input.insert(
            "saga_id".to_owned(),
            ApplicationValue::String(saga_id.to_owned()),
        );
        let cmd_name = saga_name.map_or_else(|| "__saga_resume__".to_owned(), str::to_owned);
        // By-identity operations carry no contract version: the instance is
        // already pinned (`ADR-0409` Amendment 1 decision 1).
        let cmd = ApplicationCommand::saga_operation(cmd_name, None, input)?;
        let res = self.execute_command(cmd, attempts, metadata).await?;
        decode_mutating_saga_result(&res)
    }
}

impl RiffDbClient {
    /// Starts or idempotently replays a compiled saga instance (`ADR-0334`).
    pub async fn start_saga(
        &mut self,
        saga_name: &str,
        saga_id: Option<&str>,
        mut input: BTreeMap<String, ApplicationValue>,
        await_window: Option<Duration>,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<ClientStartSagaResult, ApplicationClientError> {
        if let Some(id) = saga_id {
            input.insert(
                "saga_id".to_owned(),
                ApplicationValue::String(id.to_owned()),
            );
        }
        if let Some(window) = await_window {
            let millis = saga_wait_millis(window)?;
            input.insert("__await_millis".to_owned(), ApplicationValue::U64(millis));
        }
        // The command name is the compiled saga name and the operation goes
        // in `__saga_op`; the server refuses a named `__saga_start__<Name>`
        // (`ADR-0409` decision 2).
        input.insert(
            "__saga_op".to_owned(),
            ApplicationValue::String("start".to_owned()),
        );
        let cmd = ApplicationCommand::saga_operation(saga_name, None, input)?;
        let idempotent = cmd.into_idempotent_command()?;
        let response = self
            .execute_with_retry(&idempotent, attempts, metadata)
            .await
            .map_err(ApplicationClientError::Client)?;
        let raised = raise_application_command_result(response).map_err(|_| {
            ApplicationClientError::Client(ClientError::OutcomeUnknown(OutcomeUnknown))
        })?;
        let view = decode_mutating_saga_result(&raised)?.ok_or(ApplicationClientError::Client(
            ClientError::OutcomeUnknown(OutcomeUnknown),
        ))?;
        Ok(ClientStartSagaResult {
            disposition: view.disposition,
            instance: view,
        })
    }

    /// Reads the current durable status and step ledger of a saga instance.
    pub async fn get_saga(
        &mut self,
        saga_id: &str,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
        let mut input = BTreeMap::new();
        input.insert(
            "saga_id".to_owned(),
            ApplicationValue::String(saga_id.to_owned()),
        );
        let cmd = ApplicationCommand::saga_operation("__saga_get__", None, input)?;
        let idempotent = cmd.into_idempotent_command()?;
        let response = self
            .execute_with_retry(&idempotent, attempts, metadata)
            .await
            .map_err(ApplicationClientError::Client)?;
        let raised = raise_application_command_result(response)?;
        decode_saga_command_result(&raised)
    }

    /// Awaits a saga instance for a bounded duration (`<= 30s`).
    pub async fn await_saga(
        &mut self,
        saga_id: &str,
        max_wait: Duration,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
        let millis = saga_wait_millis(max_wait)?;
        let mut input = BTreeMap::new();
        input.insert(
            "saga_id".to_owned(),
            ApplicationValue::String(saga_id.to_owned()),
        );
        input.insert("__await_millis".to_owned(), ApplicationValue::U64(millis));
        let cmd = ApplicationCommand::saga_operation("__saga_await__", None, input)?;
        let idempotent = cmd.into_idempotent_command()?;
        let response = self
            .execute_with_retry(&idempotent, attempts, metadata)
            .await
            .map_err(ApplicationClientError::Client)?;
        let raised = raise_application_command_result(response)?;
        decode_saga_command_result(&raised)
    }

    /// Requests explicit cancellation and reverse LIFO compensation of a saga instance.
    pub async fn cancel_saga(
        &mut self,
        saga_id: &str,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
        let mut input = BTreeMap::new();
        input.insert(
            "saga_id".to_owned(),
            ApplicationValue::String(saga_id.to_owned()),
        );
        let cmd = ApplicationCommand::saga_operation("__saga_cancel__", None, input)?;
        let idempotent = cmd.into_idempotent_command()?;
        let response = self
            .execute_with_retry(&idempotent, attempts, metadata)
            .await
            .map_err(ApplicationClientError::Client)?;
        let raised = raise_application_command_result(response).map_err(|_| {
            ApplicationClientError::Client(ClientError::OutcomeUnknown(OutcomeUnknown))
        })?;
        decode_mutating_saga_result(&raised)
    }

    /// Resumes a blocked or failed saga instance with fresh capability authority.
    pub async fn resume_saga(
        &mut self,
        saga_id: &str,
        attempts: AttemptBudget,
        metadata: &CallMetadata,
    ) -> Result<Option<ClientSagaInstanceView>, ApplicationClientError> {
        let mut input = BTreeMap::new();
        input.insert(
            "saga_id".to_owned(),
            ApplicationValue::String(saga_id.to_owned()),
        );
        let cmd = ApplicationCommand::saga_operation("__saga_resume__", None, input)?;
        let idempotent = cmd.into_idempotent_command()?;
        let response = self
            .execute_with_retry(&idempotent, attempts, metadata)
            .await
            .map_err(ApplicationClientError::Client)?;
        let raised = raise_application_command_result(response).map_err(|_| {
            ApplicationClientError::Client(ClientError::OutcomeUnknown(OutcomeUnknown))
        })?;
        decode_mutating_saga_result(&raised)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: WF-002, WF-005, WF-011, WF-012, WF-013, ID-001, ID-002, TXN-001
    #[test]
    fn decode_saga_command_result_parses_completed_and_compensated_views_and_step_ledger() {
        let mut fields = BTreeMap::new();
        fields.insert(
            "saga_id".to_owned(),
            ApplicationValue::String("018f0000-0000-7000-8000-010203040506".to_owned()),
        );
        fields.insert(
            "saga_name".to_owned(),
            ApplicationValue::String("CheckoutOrder".to_owned()),
        );
        fields.insert(
            "execution_role".to_owned(),
            ApplicationValue::String("OrchestratorRole".to_owned()),
        );
        fields.insert(
            "status".to_owned(),
            ApplicationValue::String("compensated".to_owned()),
        );
        fields.insert(
            "disposition".to_owned(),
            ApplicationValue::String("admitted".to_owned()),
        );
        fields.insert("revision".to_owned(), ApplicationValue::U64(4));
        fields.insert("fencing_token".to_owned(), ApplicationValue::U64(1));
        fields.insert("current_step_index".to_owned(), ApplicationValue::U64(1));
        fields.insert("cancel_requested".to_owned(), ApplicationValue::Bool(false));
        fields.insert("retry_count".to_owned(), ApplicationValue::U64(0));
        fields.insert("step_count".to_owned(), ApplicationValue::U64(2));
        fields.insert(
            "terminal_outcome_name".to_owned(),
            ApplicationValue::String("Compensated".to_owned()),
        );
        fields.insert("diagnostic_reason".to_owned(), ApplicationValue::Null);
        fields.insert(
            "step_ledger_json".to_owned(),
            ApplicationValue::String(
                "[{\"step_index\":0,\"step_name\":\"reserve\",\"direction\":\"forward\",\"command_name\":\"ReserveInventory\",\"outcome_id\":1,\"outcome_name\":\"Reserved\",\"effect_disposition\":\"effectful\",\"step_idempotency_key\":\"saga:018f:f:0:ReserveInventory\"},{\"step_index\":0,\"step_name\":\"reserve\",\"direction\":\"compensating\",\"command_name\":\"ReleaseInventory\",\"outcome_id\":2,\"outcome_name\":\"Released\",\"effect_disposition\":\"effectful\",\"step_idempotency_key\":\"saga:018f:c:0:ReleaseInventory\"}]"
                    .to_owned(),
            ),
        );
        fields.insert(
            "terminal_outcome_json".to_owned(),
            ApplicationValue::String("{}".to_owned()),
        );
        fields.insert("contract_version".to_owned(), ApplicationValue::U64(1));
        fields.insert(
            "plan_hash".to_owned(),
            ApplicationValue::String("ab".repeat(32)),
        );

        // The envelope's identity is not the instance's: a by-identity
        // result reports the instance identity from the record
        // (`ADR-0409` Amendment 1).
        let result = ApplicationCommandResult {
            outcome: Some("SagaStatus".to_owned()),
            outcome_value: Some(ApplicationValue::Record(fields)),
            commit_sequence: None,
            contract_version: 2,
            plan_hash: [0u8; 32],
            replayed: false,
            outcome_uri: None,
        };
        let view = decode_saga_command_result(&result)
            .expect("decode ok")
            .expect("some view");
        assert_eq!(view.contract_version, 1);
        assert_eq!(view.plan_hash, [0xab; 32]);
        assert_eq!(view.saga_name, "CheckoutOrder");
        assert_eq!(view.status, ClientSagaStatus::Compensated);
        assert_eq!(view.disposition, ClientSagaDisposition::Admitted);
        assert!(view.status.is_terminal());
        assert_eq!(view.revision, 4);
        assert_eq!(view.step_count, 2);
        assert_eq!(view.step_ledger.len(), 2);
        assert_eq!(view.step_ledger[0].direction, "forward");
        assert_eq!(view.step_ledger[1].direction, "compensating");
    }

    #[test]
    fn step_ledger_json_parser_decodes_rfc8259_escapes_and_mutating_decode_failure_is_uncertain() {
        let escaped = r#"[ { "step_index" : 0 , "step_name" : "line1\nline2\t\u0041\uD83D\uDE00" , "direction" : "forward" , "command_name" : "Reserve\"Item" , "outcome_id" : 7 , "outcome_name" : "Ok" , "effect_disposition" : "effectful" , "step_idempotency_key" : "k\\1" } ]"#;
        let parsed = parse_step_ledger_json(escaped).expect("strict RFC 8259 parse");
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].step_name, "line1\nline2\tA😀");
        assert_eq!(parsed[0].command_name, "Reserve\"Item");
        assert_eq!(parsed[0].step_idempotency_key, "k\\1");

        // Malformed entry must fail closed instead of silently dropping entries.
        assert!(parse_step_ledger_json("[{\"step_index\":0}]").is_err());
        assert!(parse_step_ledger_json("not-json").is_err());

        // Mutating saga decode failure maps to OutcomeUnknown, not InvalidResponse.
        let bad_result = ApplicationCommandResult {
            outcome: Some("SagaStatus".to_owned()),
            outcome_value: None,
            commit_sequence: None,
            contract_version: 1,
            plan_hash: [0u8; 32],
            replayed: false,
            outcome_uri: None,
        };
        assert!(matches!(
            decode_mutating_saga_result(&bad_result),
            Err(ApplicationClientError::Client(ClientError::OutcomeUnknown(
                _
            )))
        ));
    }

    fn status_result(status: &str, disposition: &str) -> ApplicationCommandResult {
        let mut fields = BTreeMap::new();
        fields.insert(
            "status".to_owned(),
            ApplicationValue::String(status.to_owned()),
        );
        fields.insert(
            "disposition".to_owned(),
            ApplicationValue::String(disposition.to_owned()),
        );
        ApplicationCommandResult {
            outcome: Some("SagaStatus".to_owned()),
            outcome_value: Some(ApplicationValue::Record(fields)),
            commit_sequence: None,
            contract_version: 1,
            plan_hash: [0u8; 32],
            replayed: false,
            outcome_uri: None,
        }
    }

    // ADR-0409 decisions 4 and 5: only the `not_found` disposition is the
    // absent view, and an unknown status or disposition is an invalid
    // response, never a passthrough.
    // req: DRV-001, GEN-005
    #[test]
    fn saga_view_status_and_disposition_are_closed_and_absence_is_not_found_only() {
        assert_eq!(
            decode_saga_command_result(&status_result("not_found", "not_found"))
                .expect("not_found decodes"),
            None
        );
        for (status, disposition) in [
            ("completed", "not_found"),
            ("not_found", "observed"),
            ("finished", "observed"),
            ("Completed", "observed"),
            ("completed", "started"),
        ] {
            assert!(
                matches!(
                    decode_saga_command_result(&status_result(status, disposition)),
                    Err(ApplicationClientError::InvalidResponse)
                ),
                "{status}/{disposition} must be an invalid response"
            );
        }
        assert_eq!(ClientSagaDisposition::parse("not_found"), None);
        for value in ["admitted", "replayed", "observed"] {
            assert_eq!(
                ClientSagaDisposition::parse(value).map(ClientSagaDisposition::as_str),
                Some(value)
            );
        }
    }

    // ADR-0409 decision 6: a wait above ADR-0334's 30 s is refused before
    // anything is sent.
    // req: DRV-001
    #[test]
    fn saga_wait_above_thirty_seconds_is_refused_before_sending() {
        assert_eq!(saga_wait_millis(Duration::from_secs(30)).ok(), Some(30_000));
        assert_eq!(saga_wait_millis(Duration::ZERO).ok(), Some(0));
        assert!(matches!(
            saga_wait_millis(Duration::from_millis(30_001)),
            Err(ApplicationClientError::InvalidInput)
        ));
    }

    fn saga_corpus() -> serde_json::Value {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/driver/conformance-app/saga-corpus-v1.json");
        serde_json::from_slice(&std::fs::read(path).expect("read the saga drift corpus"))
            .expect("valid saga drift corpus")
    }

    fn corpus_value(value: &serde_json::Value) -> ApplicationValue {
        match value {
            serde_json::Value::Null => ApplicationValue::Null,
            serde_json::Value::Bool(value) => ApplicationValue::Bool(*value),
            serde_json::Value::Number(value) => {
                ApplicationValue::U64(value.as_u64().expect("corpus integer"))
            }
            serde_json::Value::String(value) => ApplicationValue::String(value.clone()),
            other => panic!("unsupported saga corpus value {other}"),
        }
    }

    // ADR-0409 Checks: the shared saga corpus gives the same closed error
    // class in every binding; this is the Rust client's cell.
    // req: GEN-005, DRV-001
    #[test]
    fn rust_client_returns_the_shared_saga_corpus_error_classes() {
        let corpus = saga_corpus();
        assert_eq!(corpus["schema"], "riffdb.saga-drift-corpus/v1");
        for case in corpus["waits"].as_array().expect("waits") {
            let millis = case["millis"].as_u64().expect("wait millis");
            let class = match saga_wait_millis(Duration::from_millis(millis)) {
                Ok(_) => "none",
                Err(ApplicationClientError::InvalidInput) => "invalid_input",
                Err(other) => panic!("unexpected wait refusal {other:?}"),
            };
            assert_eq!(class, case["expected_error_class"], "wait {millis}");
        }
        for case in corpus["views"].as_array().expect("views") {
            let mut fields = corpus["base_view"]
                .as_object()
                .expect("base view")
                .iter()
                .map(|(name, value)| (name.clone(), corpus_value(value)))
                .collect::<BTreeMap<_, _>>();
            for (name, value) in case["overrides"].as_object().expect("overrides") {
                fields.insert(name.clone(), corpus_value(value));
            }
            let mut result = status_result("completed", "observed");
            result.outcome_value = Some(ApplicationValue::Record(fields));
            let class = match decode_saga_command_result(&result) {
                Ok(Some(_)) => "none",
                Ok(None) => "absent",
                Err(ApplicationClientError::InvalidResponse) => "invalid_response",
                Err(other) => panic!("unexpected decode failure {other:?}"),
            };
            assert_eq!(class, case["expected_error_class"], "{case}");
        }
    }

    fn corpus_start_result(
        corpus: &serde_json::Value,
        overrides: &serde_json::Value,
    ) -> Result<ClientStartSagaResult, ApplicationClientError> {
        let mut fields = corpus["base_view"]
            .as_object()
            .expect("base view")
            .iter()
            .map(|(name, value)| (name.clone(), corpus_value(value)))
            .collect::<BTreeMap<_, _>>();
        for (name, value) in overrides.as_object().expect("overrides") {
            fields.insert(name.clone(), corpus_value(value));
        }
        let mut result = status_result("completed", "admitted");
        result.outcome_value = Some(ApplicationValue::Record(fields));
        let instance =
            decode_saga_command_result(&result)?.ok_or(ApplicationClientError::InvalidResponse)?;
        Ok(ClientStartSagaResult {
            disposition: instance.disposition,
            instance,
        })
    }

    // ADR-0409 Amendment 1: a start facade refuses a view that names another
    // contract version or saga plan than its own; this is the Rust cell of the
    // shared corpus's start-identity cases.
    // req: GEN-005, DRV-001
    #[test]
    fn rust_start_refuses_a_view_of_another_identity() {
        let corpus = saga_corpus();
        let start = &corpus["start_identity"];
        let version = start["contract_version"].as_u64().expect("start version");
        let plan_hash = parse_plan_hash_hex(start["plan_hash"].as_str().expect("start plan hash"))
            .expect("start plan hash hex");
        for case in start["views"].as_array().expect("start views") {
            let class = match corpus_start_result(&corpus, &case["overrides"])
                .and_then(|result| result.ensure_identity(version, &plan_hash))
            {
                Ok(()) => "none",
                Err(ApplicationClientError::InvalidResponse) => "invalid_response",
                Err(other) => panic!("unexpected start refusal {other:?}"),
            };
            assert_eq!(class, case["expected_error_class"], "{case}");
        }
    }
}
