package application

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// MaxSagaWait is the longest wait a generated saga start or await may ask the
// server to hold (ADR-0334). A longer wait is refused before anything is sent
// (ADR-0409 decision 6).
const MaxSagaWait = 30 * time.Second

// maxSagaLedgerJSONBytes bounds the step-ledger and terminal-outcome text a
// saga view may carry (ADR-0334's 64 KiB retained-state cap).
const maxSagaLedgerJSONBytes = 65536

// SagaStatus is exactly ADR-0334's closed SagaLifecycleStatusV1 set.
type SagaStatus string

const (
	SagaRunningForward       SagaStatus = "running_forward"
	SagaCompensating         SagaStatus = "compensating"
	SagaCompleted            SagaStatus = "completed"
	SagaAbortedClean         SagaStatus = "aborted_clean"
	SagaAbortedUncompensated SagaStatus = "aborted_uncompensated"
	SagaCompensated          SagaStatus = "compensated"
	SagaBlockedRetryable     SagaStatus = "blocked_retryable"
	SagaBlockedAuthority     SagaStatus = "blocked_authority"
	SagaCompensationFailed   SagaStatus = "compensation_failed"
)

// SagaDisposition says whether a view was newly admitted, replayed, or observed.
type SagaDisposition string

const (
	SagaAdmitted SagaDisposition = "admitted"
	SagaReplayed SagaDisposition = "replayed"
	SagaObserved SagaDisposition = "observed"
)

// SagaStep is one committed forward or compensating step of a saga instance.
type SagaStep struct {
	StepIndex          uint16
	StepName           string
	Direction          string
	CommandName        string
	OutcomeID          uint32
	OutcomeName        string
	EffectDisposition  string
	StepIdempotencyKey string
}

// SagaInstanceView is the generated view of one durable saga instance.
type SagaInstanceView struct {
	SagaID              string
	SagaName            string
	ExecutionRole       string
	Status              SagaStatus
	Disposition         SagaDisposition
	Revision            uint64
	FencingToken        uint64
	CurrentStepIndex    uint16
	CancelRequested     bool
	RetryCount          uint8
	StepCount           uint64
	TerminalOutcomeName *string
	DiagnosticReason    *string
	StepLedger          []SagaStep
	StepLedgerJSON      string
	TerminalOutcomeJSON string
	// ContractVersion and PlanHash name the contract version and saga plan
	// the instance was started under and stays pinned to (ADR-0409
	// Amendment 1). They are data about the instance and are never checked
	// against the facade's own contract version.
	ContractVersion uint64
	PlanHash        string
}

// SagaStartResult is the disposition and instance view a saga start returns.
type SagaStartResult struct {
	Disposition SagaDisposition
	Instance    SagaInstanceView
}

var errInvalidSagaResponse = errors.New("RiffDB driver returned an invalid saga view")

func sagaWaitMillis(wait time.Duration) (uint64, error) {
	if wait < 0 || wait > MaxSagaWait {
		return 0, errors.New("saga wait must be between zero and 30 seconds")
	}
	return uint64(wait / time.Millisecond), nil
}

// SagaStartInput adds the start hints to an encoded saga input: `__saga_op`
// and, when a wait is given, `__await_millis`.
func SagaStartInput(input map[string]Value, wait *time.Duration) (map[string]Value, error) {
	request := make(map[string]Value, len(input)+2)
	for name, value := range input {
		request[name] = value
	}
	request["__saga_op"] = String("start")
	if wait != nil {
		millis, err := sagaWaitMillis(*wait)
		if err != nil {
			return nil, err
		}
		request["__await_millis"] = U64(millis)
	}
	return request, nil
}

func sagaOperationInput(operation string, sagaID string, wait *time.Duration) (map[string]Value, error) {
	request := map[string]Value{"__saga_op": String(operation), "saga_id": String(sagaID)}
	if wait != nil {
		millis, err := sagaWaitMillis(*wait)
		if err != nil {
			return nil, err
		}
		request["__await_millis"] = U64(millis)
	}
	return request, nil
}

// InvokeSagaOperation sends one get, await, cancel, or resume for one saga
// identity, the request the Rust client sends, and returns nil exactly when
// the server reports the `not_found` disposition.
func InvokeSagaOperation(ctx context.Context, session *Session, operation Operation, action string, sagaID string, wait *time.Duration, attempts uint32) (*SagaInstanceView, error) {
	switch action {
	case "get", "cancel", "resume":
		if wait != nil {
			return nil, errors.New("invalid generated saga operation")
		}
	case "await":
		if wait == nil {
			return nil, errors.New("saga await requires a wait")
		}
	default:
		return nil, errors.New("invalid generated saga operation")
	}
	request, err := sagaOperationInput(action, sagaID, wait)
	if err != nil {
		return nil, err
	}
	response, err := session.Invoke(ctx, operation, request, Options{MaximumAttempts: attempts})
	if err != nil {
		return nil, err
	}
	return DecodeSagaView(response.Value)
}

// DecodeSagaStart decodes the view a saga start returns; a start always
// returns an instance, and that instance must name the caller's own contract
// version and saga plan hash (ADR-0409 Amendment 1).
func DecodeSagaStart(value Value, contractVersion uint64, planHash string) (SagaStartResult, error) {
	view, err := DecodeSagaView(value)
	if err != nil {
		return SagaStartResult{}, err
	}
	if view == nil || view.ContractVersion != contractVersion || view.PlanHash != planHash {
		return SagaStartResult{}, errInvalidSagaResponse
	}
	return SagaStartResult{Disposition: view.Disposition, Instance: *view}, nil
}

func sagaStatus(value string) (SagaStatus, bool) {
	switch status := SagaStatus(value); status {
	case SagaRunningForward, SagaCompensating, SagaCompleted, SagaAbortedClean,
		SagaAbortedUncompensated, SagaCompensated, SagaBlockedRetryable,
		SagaBlockedAuthority, SagaCompensationFailed:
		return status, true
	}
	return "", false
}

func sagaDisposition(value string) (SagaDisposition, bool) {
	switch disposition := SagaDisposition(value); disposition {
	case SagaAdmitted, SagaReplayed, SagaObserved:
		return disposition, true
	}
	return "", false
}

// DecodeSagaView decodes a saga operation result. It returns nil for the
// `not_found` disposition and an error for any status or disposition outside
// the closed sets (ADR-0409 decisions 4 and 5).
func DecodeSagaView(value Value) (*SagaInstanceView, error) {
	fields, err := RecordFields(value)
	if err != nil {
		return nil, errInvalidSagaResponse
	}
	text := func(name string) (string, error) {
		raw, ok := fields[name]
		if !ok {
			return "", errInvalidSagaResponse
		}
		result, err := StringValue(raw)
		if err != nil {
			return "", errInvalidSagaResponse
		}
		return result, nil
	}
	optionalText := func(name string) (*string, error) {
		raw, ok := fields[name]
		if !ok {
			return nil, errInvalidSagaResponse
		}
		if raw.Type == "null" {
			return nil, nil
		}
		result, err := StringValue(raw)
		if err != nil {
			return nil, errInvalidSagaResponse
		}
		return &result, nil
	}
	unsigned := func(name string, maximum uint64) (uint64, error) {
		raw, ok := fields[name]
		if !ok {
			return 0, errInvalidSagaResponse
		}
		result, err := U64Value(raw)
		if err != nil || result > maximum {
			return 0, errInvalidSagaResponse
		}
		return result, nil
	}
	rawDisposition, err := text("disposition")
	if err != nil {
		return nil, err
	}
	rawStatus, err := text("status")
	if err != nil {
		return nil, err
	}
	if rawDisposition == "not_found" {
		if rawStatus != "not_found" {
			return nil, errInvalidSagaResponse
		}
		return nil, nil
	}
	disposition, ok := sagaDisposition(rawDisposition)
	if !ok {
		return nil, errInvalidSagaResponse
	}
	status, ok := sagaStatus(rawStatus)
	if !ok {
		return nil, errInvalidSagaResponse
	}
	view := SagaInstanceView{Status: status, Disposition: disposition}
	if view.SagaID, err = text("saga_id"); err != nil {
		return nil, err
	}
	if view.SagaName, err = text("saga_name"); err != nil {
		return nil, err
	}
	if view.ExecutionRole, err = text("execution_role"); err != nil {
		return nil, err
	}
	if view.Revision, err = unsigned("revision", ^uint64(0)); err != nil {
		return nil, err
	}
	if view.FencingToken, err = unsigned("fencing_token", ^uint64(0)); err != nil {
		return nil, err
	}
	step, err := unsigned("current_step_index", 0xffff)
	if err != nil {
		return nil, err
	}
	view.CurrentStepIndex = uint16(step)
	retries, err := unsigned("retry_count", 0xff)
	if err != nil {
		return nil, err
	}
	view.RetryCount = uint8(retries)
	if view.StepCount, err = unsigned("step_count", ^uint64(0)); err != nil {
		return nil, err
	}
	cancelRaw, ok := fields["cancel_requested"]
	if !ok {
		return nil, errInvalidSagaResponse
	}
	if view.CancelRequested, err = BoolValue(cancelRaw); err != nil {
		return nil, errInvalidSagaResponse
	}
	if view.TerminalOutcomeName, err = optionalText("terminal_outcome_name"); err != nil {
		return nil, err
	}
	if view.DiagnosticReason, err = optionalText("diagnostic_reason"); err != nil {
		return nil, err
	}
	if view.StepLedgerJSON, err = text("step_ledger_json"); err != nil {
		return nil, err
	}
	if view.TerminalOutcomeJSON, err = text("terminal_outcome_json"); err != nil {
		return nil, err
	}
	if len(view.StepLedgerJSON) > maxSagaLedgerJSONBytes || len(view.TerminalOutcomeJSON) > maxSagaLedgerJSONBytes {
		return nil, errInvalidSagaResponse
	}
	if view.StepLedger, err = decodeSagaLedger(view.StepLedgerJSON); err != nil {
		return nil, err
	}
	if uint64(len(view.StepLedger)) != view.StepCount {
		return nil, errInvalidSagaResponse
	}
	if view.ContractVersion, err = unsigned("contract_version", ^uint64(0)); err != nil {
		return nil, err
	}
	if view.ContractVersion == 0 {
		return nil, errInvalidSagaResponse
	}
	if view.PlanHash, err = text("plan_hash"); err != nil {
		return nil, err
	}
	if !isLowerHexPlanHash(view.PlanHash) {
		return nil, errInvalidSagaResponse
	}
	return &view, nil
}

func isLowerHexPlanHash(text string) bool {
	if len(text) != 64 {
		return false
	}
	for index := 0; index < len(text); index++ {
		character := text[index]
		if !(character >= '0' && character <= '9') && !(character >= 'a' && character <= 'f') {
			return false
		}
	}
	return true
}

func decodeSagaLedger(text string) ([]SagaStep, error) {
	var entries []struct {
		StepIndex          *uint16 `json:"step_index"`
		StepName           *string `json:"step_name"`
		Direction          *string `json:"direction"`
		CommandName        *string `json:"command_name"`
		OutcomeID          *uint32 `json:"outcome_id"`
		OutcomeName        *string `json:"outcome_name"`
		EffectDisposition  *string `json:"effect_disposition"`
		StepIdempotencyKey *string `json:"step_idempotency_key"`
	}
	if err := json.Unmarshal([]byte(text), &entries); err != nil || entries == nil {
		return nil, errInvalidSagaResponse
	}
	steps := make([]SagaStep, 0, len(entries))
	for _, entry := range entries {
		if entry.StepIndex == nil || entry.StepName == nil || entry.Direction == nil ||
			entry.CommandName == nil || entry.OutcomeID == nil || entry.OutcomeName == nil ||
			entry.EffectDisposition == nil || entry.StepIdempotencyKey == nil {
			return nil, errInvalidSagaResponse
		}
		steps = append(steps, SagaStep{
			StepIndex:          *entry.StepIndex,
			StepName:           *entry.StepName,
			Direction:          *entry.Direction,
			CommandName:        *entry.CommandName,
			OutcomeID:          *entry.OutcomeID,
			OutcomeName:        *entry.OutcomeName,
			EffectDisposition:  *entry.EffectDisposition,
			StepIdempotencyKey: *entry.StepIdempotencyKey,
		})
	}
	return steps, nil
}
