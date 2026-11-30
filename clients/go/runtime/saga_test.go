package application

// req: DRV-001, GEN-005

import (
	"encoding/json"
	"os"
	"testing"
	"time"
)

func sagaRecord(status, disposition string) Value {
	return Record(map[string]Value{
		"outcome":               Enum("SagaStatus"),
		"saga_id":               String("018f0f8b-7c6d-7e31-8a4f-000000000901"),
		"saga_name":             String("BookSlot"),
		"execution_role":        String("SlotBookingOrchestrator"),
		"status":                String(status),
		"disposition":           String(disposition),
		"revision":              U64(4),
		"fencing_token":         U64(1),
		"current_step_index":    U64(1),
		"cancel_requested":      Bool(false),
		"retry_count":           U64(0),
		"step_count":            U64(1),
		"terminal_outcome_name": String("SlotBooked"),
		"diagnostic_reason":     Null(),
		"step_ledger_json":      String(`[{"step_index":0,"step_name":"hold","direction":"forward","command_name":"HoldSlot","outcome_id":1,"outcome_name":"SlotHeld","effect_disposition":"effectful","step_idempotency_key":"k"}]`),
		"terminal_outcome_json": String("{}"),
		"contract_version":      U64(1),
		"plan_hash":             String("7acf61313c79ed36dd1eea3d95cc64915dd0e47a4bdbbca847b4d4791ac8c114"),
	})
}

// ADR-0409 decisions 4 and 5: the view carries exactly the closed status and
// disposition sets, and the absent view means `not_found` and nothing else.
func TestSagaViewIsClosedAndAbsenceMeansNotFound(t *testing.T) {
	view, err := DecodeSagaView(sagaRecord("completed", "observed"))
	if err != nil || view == nil || view.Status != SagaCompleted || view.Disposition != SagaObserved || len(view.StepLedger) != 1 || view.StepLedger[0].StepName != "hold" {
		t.Fatalf("completed view did not decode: %+v %v", view, err)
	}
	// ADR-0409 Amendment 1: the instance's identity is data on the view.
	if view.ContractVersion != 1 || view.PlanHash != "7acf61313c79ed36dd1eea3d95cc64915dd0e47a4bdbbca847b4d4791ac8c114" {
		t.Fatalf("view lost the instance identity: %+v", view)
	}
	absent, err := DecodeSagaView(Record(map[string]Value{"status": String("not_found"), "disposition": String("not_found")}))
	if err != nil || absent != nil {
		t.Fatalf("not_found must be the absent view: %+v %v", absent, err)
	}
	for _, pair := range [][2]string{{"Completed", "observed"}, {"finished", "observed"}, {"completed", "not_found"}, {"not_found", "observed"}, {"completed", "started"}} {
		if view, err := DecodeSagaView(sagaRecord(pair[0], pair[1])); err == nil {
			t.Fatalf("%v must be an invalid response, got %+v", pair, view)
		}
	}
}

// ADR-0409 decisions 2, 3 and 6: one spelling per hint, cancel carries only
// the identity, and a wait above 30 s is refused before sending.
func TestSagaRequestsUseOneSpellingAndRefuseAnUnboundedWait(t *testing.T) {
	wait := 30 * time.Second
	request, err := sagaOperationInput("await", "id", &wait)
	if err != nil || len(request) != 3 || request["__await_millis"].Value != "30000" || request["__saga_op"].Value != "await" || request["saga_id"].Value != "id" {
		t.Fatalf("await request is not the Rust request: %+v %v", request, err)
	}
	cancel, err := sagaOperationInput("cancel", "id", nil)
	if err != nil || len(cancel) != 2 {
		t.Fatalf("cancel carries only the saga identity: %+v %v", cancel, err)
	}
	over := MaxSagaWait + time.Millisecond
	if _, err := sagaOperationInput("await", "id", &over); err == nil {
		t.Fatal("a wait above 30 s must be refused")
	}
	if _, err := SagaStartInput(map[string]Value{"saga_id": UUID("id")}, &over); err == nil {
		t.Fatal("a start wait above 30 s must be refused")
	}
	start, err := SagaStartInput(map[string]Value{"await_millis": U64(1)}, nil)
	if err != nil || start["__saga_op"].Value != "start" || start["await_millis"].Value != "1" {
		t.Fatalf("start keeps saga input and adds only the operation hint: %+v %v", start, err)
	}
	if _, ok := start["__await_millis"]; ok {
		t.Fatal("a start without a wait sends no wait hint")
	}
	if _, err := InvokeSagaOperation(t.Context(), nil, Operation{}, "await", "id", nil, 1); err == nil {
		t.Fatal("await without a wait must be refused before sending")
	}
}

// ADR-0409 Checks: the shared saga corpus gives the same closed error class in
// every binding; this is the Go runtime's cell.
func TestGoReturnsTheSharedSagaCorpusErrorClasses(t *testing.T) {
	raw, err := os.ReadFile("../../../fixtures/driver/conformance-app/saga-corpus-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var corpus struct {
		Schema string `json:"schema"`
		Waits  []struct {
			Millis   int64  `json:"millis"`
			Expected string `json:"expected_error_class"`
		} `json:"waits"`
		BaseView map[string]any `json:"base_view"`
		Views    []struct {
			Overrides map[string]any `json:"overrides"`
			Expected  string         `json:"expected_error_class"`
		} `json:"views"`
		StartIdentity struct {
			ContractVersion uint64 `json:"contract_version"`
			PlanHash        string `json:"plan_hash"`
			Views           []struct {
				Overrides map[string]any `json:"overrides"`
				Expected  string         `json:"expected_error_class"`
			} `json:"views"`
		} `json:"start_identity"`
	}
	if err := json.Unmarshal(raw, &corpus); err != nil || corpus.Schema != "riffdb.saga-drift-corpus/v1" {
		t.Fatalf("invalid saga corpus: %v", err)
	}
	for _, wait := range corpus.Waits {
		duration := time.Duration(wait.Millis) * time.Millisecond
		class := "none"
		if _, err := sagaOperationInput("await", "id", &duration); err != nil {
			class = "invalid_input"
		}
		if class != wait.Expected {
			t.Fatalf("wait %d: got %s, want %s", wait.Millis, class, wait.Expected)
		}
	}
	corpusValue := func(value any) Value {
		switch typed := value.(type) {
		case nil:
			return Null()
		case bool:
			return Bool(typed)
		case float64:
			return U64(uint64(typed))
		case string:
			return String(typed)
		}
		t.Fatalf("unsupported saga corpus value %v", value)
		return Value{}
	}
	for _, view := range corpus.Views {
		fields := make(map[string]Value, len(corpus.BaseView))
		for name, value := range corpus.BaseView {
			fields[name] = corpusValue(value)
		}
		for name, value := range view.Overrides {
			fields[name] = corpusValue(value)
		}
		decoded, err := DecodeSagaView(Record(fields))
		class := "none"
		if err != nil {
			class = "invalid_response"
		} else if decoded == nil {
			class = "absent"
		}
		if class != view.Expected {
			t.Fatalf("%v: got %s, want %s", view.Overrides, class, view.Expected)
		}
	}
	// ADR-0409 Amendment 1: a start facade refuses a view that names another
	// contract version or saga plan than its own.
	start := corpus.StartIdentity
	if len(start.Views) == 0 {
		t.Fatal("the saga corpus has no start-identity cases")
	}
	for _, view := range start.Views {
		fields := make(map[string]Value, len(corpus.BaseView))
		for name, value := range corpus.BaseView {
			fields[name] = corpusValue(value)
		}
		for name, value := range view.Overrides {
			fields[name] = corpusValue(value)
		}
		class := "none"
		if _, err := DecodeSagaStart(Record(fields), start.ContractVersion, start.PlanHash); err != nil {
			class = "invalid_response"
		}
		if class != view.Expected {
			t.Fatalf("start %v: got %s, want %s", view.Overrides, class, view.Expected)
		}
	}
}
