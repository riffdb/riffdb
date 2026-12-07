// Package goacceptance exercises the generated TicketDesk Go bindings
// against a scripted driver socket.
package goacceptance

// req: CON-005, CON-008, RAP-007, DRV-001, CTX-005

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	riffdb "riffdb.dev/application"
	ticketdesk "riffdb.dev/examples/ticketdesk/generated/go"
)

const testHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

var identity = riffdb.Identity{
	ApplicationManifestHash: testHash,
	OperationCatalogHash:    testHash,
	ContractLineage:         "TicketDesk",
	ContractVersion:         ticketdesk.ContractVersion,
	ContractBundleHash:      testHash,
	Database:                "default",
	Role:                    "TicketDeskApplication",
	RoleDefinitionHash:      testHash,
	RemoteIdentityHash:      testHash,
}

// A scripted driver that answers every stream acknowledgement per lease and
// records the leases each request carried.
type driver struct {
	path     string
	mu       sync.Mutex
	requests [][]string
}

func startDriver(t *testing.T) *driver {
	t.Helper()
	base := os.Getenv("TMPDIR")
	if base == "" {
		base = os.TempDir()
	}
	root, err := os.MkdirTemp(base, "riffdb-go-ack-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	result := &driver{path: filepath.Join(root, "driver.sock")}
	listener, err := net.Listen("unix", result.path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		connection, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer connection.Close()
		reader := bufio.NewReader(connection)
		for {
			var prefix [4]byte
			if _, err := io.ReadFull(reader, prefix[:]); err != nil {
				return
			}
			body := make([]byte, binary.BigEndian.Uint32(prefix[:]))
			if _, err := io.ReadFull(reader, body); err != nil {
				return
			}
			decoder := json.NewDecoder(strings.NewReader(string(body)))
			decoder.UseNumber()
			var request map[string]any
			if decoder.Decode(&request) != nil {
				return
			}
			switch request["type"] {
			case "handshake":
				write(connection, map[string]any{
					"type": "handshake", "request_id": request["request_id"], "protocol_version": riffdb.ProtocolVersion,
					"driver_identity": "riffdb-driver-host/v1", "application_manifest_hash": identity.ApplicationManifestHash,
					"operation_catalog_hash": identity.OperationCatalogHash, "contract_lineage": identity.ContractLineage,
					"contract_version": identity.ContractVersion, "contract_bundle_hash": identity.ContractBundleHash,
					"database": identity.Database, "role": identity.Role, "role_definition_hash": identity.RoleDefinitionHash,
					"remote_identity_hash": identity.RemoteIdentityHash,
				})
			case "invoke":
				write(connection, result.acknowledge(request))
			}
		}
	}()
	return result
}

func (driver *driver) acknowledge(request map[string]any) map[string]any {
	input, _ := request["input"].(map[string]any)
	leasesValue, _ := input["leases"].(map[string]any)
	leases, _ := leasesValue["value"].([]any)
	_, single := input["event_id"]
	history, _ := input["history_incarnation"].(map[string]any)
	if single || history["value"] != "2" || len(leases) == 0 {
		return map[string]any{"type": "error", "request_id": request["request_id"]}
	}
	seen := make([]string, 0, len(leases))
	answers := make([]any, 0, len(leases))
	for index, raw := range leases {
		fields := raw.(map[string]any)["value"].(map[string]any)
		eventID := fields["event_id"].(map[string]any)["value"].(string)
		token := fields["lease_token"].(map[string]any)["value"].(string)
		seen = append(seen, eventID+"="+token)
		result := "already_resolved"
		if index == 0 {
			result = "applied"
		}
		answers = append(answers, map[string]any{"type": "record", "value": map[string]any{
			"event_id": map[string]any{"type": "string", "value": eventID},
			"result":   map[string]any{"type": "enum", "value": result},
		}})
	}
	driver.mu.Lock()
	driver.requests = append(driver.requests, seen)
	driver.mu.Unlock()
	return map[string]any{
		"type": "result", "request_id": request["request_id"],
		"value": map[string]any{"type": "record", "value": map[string]any{
			"acknowledgements": map[string]any{"type": "list", "value": answers},
		}},
		"application_head": nil, "cursor": nil, "replayed": false,
	}
}

func write(writer io.Writer, value any) {
	body, _ := json.Marshal(value)
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(body)))
	_, _ = writer.Write(append(prefix[:], body...))
}

func delivery(eventID, token string) ticketdesk.EventDelivery[ticketdesk.TicketEventsEvent] {
	return ticketdesk.EventDelivery[ticketdesk.TicketEventsEvent]{EventID: eventID, Attempt: 1, LeaseToken: token, HistoryIncarnation: 2}
}

// ADR-0421: the generated Go stream iterator acknowledges a whole pull in
// one request and answers each delivery in order; Ack is a batch of one.
func TestGeneratedIteratorAcknowledgesAPulledBatchInOneCall(t *testing.T) {
	fake := startDriver(t)
	session, err := riffdb.Connect(context.Background(), fake.path, identity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	client, err := ticketdesk.NewClient(session)
	if err != nil {
		t.Fatal(err)
	}
	iterator := client.TicketEvents(ticketdesk.TicketEventsParams{OrganizationId: "018f0f79-7b5e-7c03-9b12-b16f57a4c998"}, "ticket-worker")
	pulled := []ticketdesk.EventDelivery[ticketdesk.TicketEventsEvent]{delivery("12:0", "bGVhc2U="), delivery("12:1", "bGVhc2Ux"), delivery("13:0", "bGVhc2Uy")}

	answers, err := iterator.AckBatch(context.Background(), pulled)
	if err != nil {
		t.Fatal(err)
	}
	want := []ticketdesk.EventAcknowledgement{
		{EventID: "12:0", Result: ticketdesk.EventMutationApplied},
		{EventID: "12:1", Result: ticketdesk.EventMutationAlreadyResolved},
		{EventID: "13:0", Result: ticketdesk.EventMutationAlreadyResolved},
	}
	if !reflect.DeepEqual(answers, want) {
		t.Fatalf("answers: %#v", answers)
	}
	single, err := iterator.Ack(context.Background(), pulled[0])
	if err != nil || single != ticketdesk.EventMutationApplied {
		t.Fatalf("single acknowledgement: %v %v", single, err)
	}
	fake.mu.Lock()
	requests := fake.requests
	fake.mu.Unlock()
	if !reflect.DeepEqual(requests, [][]string{
		{"12:0=bGVhc2U=", "12:1=bGVhc2Ux", "13:0=bGVhc2Uy"},
		{"12:0=bGVhc2U="},
	}) {
		t.Fatalf("requests: %#v", requests)
	}

	oversized := make([]ticketdesk.EventDelivery[ticketdesk.TicketEventsEvent], 0, 65)
	for ordinal := 0; ordinal < 65; ordinal++ {
		oversized = append(oversized, delivery("14:"+itoa(ordinal), "bGVhc2U="))
	}
	other := delivery("15:0", "bGVhc2U=")
	other.HistoryIncarnation = 3
	for name, batch := range map[string][]ticketdesk.EventDelivery[ticketdesk.TicketEventsEvent]{
		"empty":       nil,
		"oversized":   oversized,
		"descending":  {pulled[1], pulled[0]},
		"duplicate":   {pulled[0], pulled[0]},
		"incarnation": {pulled[2], other},
	} {
		if _, err := iterator.AckBatch(context.Background(), batch); err == nil {
			t.Fatalf("%s batch was sent", name)
		}
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.requests) != 2 {
		t.Fatalf("a refused batch reached the driver: %d requests", len(fake.requests))
	}
}

func itoa(value int) string {
	body, _ := json.Marshal(value)
	return string(body)
}

// ADR-0429 (OBL-0429-3): a sibling capability that re-pulls a reacted item and
// reacts receives RDB-COMMAND-0101 with key_held_by_another_capability, and the
// generated Go reaction helper acknowledges the item before returning the error,
// whereas a rotation successor replays without automatic acknowledgement.
func TestSiblingReactionUnderAHeldKeyIsCompleteAndAcknowledged(t *testing.T) {
	base := os.Getenv("TMPDIR")
	if base == "" {
		base = os.TempDir()
	}
	root, err := os.MkdirTemp(base, "riffdb-go-react-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	socketPath := filepath.Join(root, "driver.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	var mu sync.Mutex
	mode := "sibling"
	var operations []string
	commentID := "018f0f79-7b5e-7c03-9b12-b16f57a4c991"

	go func() {
		connection, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer connection.Close()
		reader := bufio.NewReader(connection)
		for {
			var prefix [4]byte
			if _, err := io.ReadFull(reader, prefix[:]); err != nil {
				return
			}
			body := make([]byte, binary.BigEndian.Uint32(prefix[:]))
			if _, err := io.ReadFull(reader, body); err != nil {
				return
			}
			decoder := json.NewDecoder(strings.NewReader(string(body)))
			decoder.UseNumber()
			var request map[string]any
			if decoder.Decode(&request) != nil {
				return
			}
			switch request["type"] {
			case "handshake":
				write(connection, map[string]any{
					"type": "handshake", "request_id": request["request_id"], "protocol_version": riffdb.ProtocolVersion,
					"driver_identity": "riffdb-driver-host/v1", "application_manifest_hash": identity.ApplicationManifestHash,
					"operation_catalog_hash": identity.OperationCatalogHash, "contract_lineage": identity.ContractLineage,
					"contract_version": identity.ContractVersion, "contract_bundle_hash": identity.ContractBundleHash,
					"database": identity.Database, "role": identity.Role, "role_definition_hash": identity.RoleDefinitionHash,
					"remote_identity_hash": identity.RemoteIdentityHash,
				})
			case "invoke":
				op, _ := request["operation"].(string)
				mu.Lock()
				operations = append(operations, op)
				currentMode := mode
				mu.Unlock()
				switch op {
				case "ticket_activity_triage_ticket_react_comment":
					if currentMode == "sibling" {
						write(connection, map[string]any{
							"type": "error", "request_id": request["request_id"],
							"code": "RDB-COMMAND-0101", "category": "idempotency",
							"operation": "CreateComment", "symbol_path": []any{},
							"idempotency_diagnostic": "key_held_by_another_capability",
							"message":                "idempotency key was reused with different command input",
							"retryability":           "not_retryable",
							"recovery_action":        "correct_request",
							"outcome_uncertain":      false,
						})
					} else {
						write(connection, map[string]any{
							"type": "result", "request_id": request["request_id"],
							"value": map[string]any{"type": "record", "value": map[string]any{
								"outcome":    map[string]any{"type": "enum", "value": "CommentExists"},
								"comment_id": map[string]any{"type": "uuid", "value": commentID},
							}},
							"application_head": 9, "cursor": "riffdb://outcomes/comment/9", "replayed": true,
						})
					}
				case "ticket_activity_triage_ticket_ack":
					write(connection, map[string]any{
						"type": "result", "request_id": request["request_id"],
						"value":            map[string]any{"type": "enum", "value": "applied"},
						"application_head": nil, "cursor": nil, "replayed": false,
					})
				}
			}
		}
	}()

	session, err := riffdb.Connect(context.Background(), socketPath, identity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	client, err := ticketdesk.NewClient(session)
	if err != nil {
		t.Fatal(err)
	}
	orgID := "018f0f79-7b5e-7c03-9b12-b16f57a4c998"
	triage := client.TriageTicket(ticketdesk.TriageTicketParams{OrganizationId: orgID}, "triage-worker")
	item := ticketdesk.ContextualWorkItem[ticketdesk.TicketEventsEvent]{
		Delivery:    delivery("12:0", "bGVhc2U="),
		ContextHead: 12,
		AvailableReactions: []ticketdesk.ContextualReaction{
			{Name: "comment", CommandName: "CreateComment", CommandID: 1, CausationToken: "dG9rZW4="},
		},
	}
	cmdInput := ticketdesk.CreateCommentInput{
		IdempotencyKey: "react-1",
		OrganizationId: orgID,
		CommentId:      commentID,
		TicketId:       "018f0f79-7b5e-7c03-9b12-b16f57a4c992",
		AuthorId:       "018f0f79-7b5e-7c03-9b12-b16f57a4c993",
		Body:           "triage note",
	}

	_, err = triage.ReactComment(context.Background(), item, cmdInput)
	var appErr *riffdb.ApplicationError
	if !errors.As(err, &appErr) || appErr.Details.Code != "RDB-COMMAND-0101" || appErr.Details.IdempotencyDiagnostic != "key_held_by_another_capability" {
		t.Fatalf("expected RDB-COMMAND-0101 with key_held_by_another_capability, got %v", err)
	}
	mu.Lock()
	gotSiblingOps := append([]string(nil), operations...)
	operations = nil
	mode = "rotated"
	mu.Unlock()
	if !reflect.DeepEqual(gotSiblingOps, []string{"ticket_activity_triage_ticket_react_comment", "ticket_activity_triage_ticket_ack"}) {
		t.Fatalf("expected sibling reaction to acknowledge item, got %#v", gotSiblingOps)
	}

	replayed, err := triage.ReactComment(context.Background(), item, cmdInput)
	if err != nil || !replayed.Replayed {
		t.Fatalf("expected rotated successor to replay, got replayed=%#v err=%v", replayed, err)
	}
	mu.Lock()
	gotRotatedOps := append([]string(nil), operations...)
	mu.Unlock()
	if !reflect.DeepEqual(gotRotatedOps, []string{"ticket_activity_triage_ticket_react_comment"}) {
		t.Fatalf("unexpected operations on rotated replay: %#v", gotRotatedOps)
	}
}
