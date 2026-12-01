package ticketdesk

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	riffdb "riffdb.dev/application"
)

const driverTestHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// serveDriver answers one session: it echoes the handshake and replies to
// each invocation with handler's value, reporting every invocation input.
func serveDriver(t *testing.T, handler func(input map[string]any) map[string]any) string {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "rdb-go-td-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	path := filepath.Join(root, "d.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		connection, err := listener.Accept()
		if err != nil {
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
			var request map[string]any
			if json.Unmarshal(body, &request) != nil {
				return
			}
			var response map[string]any
			switch request["type"] {
			case "handshake":
				response = map[string]any{
					"type": "handshake", "request_id": request["request_id"], "protocol_version": riffdb.ProtocolVersion,
					"driver_identity": "riffdb-driver-host/v1", "application_manifest_hash": driverTestHash,
					"operation_catalog_hash": driverTestHash, "contract_lineage": ContractLineage,
					"contract_version": ContractVersion, "contract_bundle_hash": ContractBundleHash,
					"database": "default", "role": "TicketDeskApplication", "role_definition_hash": driverTestHash,
					"remote_identity_hash": driverTestHash,
				}
			case "invoke":
				input, _ := request["input"].(map[string]any)
				response = map[string]any{
					"type": "result", "request_id": request["request_id"], "value": handler(input),
					"application_head": 3, "cursor": nil, "replayed": false,
				}
			default:
				continue
			}
			encoded, _ := json.Marshal(response)
			var length [4]byte
			binary.BigEndian.PutUint32(length[:], uint32(len(encoded)))
			if _, err := connection.Write(append(length[:], encoded...)); err != nil {
				return
			}
		}
	}()
	return path
}

// req: GEN-004, DRV-008
func TestOmittedDefaultedLimitStaysOffTheWire(t *testing.T) {
	inputs := make(chan map[string]any, 2)
	socket := serveDriver(t, func(input map[string]any) map[string]any {
		inputs <- input
		return map[string]any{"type": "record", "value": map[string]any{
			"outcome":  map[string]any{"type": "enum", "value": "Found"},
			"comments": map[string]any{"type": "list", "value": []any{}},
		}}
	})
	ctx := context.Background()
	session, err := riffdb.Connect(ctx, socket, riffdb.Identity{
		ApplicationManifestHash: driverTestHash, OperationCatalogHash: driverTestHash,
		ContractLineage: ContractLineage, ContractVersion: ContractVersion, ContractBundleHash: ContractBundleHash,
		Database: "default", Role: "TicketDeskApplication", RoleDefinitionHash: driverTestHash, RemoteIdentityHash: driverTestHash,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	client, err := NewClient(session)
	if err != nil {
		t.Fatal(err)
	}
	organization := "018f0f79-7b5e-7c03-9b12-b16f57a4c998"
	ticket := "018f0f79-7b5e-7c03-9b12-b16f57a4c999"
	if _, err := client.ListComments(ctx, ListCommentsParams{OrganizationId: organization, TicketId: ticket}); err != nil {
		t.Fatal(err)
	}
	limit := uint32(7)
	if _, err := client.ListComments(ctx, ListCommentsParams{OrganizationId: organization, TicketId: ticket, Limit: &limit}); err != nil {
		t.Fatal(err)
	}
	ids := map[string]any{
		"organization_id": map[string]any{"type": "uuid", "value": organization},
		"ticket_id":       map[string]any{"type": "uuid", "value": ticket},
	}
	if omitted := <-inputs; !reflect.DeepEqual(omitted, ids) {
		t.Fatalf("an omitted defaulted limit reached the wire: %#v", omitted)
	}
	explicit := <-inputs
	if !reflect.DeepEqual(explicit["limit"], map[string]any{"type": "u64", "value": "7"}) {
		t.Fatalf("an explicit limit was not sent exactly: %#v", explicit)
	}
}

func TestGeneratedCommandCodecUsesTaggedUUIDsAndTypedOutcome(t *testing.T) {
	input := encodeCreateCommentInput(CreateCommentInput{
		Body: "hello", AuthorId: "018f0f79-7b5e-7c03-9b12-b16f57a4c991",
		TicketId:       "018f0f79-7b5e-7c03-9b12-b16f57a4c992",
		CommentId:      "018f0f79-7b5e-7c03-9b12-b16f57a4c993",
		IdempotencyKey: "comment-one", OrganizationId: "018f0f79-7b5e-7c03-9b12-b16f57a4c994",
	})
	for _, name := range []string{"author_id", "ticket_id", "comment_id", "organization_id"} {
		if input[name].Type != "uuid" {
			t.Fatalf("%s lost its UUID tag: %#v", name, input[name])
		}
	}
	outcome, err := decodeCreateCommentOutcome(riffdb.Record(map[string]riffdb.Value{
		"outcome":    riffdb.Enum("CommentExists"),
		"comment_id": riffdb.UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c993"),
	}))
	if err != nil {
		t.Fatal(err)
	}
	duplicate, ok := outcome.(CreateCommentCommentExists)
	if !ok || duplicate.CommentId != "018f0f79-7b5e-7c03-9b12-b16f57a4c993" {
		t.Fatalf("declared outcome was not decoded exactly: %#v", outcome)
	}
}

func TestGeneratedQueryOutcomeIsClosed(t *testing.T) {
	result, err := decodeGetTicketResult(riffdb.Record(map[string]riffdb.Value{
		"outcome": riffdb.Enum("NotFound"),
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := result.(GetTicketNotFound); !ok {
		t.Fatalf("unexpected query outcome: %#v", result)
	}
	if _, err := decodeGetTicketResult(riffdb.Record(map[string]riffdb.Value{
		"outcome": riffdb.Enum("Undeclared"),
	})); err == nil {
		t.Fatal("undeclared query outcome was accepted")
	}
}
