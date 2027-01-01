package application

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const testHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

var testIdentity = Identity{
	ApplicationManifestHash: testHash,
	OperationCatalogHash:    testHash,
	ContractLineage:         "TicketDesk",
	ContractVersion:         5,
	ContractBundleHash:      testHash,
	Database:                "default",
	Role:                    "TicketDeskApplication",
	RoleDefinitionHash:      testHash,
	RemoteIdentityHash:      testHash,
}

func TestRetainedSessionPreservesExactFrontier(t *testing.T) {
	fixture := newFixture(t, func(request map[string]any) map[string]any {
		if request["type"] != "invoke" {
			return nil
		}
		return map[string]any{
			"type": "result", "request_id": request["request_id"],
			"value":            map[string]any{"type": "u64", "value": "18446744073709551615"},
			"application_head": uint64(^uint64(0)), "cursor": nil, "replayed": false,
		}
	})
	session, err := Connect(context.Background(), fixture.path, testIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	frontier := uint64(^uint64(0))
	result, err := session.Invoke(context.Background(), Operation{Name: "ticketdesk_get_ticket", InputSchemaHash: testHash}, map[string]Value{"ticket_id": UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c998")}, Options{ReadAfterCommit: &frontier})
	if err != nil {
		t.Fatal(err)
	}
	if result.ApplicationHead == nil || *result.ApplicationHead != frontier {
		t.Fatalf("frontier lost: %#v", result.ApplicationHead)
	}
	if fixture.connections.Load() != 1 || fixture.invocations.Load() != 1 {
		t.Fatalf("session was not retained")
	}
}

func TestStructuredErrorPreservesUncertainty(t *testing.T) {
	fixture := newFixture(t, func(request map[string]any) map[string]any {
		if request["type"] != "invoke" {
			return nil
		}
		return map[string]any{
			"type": "error", "request_id": request["request_id"],
			"code": "RDB-UNCERTAIN-0101", "category": "uncertainty",
			"operation": "ticketdesk_create_comment", "symbol_path": []string{"CreateComment"},
			"contract_lineage": "TicketDesk", "contract_version": uint64(5),
			"trace_id": nil, "incident_id": nil, "message": "command outcome is not yet known",
			"retryability": "not_retryable", "recovery_action": "resolve_with_same_idempotency_key",
			"outcome_uncertain": true,
		}
	})
	session, err := Connect(context.Background(), fixture.path, testIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	_, err = session.Invoke(context.Background(), Operation{Name: "ticketdesk_create_comment", InputSchemaHash: testHash}, map[string]Value{"body": String("hello")}, Options{})
	applicationError, ok := err.(*ApplicationError)
	if !ok || !applicationError.Details.OutcomeUncertain || applicationError.Details.RecoveryAction != "resolve_with_same_idempotency_key" {
		t.Fatalf("uncertainty was weakened: %#v", err)
	}
}

func TestBoundaryContainsNoRemoteTransport(t *testing.T) {
	source, err := os.ReadFile("runtime.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"google.golang.org/grpc", "credential_file", "authorization: bearer", "riffdb-kernel"} {
		if strings.Contains(strings.ToLower(string(source)), forbidden) {
			t.Fatalf("runtime contains forbidden surface %q", forbidden)
		}
	}
}

func TestPackedNegotiationRequiresCompactPredecessor(t *testing.T) {
	if _, err := (Options{AcceptPackedResult: true}).wire(); err == nil {
		t.Fatal("packed result was accepted without compact predecessor")
	}
	if _, err := (Options{AcceptCompactResult: true, AcceptPackedResult: true}).wire(); err != nil {
		t.Fatalf("closed packed negotiation was rejected: %v", err)
	}
}

func TestAdmissionHeadIsTheOnlyStrongerQueryConsistency(t *testing.T) {
	wire, err := (Options{QueryConsistency: AdmissionHead}).wire()
	if err != nil {
		t.Fatalf("admission-head consistency was rejected: %v", err)
	}
	if wire.QueryConsistency == nil || *wire.QueryConsistency != AdmissionHead {
		t.Fatalf("admission-head consistency was not carried: %#v", wire.QueryConsistency)
	}
	if _, err := (Options{QueryConsistency: QueryConsistency("stale_ok")}).wire(); err == nil {
		t.Fatal("unknown query consistency was accepted")
	}
}

func TestPackedCanonicalScalarDecodersRejectWrongTags(t *testing.T) {
	value := []byte{1, 6, 0, 0, 0, 2, 'o', 'k'}
	decoded, err := PackedString(value, 2)
	if err != nil || decoded != "ok" {
		t.Fatalf("packed string changed: %q %v", decoded, err)
	}
	if _, err = PackedString(value, 1); err == nil {
		t.Fatal("packed string exceeded compiler byte bound")
	}
	if _, err = PackedU64(value); err == nil {
		t.Fatal("packed string was accepted as u64")
	}
}

func TestCanonicalValueEncodedLengthMatchesNestedDocumentShape(t *testing.T) {
	value := Record(map[string]Value{
		"context": BytesFrom([]byte{0, 1, 2, 3}),
	})
	length, err := CanonicalValueEncodedLength(value)
	if err != nil {
		t.Fatal(err)
	}
	// record version/tag/count + field ID + bytes version/tag/length/payload
	if length != 6+4+6+4 {
		t.Fatalf("canonical length changed: %d", length)
	}
	if _, err = CanonicalValueEncodedLength(Value{Type: "peer-kind"}); err == nil {
		t.Fatal("unknown canonical value kind was accepted")
	}
}

func TestRequestIdentityPrefixesAreUniqueAcrossConcurrentSessions(t *testing.T) {
	first := &Session{requestPrefix: newSessionRequestPrefix()}
	second := &Session{requestPrefix: newSessionRequestPrefix()}
	firstID := first.requestID("invoke")
	secondID := second.requestID("invoke")
	if firstID == secondID || !requestPattern.MatchString(firstID) || !requestPattern.MatchString(secondID) {
		t.Fatalf("session request identities are not distinct valid protocol values: %q %q", firstID, secondID)
	}
}

func TestSchemaBoundDecimalAcceptsMissingWirePrecision(t *testing.T) {
	decimal, err := DecimalValueWithSchema(Value{
		Type: "decimal",
		Value: Decimal{
			Coefficient: "ASw=",
			Scale:       0,
		},
	}, 39, 0)
	if err != nil {
		t.Fatal(err)
	}
	if decimal.Precision != 39 || decimal.Scale != 0 {
		t.Fatalf("schema identity was not restored: %#v", decimal)
	}
	wrong := uint32(38)
	if _, err = DecimalValueWithSchema(Value{
		Type: "decimal",
		Value: Decimal{
			Coefficient: "ASw=",
			Scale:       0,
			Precision:   &wrong,
		},
	}, 39, 0); err == nil {
		t.Fatal("conflicting wire precision was accepted")
	}
}

func TestVectorRegistryPreservesCanonicalBinary32Components(t *testing.T) {
	value := VectorFrom([]float32{-0.0, 1.5, -2.25})
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Value
	if err = json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	vector, err := VectorValue(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(vector) != 3 || math.Signbit(float64(vector[0])) || vector[1] != 1.5 || vector[2] != -2.25 {
		t.Fatalf("vector changed across driver registry: %#v", vector)
	}
	if validateValue(Value{Type: "vector", Value: Vector{ComponentBits: []uint32{f32bits(float32(math.NaN()))}}}, 0) == nil {
		t.Fatal("non-finite vector was accepted")
	}
}

func f32bits(value float32) uint32 { return math.Float32bits(value) }

type fixture struct {
	path        string
	listener    net.Listener
	connections atomic.Uint32
	invocations atomic.Uint32
	invoked     chan struct{}
	cancelled   chan struct{}
}

func newFixture(t *testing.T, handler func(map[string]any) map[string]any) *fixture {
	t.Helper()
	root, err := os.MkdirTemp(filepath.Join(os.Getenv("HOME"), "tmp"), "riffdb-go-driver-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	listener, err := net.Listen("unix", filepath.Join(root, "driver.sock"))
	if err != nil {
		t.Fatal(err)
	}
	result := &fixture{path: filepath.Join(root, "driver.sock"), listener: listener, invoked: make(chan struct{}, 1), cancelled: make(chan struct{}, 1)}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		connection, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		result.connections.Add(1)
		defer connection.Close()
		reader := bufio.NewReader(connection)
		for {
			body, readErr := readTestFrame(reader)
			if readErr != nil {
				return
			}
			decoder := json.NewDecoder(strings.NewReader(string(body)))
			decoder.UseNumber()
			var request map[string]any
			if decoder.Decode(&request) != nil {
				return
			}
			if request["type"] == "handshake" {
				writeTestFrame(connection, map[string]any{
					"type": "handshake", "request_id": request["request_id"], "protocol_version": ProtocolVersion,
					"driver_identity": "riffdb-driver-host/v1", "application_manifest_hash": testIdentity.ApplicationManifestHash,
					"operation_catalog_hash": testIdentity.OperationCatalogHash, "contract_lineage": testIdentity.ContractLineage,
					"contract_version": testIdentity.ContractVersion, "contract_bundle_hash": testIdentity.ContractBundleHash,
					"database": testIdentity.Database, "role": testIdentity.Role, "role_definition_hash": testIdentity.RoleDefinitionHash,
					"remote_identity_hash": testIdentity.RemoteIdentityHash,
				})
				continue
			}
			if request["type"] == "invoke" {
				result.invocations.Add(1)
				result.invoked <- struct{}{}
			}
			if request["type"] == "cancel" {
				result.cancelled <- struct{}{}
			}
			if response := handler(request); response != nil {
				writeTestFrame(connection, response)
			}
		}
	}()
	return result
}

func readTestFrame(reader io.Reader) ([]byte, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return nil, err
	}
	body := make([]byte, binary.BigEndian.Uint32(prefix[:]))
	_, err := io.ReadFull(reader, body)
	return body, err
}
func writeTestFrame(writer io.Writer, value any) {
	body, _ := json.Marshal(value)
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(body)))
	_, _ = writer.Write(append(prefix[:], body...))
}

func TestContextCancellationSendsCancel(t *testing.T) {
	fixture := newFixture(t, func(request map[string]any) map[string]any {
		if request["type"] == "cancel" {
			return map[string]any{"type": "cancelled", "request_id": request["request_id"], "target_request_id": request["target_request_id"], "terminal": false, "outcome_uncertain": true}
		}
		return nil
	})
	session, err := Connect(context.Background(), fixture.path, testIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_, _ = session.Invoke(ctx, Operation{Name: "ticketdesk_create_comment", InputSchemaHash: testHash}, map[string]Value{"body": String("hello")}, Options{Deadline: time.Second})
		close(done)
	}()
	<-fixture.invoked
	cancel()
	<-fixture.cancelled
	select {
	case <-done:
		t.Fatal("cancel acknowledgement was mistaken for a terminal command result")
	default:
	}
}

// req: DRV-007, DRV-011
func TestCancelledCallWithSilentDriverReportsUncertaintyAndReleasesSlot(t *testing.T) {
	fixture := newFixture(t, func(_ map[string]any) map[string]any { return nil })
	session, err := Connect(context.Background(), fixture.path, testIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := session.Invoke(ctx, Operation{Name: "ticketdesk_create_comment", InputSchemaHash: testHash}, map[string]Value{"body": String("hello")}, Options{})
		done <- err
	}()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	select {
	case <-fixture.invoked:
	case <-deadline.C:
		t.Fatal("driver did not receive the invocation")
	}
	cancel()
	select {
	case <-fixture.cancelled:
	case <-deadline.C:
		t.Fatal("driver did not receive the cancellation")
	}
	select {
	case err := <-done:
		var application *ApplicationError
		if !errors.As(err, &application) || !application.Details.OutcomeUncertain || application.Details.RecoveryAction != "resolve_with_same_idempotency_key" {
			t.Fatalf("a silent driver leaves the submitted outcome uncertain, got %v", err)
		}
	case <-deadline.C:
		t.Fatal("cancelled call waited indefinitely for a silent driver")
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if len(session.pending) != 0 {
		t.Fatalf("cancelled call retained %d pending slots", len(session.pending))
	}
}

// req: DRV-005, DRV-007, DRV-008, DX-004, DX-046
func TestSessionResolvesBoundTenantFromIdentityOrEnvironment(t *testing.T) {
	fixture := newFixture(t, func(request map[string]any) map[string]any { return nil })
	t.Setenv("RIFFDB_TENANT", "dev-tenant")
	session, err := Connect(context.Background(), fixture.path, testIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	if session.Tenant() != "dev-tenant" {
		t.Fatalf("expected bound tenant dev-tenant, got %q", session.Tenant())
	}
	badIdentity := testIdentity
	badIdentity.Tenant = "bad tenant"
	if _, err := Connect(context.Background(), fixture.path, badIdentity); err == nil {
		t.Fatal("expected invalid tenant with whitespace to fail closed")
	}
}

// req: DRV-005, DRV-006, DX-004
func TestConnectFromEnvAndJsonMarshaling(t *testing.T) {
	fixture := newFixture(t, func(request map[string]any) map[string]any { return nil })
	t.Setenv("RIFFDB_DRIVER_SOCKET", fixture.path)
	t.Setenv("RIFFDB_ROLE", "TicketDeskApplication")
	session, err := ConnectFromEnv(context.Background(), Identity{
		ContractLineage:    "TicketDesk",
		ContractVersion:    5,
		ContractBundleHash: testHash,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	resolved := session.Identity()
	if resolved.Database != "default" || resolved.ApplicationManifestHash != testHash || resolved.OperationCatalogHash != testHash {
		t.Fatalf("expected handshake to resolve optional hashes and database, got %#v", resolved)
	}

	ts := Instant{Seconds: 1711886400, Nanos: 500_000_000}
	if ts.String() != "2024-03-31T12:00:00.5Z" {
		t.Fatalf("unexpected Instant.String(): %q", ts.String())
	}
	roundTripped := InstantFromTime(ts.Time())
	if roundTripped != ts {
		t.Fatalf("expected InstantFromTime(ts.Time()) == %#v, got %#v", ts, roundTripped)
	}
	encodedTS, err := json.Marshal(ts)
	if err != nil || string(encodedTS) != `"2024-03-31T12:00:00.5Z"` {
		t.Fatalf("unexpected Instant JSON: %s (%v)", string(encodedTS), err)
	}
	var decodedTS Instant
	if err := json.Unmarshal(encodedTS, &decodedTS); err != nil || decodedTS != ts {
		t.Fatalf("unexpected Instant unmarshal: %#v (%v)", decodedTS, err)
	}
	for _, tc := range []struct {
		raw     string
		seconds int64
		nanos   uint32
	}{
		{raw: `{"seconds":9007199254740993,"nanos":123}`, seconds: 9007199254740993, nanos: 123},
		{raw: `{"seconds":9223372036854775807,"nanos":999999999}`, seconds: math.MaxInt64, nanos: 999_999_999},
		{raw: `{"seconds":-9223372036854775808}`, seconds: math.MinInt64, nanos: 0},
		{raw: `{"seconds":"9007199254740993","nanos":0}`, seconds: 9007199254740993, nanos: 0},
	} {
		var exact Instant
		if err := json.Unmarshal([]byte(tc.raw), &exact); err != nil {
			t.Fatalf("expected %s to unmarshal cleanly, got %v", tc.raw, err)
		}
		if exact.Seconds != tc.seconds || exact.Nanos != tc.nanos {
			t.Fatalf("expected %s -> (%d, %d), got (%d, %d)", tc.raw, tc.seconds, tc.nanos, exact.Seconds, exact.Nanos)
		}
	}
	for _, invalidRaw := range []string{
		`{"seconds":9223372036854775808,"nanos":0}`,
		`{"seconds":-9223372036854775809,"nanos":0}`,
		`{"seconds":1e100,"nanos":0}`,
		`{"seconds":1e3,"nanos":0}`,
		`{"seconds":1.5,"nanos":0}`,
		`{"seconds":100,"nanos":1.5}`,
		`{"seconds":100,"nanos":1000000000}`,
		`{"seconds":100,"nanos":-1}`,
		`{}`,
		`null`,
	} {
		var rejected Instant
		if err := json.Unmarshal([]byte(invalidRaw), &rejected); err == nil {
			t.Fatalf("expected invalid Instant JSON %s to fail closed, got %#v", invalidRaw, rejected)
		}
	}

	prefixedFixture := newFixture(t, func(request map[string]any) map[string]any { return nil })
	t.Setenv("AGENT_ALPHA_RIFFDB_DRIVER_SOCKET", prefixedFixture.path)
	t.Setenv("AGENT_ALPHA_RIFFDB_ROLE", "TicketDeskApplication")
	prefixedSession, err := ConnectFromEnv(context.Background(), Identity{
		ContractLineage:    "TicketDesk",
		ContractVersion:    5,
		ContractBundleHash: testHash,
	}, "AGENT_ALPHA_")
	if err != nil {
		t.Fatalf("expected AGENT_ALPHA_ prefix to resolve AGENT_ALPHA_RIFFDB_* env vars, got %v", err)
	}
	_ = prefixedSession.Close()

	if _, err := ConnectFromEnv(context.Background(), Identity{
		ContractLineage:    "TicketDesk",
		ContractVersion:    5,
		ContractBundleHash: testHash,
	}, "MISSING_APP_"); err == nil {
		t.Fatal("expected missing prefixed env vars to fail closed instead of falling back to global RIFFDB_*")
	}

	dec := ExactDecimal{CoefficientTwosComplement: []byte{0xff, 0x7f}, Scale: 2, Precision: 4}
	if dec.String() != "-1.29" {
		t.Fatalf("unexpected ExactDecimal.String(): %q", dec.String())
	}
	money := ExactMoney{
		Currency: "USD",
		Amount:   ExactDecimal{CoefficientTwosComplement: []byte{0x09, 0xc4}, Scale: 2, Precision: 38},
	}
	encodedMoney, err := json.Marshal(money)
	if err != nil || string(encodedMoney) != `{"currency":"USD","amount":"25.00"}` {
		t.Fatalf("unexpected ExactMoney JSON: %s (%v)", string(encodedMoney), err)
	}
}

func TestAlreadyCancelledContextDoesNotSubmitRequest(t *testing.T) {
	fixture := newFixture(t, func(request map[string]any) map[string]any {
		return map[string]any{
			"type": "result", "request_id": request["request_id"],
			"value":            map[string]any{"type": "u64", "value": "1"},
			"application_head": uint64(1), "cursor": nil, "replayed": false,
		}
	})
	session, err := Connect(context.Background(), fixture.path, testIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = session.Invoke(
		cancelledCtx,
		Operation{Name: "ticketdesk_create_comment", InputSchemaHash: testHash},
		map[string]Value{"body": String("hello")},
		Options{},
	)
	if err == nil {
		t.Fatal("expected already-cancelled context to fail before submission")
	}
	if fixture.invocations.Load() != 0 {
		t.Fatalf("expected 0 driver invocations with pre-cancelled context, got %d", fixture.invocations.Load())
	}
}

func shortSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "rdb-go-*")
	if err != nil {
		return t.TempDir()
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestSessionRejectsCallsAfterPeerEOF(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "eof.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	peerClosed := make(chan struct{})
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		reader := bufio.NewReader(conn)
		body, readErr := readTestFrame(reader)
		if readErr != nil {
			_ = conn.Close()
			return
		}
		var request map[string]any
		if json.Unmarshal(body, &request) != nil {
			_ = conn.Close()
			return
		}
		writeTestFrame(conn, map[string]any{
			"type": "handshake", "request_id": request["request_id"], "protocol_version": ProtocolVersion,
			"driver_identity": "riffdb-driver-host/v1", "application_manifest_hash": testIdentity.ApplicationManifestHash,
			"operation_catalog_hash": testIdentity.OperationCatalogHash, "contract_lineage": testIdentity.ContractLineage,
			"contract_version": testIdentity.ContractVersion, "contract_bundle_hash": testIdentity.ContractBundleHash,
			"database": testIdentity.Database, "role": testIdentity.Role, "role_definition_hash": testIdentity.RoleDefinitionHash,
			"remote_identity_hash": testIdentity.RemoteIdentityHash,
		})
		_, _ = readTestFrame(reader)
		_ = conn.Close()
		_ = listener.Close()
		close(peerClosed)
	}()

	session, err := Connect(context.Background(), socketPath, testIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })

	_, err = session.Invoke(
		context.Background(),
		Operation{Name: "ticketdesk_get_ticket", InputSchemaHash: testHash},
		map[string]Value{"ticket_id": UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c998")},
		Options{},
	)
	if err == nil {
		t.Fatal("expected first call to fail on peer EOF")
	}
	<-peerClosed

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err = session.Invoke(
		ctx,
		Operation{Name: "ticketdesk_get_ticket", InputSchemaHash: testHash},
		map[string]Value{"ticket_id": UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c998")},
		Options{},
	)
	if err == nil {
		t.Fatal("expected subsequent call after peer EOF to fail immediately")
	}
	if ctx.Err() != nil {
		t.Fatalf("subsequent call after peer EOF hung until context timeout: %v", err)
	}
}

func TestInvalidUTF8InputIsRejectedBeforeSerialization(t *testing.T) {
	fixture := newFixture(t, func(request map[string]any) map[string]any {
		return map[string]any{
			"type": "result", "request_id": request["request_id"],
			"value":            map[string]any{"type": "u64", "value": "1"},
			"application_head": uint64(1), "cursor": nil, "replayed": false,
		}
	})
	session, err := Connect(context.Background(), fixture.path, testIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })

	invalidUTF8 := string([]byte{0xff})
	_, err = session.Invoke(
		context.Background(),
		Operation{Name: "ticketdesk_create_comment", InputSchemaHash: testHash},
		map[string]Value{"body": String(invalidUTF8)},
		Options{},
	)
	if err == nil {
		t.Fatal("expected invalid UTF-8 string input to be rejected before serialization")
	}
	_, err = session.Invoke(
		context.Background(),
		Operation{Name: "ticketdesk_create_comment", InputSchemaHash: testHash},
		map[string]Value{"nested": Record(map[string]Value{"body": String(invalidUTF8)})},
		Options{},
	)
	if err == nil {
		t.Fatal("expected nested invalid UTF-8 string input to be rejected before serialization")
	}
	if fixture.invocations.Load() != 0 {
		t.Fatalf("expected 0 driver invocations for invalid UTF-8 inputs, got %d", fixture.invocations.Load())
	}
}

func TestExtendedYearInstantJSONRoundTripAndIncompleteBatchRejection(t *testing.T) {
	for _, sample := range []Instant{
		{Seconds: 253_402_300_800, Nanos: 123_000_000}, // Year 10000
		{Seconds: -62_167_219_200, Nanos: 0},           // Year 0000
		{Seconds: -62_198_755_200, Nanos: 500_000_000}, // Year -0001
		{Seconds: math.MaxInt64, Nanos: 999_999_999},
		{Seconds: math.MinInt64, Nanos: 0},
	} {
		encoded, err := json.Marshal(sample)
		if err != nil {
			t.Fatalf("expected Instant %#v to marshal, got %v", sample, err)
		}
		var decoded Instant
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatalf("expected Instant %s to unmarshal, got %v", string(encoded), err)
		}
		if decoded != sample {
			t.Fatalf("expected round-tripped Instant %#v, got %#v (JSON %s)", sample, decoded, string(encoded))
		}
	}

	fixture := newFixture(t, func(request map[string]any) map[string]any {
		if request["type"] == "batch" {
			return map[string]any{
				"type":       "batch_result",
				"request_id": request["request_id"],
				"checkpoint": uint32(2),
				"total":      uint32(2),
				"items":      []any{},
			}
		}
		return nil
	})
	session, err := Connect(context.Background(), fixture.path, testIdentity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })

	_, err = session.Batch(
		context.Background(),
		Operation{Name: "ticketdesk_create_comment", InputSchemaHash: testHash},
		[]map[string]Value{
			{"body": String("first")},
			{"body": String("second")},
		},
		2,
		0,
		Options{},
	)
	if err == nil {
		t.Fatal("expected incomplete batch receipt with empty items to be rejected")
	}
}

// req: DRV-004, DRV-007
func TestMinimalEnvHandshakeAndAutoReconnectAfterDriverRestart(t *testing.T) {
	socketPath := filepath.Join(shortSocketDir(t), "restart.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	var handshakes atomic.Uint32
	firstDropDone := make(chan struct{})
	verifyingReconnect := make(chan struct{})
	finishReconnect := make(chan struct{})
	defer close(finishReconnect)
	go func() {
		// First connection: handshake, then drop on first invoke
		conn1, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		reader1 := bufio.NewReader(conn1)
		body1, readErr := readTestFrame(reader1)
		if readErr != nil {
			_ = conn1.Close()
			return
		}
		var req1 map[string]any
		_ = json.Unmarshal(body1, &req1)
		handshakes.Add(1)
		writeTestFrame(conn1, map[string]any{
			"type": "handshake", "request_id": req1["request_id"], "protocol_version": ProtocolVersion,
			"driver_identity": "riffdb-driver-host/v1", "application_manifest_hash": testIdentity.ApplicationManifestHash,
			"operation_catalog_hash": testIdentity.OperationCatalogHash, "contract_lineage": testIdentity.ContractLineage,
			"contract_version": testIdentity.ContractVersion, "contract_bundle_hash": testIdentity.ContractBundleHash,
			"database": testIdentity.Database, "role": testIdentity.Role, "role_definition_hash": testIdentity.RoleDefinitionHash,
			"remote_identity_hash": testIdentity.RemoteIdentityHash,
		})
		_, _ = readTestFrame(reader1)
		_ = conn1.Close()
		close(firstDropDone)

		// Second connection (after reconnect): handshake and answer invoke
		conn2, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn2.Close()
		reader2 := bufio.NewReader(conn2)
		for {
			body2, readErr := readTestFrame(reader2)
			if readErr != nil {
				return
			}
			var req2 map[string]any
			if json.Unmarshal(body2, &req2) != nil {
				return
			}
			if req2["type"] == "handshake" {
				handshakes.Add(1)
				close(verifyingReconnect)
				<-finishReconnect
				writeTestFrame(conn2, map[string]any{
					"type": "handshake", "request_id": req2["request_id"], "protocol_version": ProtocolVersion,
					"driver_identity": "riffdb-driver-host/v1", "application_manifest_hash": testIdentity.ApplicationManifestHash,
					"operation_catalog_hash": testIdentity.OperationCatalogHash, "contract_lineage": testIdentity.ContractLineage,
					"contract_version": testIdentity.ContractVersion, "contract_bundle_hash": testIdentity.ContractBundleHash,
					"database": testIdentity.Database, "role": testIdentity.Role, "role_definition_hash": testIdentity.RoleDefinitionHash,
					"remote_identity_hash": testIdentity.RemoteIdentityHash,
				})
				continue
			}
			if req2["type"] == "invoke" {
				writeTestFrame(conn2, map[string]any{
					"type": "result", "request_id": req2["request_id"],
					"value":            map[string]any{"type": "u64", "value": "42"},
					"application_head": uint64(42), "cursor": nil, "replayed": false,
				})
			}
		}
	}()

	t.Setenv("RIFFDB_DRIVER_SOCKET", socketPath)
	session, err := ConnectFromEnv(context.Background(), Identity{}, "")
	if err != nil {
		t.Fatalf("expected minimal RIFFDB_DRIVER_SOCKET ConnectFromEnv to succeed, got %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })

	resolved := session.Identity()
	if resolved.ContractLineage != testIdentity.ContractLineage || resolved.ContractVersion != testIdentity.ContractVersion || resolved.Role != testIdentity.Role {
		t.Fatalf("expected handshake to resolve full identity, got %#v", resolved)
	}

	op := Operation{Name: "ticketdesk_create_comment", InputSchemaHash: testHash}
	input := map[string]Value{"body": String("hello")}
	_, err = session.Invoke(context.Background(), op, input, Options{})
	var application *ApplicationError
	if !errors.As(err, &application) ||
		application.Details.Code != "RDB-UNCERTAIN-0101" ||
		!application.Details.OutcomeUncertain ||
		application.Details.RecoveryAction != "resolve_with_same_idempotency_key" {
		t.Errorf("a dropped submitted command must preserve outcome uncertainty, got %v", err)
	}
	<-firstDropDone

	type invocation struct {
		result Result
		err    error
	}
	reconnected := make(chan invocation, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		result, err := session.Invoke(ctx, op, input, Options{})
		reconnected <- invocation{result, err}
	}()
	select {
	case <-verifyingReconnect:
	case <-ctx.Done():
		t.Fatal("replacement connection did not send a handshake")
	}
	waiting, cancelWaiting := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelWaiting()
	if _, err := session.Invoke(waiting, op, input, Options{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("an invocation waiting for a verified socket expires before submission, got %v", err)
	}
	finishReconnect <- struct{}{}
	completed := <-reconnected
	result, err := completed.result, completed.err
	if err != nil {
		t.Fatalf("expected second call to automatically reconnect and succeed, got %v", err)
	}
	if result.ApplicationHead == nil || *result.ApplicationHead != 42 || handshakes.Load() != 2 {
		t.Fatalf("unexpected reconnect result: head=%v handshakes=%d", result.ApplicationHead, handshakes.Load())
	}

	missingSocket := filepath.Join(shortSocketDir(t), "missing.sock")
	_, dialErr := Connect(context.Background(), missingSocket, testIdentity)
	if dialErr == nil || !strings.Contains(dialErr.Error(), "RiffDB driver session failed:") || !strings.Contains(dialErr.Error(), "missing.sock") {
		t.Fatalf("expected dial error to preserve underlying cause, got %v", dialErr)
	}
}

func TestDecodeApplicationErrorEnforcesClosedAuthorizationDiagnostic(t *testing.T) {
	validBody := []byte(`{"type":"error","request_id":"018f0f79-7b5e-7c03-9b12-b16f57a4c998","code":"RDB-AUTH-0214","category":"authorization","operation":"ExecuteQuery","symbol_path":["Todo"],"authorization_diagnostic":"scan_budget_exceeded","message":"application operation is not authorized","retryability":"not_retryable","recovery_action":"reauthenticate","outcome_uncertain":false}`)
	appErr, err := decodeApplicationError(validBody)
	if err != nil {
		t.Fatalf("expected valid RDB-AUTH-0214 diagnostic to decode, got %v", err)
	}
	if appErr.Details.AuthorizationDiagnostic != "scan_budget_exceeded" || len(appErr.Details.SymbolPath) != 1 || appErr.Details.SymbolPath[0] != "Todo" {
		t.Fatalf("unexpected decoded details: %#v", appErr.Details)
	}
	if !strings.Contains(appErr.Error(), "[diagnostic: scan_budget_exceeded]") {
		t.Fatalf("expected formatted error to include diagnostic, got %q", appErr.Error())
	}

	unknownDiagnostic := []byte(`{"type":"error","request_id":"018f0f79-7b5e-7c03-9b12-b16f57a4c998","code":"RDB-AUTH-0214","category":"authorization","symbol_path":[],"authorization_diagnostic":"not_a_real_diagnostic","message":"application operation is not authorized","retryability":"not_retryable","recovery_action":"reauthenticate","outcome_uncertain":false}`)
	if _, err := decodeApplicationError(unknownDiagnostic); err == nil {
		t.Fatal("expected unknown authorization_diagnostic to fail closed")
	}

	wrongCodeDiagnostic := []byte(`{"type":"error","request_id":"018f0f79-7b5e-7c03-9b12-b16f57a4c998","code":"RDB-APP-0201","category":"contract","symbol_path":[],"authorization_diagnostic":"scan_budget_exceeded","message":"contract is not deployed","retryability":"not_retryable","recovery_action":"refresh_contract","outcome_uncertain":false}`)
	if _, err := decodeApplicationError(wrongCodeDiagnostic); err == nil {
		t.Fatal("expected authorization_diagnostic on non-RDB-AUTH-0214 error to fail closed")
	}
}

// req: RAP-007, DRV-001
func TestDecodeApplicationErrorEnforcesClosedIdempotencyDiagnostic(t *testing.T) {
	validBody := []byte(`{"type":"error","request_id":"018f0f79-7b5e-7c03-9b12-b16f57a4c998","code":"RDB-COMMAND-0101","category":"idempotency","operation":"ExecuteCommand","symbol_path":[],"idempotency_diagnostic":"key_held_by_another_capability","message":"idempotency key was reused with different command input","retryability":"not_retryable","recovery_action":"correct_request","outcome_uncertain":false}`)
	appErr, err := decodeApplicationError(validBody)
	if err != nil {
		t.Fatalf("expected valid RDB-COMMAND-0101 diagnostic to decode, got %v", err)
	}
	if appErr.Details.IdempotencyDiagnostic != "key_held_by_another_capability" {
		t.Fatalf("unexpected decoded details: %#v", appErr.Details)
	}
	if !strings.Contains(appErr.Error(), "[diagnostic: key_held_by_another_capability]") {
		t.Fatalf("expected formatted error to include diagnostic, got %q", appErr.Error())
	}

	unknownDiagnostic := []byte(`{"type":"error","request_id":"018f0f79-7b5e-7c03-9b12-b16f57a4c998","code":"RDB-COMMAND-0101","category":"idempotency","symbol_path":[],"idempotency_diagnostic":"not_a_real_diagnostic","message":"idempotency key was reused with different command input","retryability":"not_retryable","recovery_action":"correct_request","outcome_uncertain":false}`)
	if _, err := decodeApplicationError(unknownDiagnostic); err == nil {
		t.Fatal("expected unknown idempotency_diagnostic to fail closed")
	}

	wrongCodeDiagnostic := []byte(`{"type":"error","request_id":"018f0f79-7b5e-7c03-9b12-b16f57a4c998","code":"RDB-INPUT-0101","category":"input","symbol_path":[],"idempotency_diagnostic":"key_held_by_another_capability","message":"application input is invalid","retryability":"not_retryable","recovery_action":"correct_request","outcome_uncertain":false}`)
	if _, err := decodeApplicationError(wrongCodeDiagnostic); err == nil {
		t.Fatal("expected idempotency_diagnostic on non-RDB-COMMAND-0101 error to fail closed")
	}
}

// req: RAP-007
func TestDriverErrorKeepsClosedExecutionResource(t *testing.T) {
	body := []byte(`{"type":"error","code":"RDB-COMMAND-0102","category":"execution","operation":"ExecuteQuery","symbol_path":[],"resource":"hidden work ceiling","message":"hidden work ceiling reached","retryability":"not_retryable","recovery_action":"correct_request","outcome_uncertain":false}`)
	appError, err := decodeApplicationError(body)
	if err != nil {
		t.Fatal(err)
	}
	details, err := json.Marshal(appError.Details)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(details), `"resource":"hidden work ceiling"`) {
		t.Fatalf("decoded details dropped the closed resource: %s", details)
	}
	for _, invalid := range [][]byte{
		[]byte(strings.Replace(string(body), `"resource":"hidden work ceiling"`, `"resource":"unregistered"`, 1)),
		[]byte(strings.Replace(string(body), "RDB-COMMAND-0102", "RDB-INPUT-0101", 1)),
	} {
		if _, err := decodeApplicationError(invalid); err == nil {
			t.Fatal("accepted an invalid execution resource")
		}
	}
}

// req: GEN-005, DRV-007
func TestApplicationUUIDIsAnyCanonicalLowercaseText(t *testing.T) {
	operation := Operation{Name: "op", InputSchemaHash: testHash}
	for _, text := range []string{
		"00000000-0000-0000-0000-000000000000",
		"ffffffff-ffff-ffff-ffff-ffffffffffff",
		"018f0f8b-7c6d-7e31-0a4f-000000000901",
	} {
		if err := validateOperation(operation, map[string]Value{"id": UUID(text)}); err != nil {
			t.Fatalf("uuid %s refused: %v", text, err)
		}
	}
	for _, text := range []string{
		"018F0F8B-7C6D-7E31-8A4F-000000000902",
		"{018f0f8b-7c6d-7e31-8a4f-000000000903}",
		"018f0f8b7c6d7e318a4f000000000904",
		"urn:uuid:018f0f8b-7c6d-7e31-8a4f-000000000905",
		"018f0f8b-7c6d-7e31-8a4f0-00000000906",
	} {
		if err := validateOperation(operation, map[string]Value{"id": UUID(text)}); err == nil {
			t.Fatalf("non-canonical uuid %s accepted", text)
		}
	}
}

// ADR-0447 OBL-0447-3: ErrorDetails marshals every field with canonical snake_case json tags.
func TestErrorDetailsJSONSnakeCase(t *testing.T) {
	version := uint64(2)
	details := ErrorDetails{
		Code:                    "RDB-AUTH-0214",
		Category:                "authorization",
		Operation:               "ExecuteQuery",
		SymbolPath:              []string{"orders", "list"},
		AuthorizationDiagnostic: "missing_permission",
		ContractLineage:         "OrderDesk",
		ContractVersion:         &version,
		Message:                 "application operation is not authorized",
		Retryability:            "not_retryable",
		RecoveryAction:          "obtain_permission",
		OutcomeUncertain:        false,
	}
	encoded, err := json.Marshal(details)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{
		"code",
		"category",
		"operation",
		"symbol_path",
		"authorization_diagnostic",
		"contract_lineage",
		"contract_version",
		"message",
		"retryability",
		"recovery_action",
		"outcome_uncertain",
	} {
		if _, ok := decoded[key]; !ok {
			t.Fatalf("ErrorDetails JSON missing snake_case key %q: %s", key, encoded)
		}
	}
	for _, forbidden := range []string{"Code", "AuthorizationDiagnostic", "OutcomeUncertain"} {
		if _, ok := decoded[forbidden]; ok {
			t.Fatalf("ErrorDetails JSON must not emit PascalCase key %q: %s", forbidden, encoded)
		}
	}
}

// ADR-0453 OBL-0453-2: Go Patch[T] encodes closed keep/clear/set wire payloads.
func TestPatchEncoding(t *testing.T) {
	var zero Patch[int32]
	if zero.Op() != "keep" {
		t.Fatalf("zero Patch op = %q, want keep", zero.Op())
	}
	if _, ok := zero.Value(); ok {
		t.Fatalf("zero Patch reported a value")
	}
	for _, tc := range []struct {
		name  string
		patch Patch[int32]
		op    string
		hasV  bool
		val   string
	}{
		{name: "zero", patch: zero, op: "keep", hasV: false},
		{name: "keep", patch: PatchKeep[int32](), op: "keep", hasV: false},
		{name: "clear", patch: PatchClear[int32](), op: "clear", hasV: false},
		{name: "set", patch: PatchSet[int32](20909), op: "set", hasV: true, val: "20909"},
	} {
		encoded := EncodePatch(tc.patch, Date)
		fields, err := RecordFields(encoded)
		if err != nil {
			t.Fatalf("%s: expected record value: %v", tc.name, err)
		}
		if fields["op"].Type != "string" || fields["op"].Value != tc.op {
			t.Fatalf("%s: op = %#v, want %q", tc.name, fields["op"], tc.op)
		}
		value, hasValue := fields["value"]
		if hasValue != tc.hasV {
			t.Fatalf("%s: hasValue = %v, want %v", tc.name, hasValue, tc.hasV)
		}
		if tc.hasV && (value.Type != "date" || value.Value != tc.val) {
			t.Fatalf("%s: value = %#v, want date %q", tc.name, value, tc.val)
		}
	}

	// ADR-0455 OBL-0455-2: JSON round-trip and fail-closed validation for Patch[T].
	for _, tc := range []struct {
		name     string
		patch    Patch[int32]
		wantJSON string
		wantOp   string
		wantVal  int32
		wantHasV bool
	}{
		{name: "zero", patch: zero, wantJSON: `{"op":"keep"}`, wantOp: "keep"},
		{name: "keep", patch: PatchKeep[int32](), wantJSON: `{"op":"keep"}`, wantOp: "keep"},
		{name: "clear", patch: PatchClear[int32](), wantJSON: `{"op":"clear"}`, wantOp: "clear"},
		{name: "set", patch: PatchSet[int32](20909), wantJSON: `{"op":"set","value":20909}`, wantOp: "set", wantVal: 20909, wantHasV: true},
	} {
		encodedJSON, err := json.Marshal(tc.patch)
		if err != nil {
			t.Fatalf("%s: MarshalJSON failed: %v", tc.name, err)
		}
		if string(encodedJSON) != tc.wantJSON {
			t.Fatalf("%s: MarshalJSON = %s, want %s", tc.name, string(encodedJSON), tc.wantJSON)
		}
		var decoded Patch[int32]
		if err := json.Unmarshal(encodedJSON, &decoded); err != nil {
			t.Fatalf("%s: UnmarshalJSON failed: %v", tc.name, err)
		}
		if decoded.Op() != tc.wantOp {
			t.Fatalf("%s: decoded op = %q, want %q", tc.name, decoded.Op(), tc.wantOp)
		}
		gotVal, gotHasV := decoded.Value()
		if gotHasV != tc.wantHasV || gotVal != tc.wantVal {
			t.Fatalf("%s: decoded value = (%d, %v), want (%d, %v)", tc.name, gotVal, gotHasV, tc.wantVal, tc.wantHasV)
		}
	}

	for _, bad := range []string{
		`null`,
		`"keep"`,
		`{}`,
		`{"op":"keep","value":1}`,
		`{"op":"clear","value":null}`,
		`{"op":"set"}`,
		`{"op":"set","value":null}`,
		`{"op":"set","value":1,"extra":true}`,
		`{"op":"bogus"}`,
		`{"op":"set","value":"not-an-int"}`,
	} {
		var decoded Patch[int32]
		if err := json.Unmarshal([]byte(bad), &decoded); err == nil {
			t.Fatalf("expected UnmarshalJSON to reject %s, got %#v", bad, decoded)
		}
	}
}
