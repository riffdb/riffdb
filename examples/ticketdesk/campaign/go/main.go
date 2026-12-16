// req: END-005, END-006, REP-004
// Go multi-node endurance campaign worker through riffdb-driverd with
// standby_endpoints and read_replica_endpoints configured (ADR-0385 decision 7).
package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	riffdb "riffdb.dev/application"
	history "riffdb.dev/endurance-history/history"
	orderdesk "riffdb.dev/examples/orderdesk/generated/go"
	desk "riffdb.dev/examples/ticketdesk/campaign/generated/go"
)

type workerConfig struct {
	Worker         string   `json:"worker"`
	Database       string   `json:"database"`
	OrdersDatabase string   `json:"orders_database"`
	DeskSocket     string   `json:"desk_socket"`
	DeskIdentity   string   `json:"desk_identity"`
	OrdersSocket   string   `json:"orders_socket"`
	OrdersIdentity string   `json:"orders_identity"`
	HistoryPath    string   `json:"history_path"`
	FrontierPath   string   `json:"frontier_path"`
	NodeSlot       string   `json:"node_slot"`
	FollowerSlot   string   `json:"follower_slot"`
	Incarnation    uint64   `json:"incarnation"`
	OrganizationID string   `json:"organization_id"`
	Keys           []string `json:"keys"`
	CommandsPerSec uint32   `json:"commands_per_sec"`
	ReadsPerSec    uint32   `json:"reads_per_sec"`
	DurationMs     uint64   `json:"duration_ms"`
	Seed           uint64   `json:"seed"`
	OrderIDBase    uint64   `json:"order_id_base"`
	Skus           uint64   `json:"skus"`
	Wallets        uint64   `json:"wallets"`
}

type languageFrontier struct {
	Worker                  string `json:"worker"`
	Language                string `json:"language"`
	CommandsOK              uint64 `json:"commands_ok"`
	ReadsOK                 uint64 `json:"reads_ok"`
	SagasOK                 uint64 `json:"sagas_ok"`
	HighestCommitSequence   uint64 `json:"highest_commit_sequence"`
	HighestSnapshotSequence uint64 `json:"highest_snapshot_sequence"`
}

type splitMix64 struct {
	state uint64
}

func (r *splitMix64) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func deterministicUUID(domain byte, hi, lo uint64) string {
	var b [16]byte
	b[0] = 0x01
	b[1] = 0x93
	b[2] = domain
	var hb, lb [8]byte
	binary.BigEndian.PutUint64(hb[:], hi)
	binary.BigEndian.PutUint64(lb[:], lo)
	b[3], b[4], b[5] = hb[3], hb[4], hb[5]
	b[6] = 0x70 | (hb[6] & 0x0f)
	b[7] = hb[7]
	b[8] = 0x80 | (lb[0] & 0x3f)
	copy(b[9:16], lb[1:8])
	h := hex.EncodeToString(b[:])
	return fmt.Sprintf("%s-%s-%s-%s-%s", h[0:8], h[8:12], h[12:16], h[16:20], h[20:32])
}

func loadIdentity(path string) (riffdb.Identity, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return riffdb.Identity{}, err
	}
	var id riffdb.Identity
	if err := json.Unmarshal(raw, &id); err != nil {
		return riffdb.Identity{}, err
	}
	return id, nil
}

func classifyError(err error) (string, string) {
	var appErr *riffdb.ApplicationError
	if errors.As(err, &appErr) {
		code := appErr.Details.Code
		if code == "" {
			code = "RDB-OUTCOME-0001"
		}
		if appErr.Details.RecoveryAction == "resolve_with_same_idempotency_key" {
			return "unknown", code
		}
		return "failed", code
	}
	return "unknown", "RDB-OUTCOME-0001"
}

func run(cfgPath string) error {
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		return err
	}
	var cfg workerConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	if len(cfg.Keys) == 0 {
		return errors.New("worker config requires at least one key")
	}
	deskIdentity, err := loadIdentity(cfg.DeskIdentity)
	if err != nil {
		return err
	}
	ordersIdentity, err := loadIdentity(cfg.OrdersIdentity)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(cfg.DurationMs+30000)*time.Millisecond)
	defer cancel()

	deskSession, err := riffdb.Connect(ctx, cfg.DeskSocket, deskIdentity)
	if err != nil {
		return fmt.Errorf("connect desk driver: %w", err)
	}
	defer deskSession.Close()

	ordersSession, err := riffdb.Connect(ctx, cfg.OrdersSocket, ordersIdentity)
	if err != nil {
		return fmt.Errorf("connect orders driver: %w", err)
	}
	defer ordersSession.Close()

	deskClient, err := desk.NewClient(deskSession, 2)
	if err != nil {
		return err
	}
	ordersClient, err := orderdesk.NewClient(ordersSession, 2)
	if err != nil {
		return err
	}

	rec, err := history.Create(cfg.HistoryPath, cfg.Worker, "go")
	if err != nil {
		return err
	}
	defer rec.Close()

	rng := &splitMix64{state: cfg.Seed}
	frontier := languageFrontier{Worker: cfg.Worker, Language: "go"}
	deadline := time.Now().Add(time.Duration(cfg.DurationMs) * time.Millisecond)

	cmdRate := cfg.CommandsPerSec
	if cmdRate == 0 {
		cmdRate = 1
	}
	readRatio := uint32(2)
	if cfg.ReadsPerSec > 0 {
		readRatio = max(uint32(1), cfg.ReadsPerSec/cmdRate)
	}
	stepInterval := time.Second / time.Duration(cmdRate)

	var opSeq uint64
	var sagaSeq uint64
	for time.Now().Before(deadline) || frontier.CommandsOK == 0 {
		stepStart := time.Now()
		opSeq++
		key := cfg.Keys[rng.next()%uint64(len(cfg.Keys))]
		elemID := deterministicUUID(0x41, cfg.Seed, opSeq)
		idemKey := fmt.Sprintf("%s-append-%d", cfg.Worker, opSeq)
		payload := fmt.Sprintf("elem:%s", elemID)
		inputDigest := history.Digest([]byte(fmt.Sprintf("%s:%s:%s:%s", cfg.OrganizationID, key, elemID, payload)))
		opID := fmt.Sprintf("%s-w-%d", cfg.Worker, opSeq)

		invokeNs := history.MonotonicNs()
		writeRes, writeErr := deskClient.AppendLogEntry(ctx, desk.AppendLogEntryInput{
			IdempotencyKey: idemKey,
			OrganizationId: cfg.OrganizationID,
			LogId:          key,
			ElementId:      elemID,
			Payload:        payload,
		})
		var lastCommit uint64
		if writeErr == nil {
			var pos *uint64
			var outDigest string
			if appended, ok := writeRes.Outcome.(desk.AppendLogEntryAppended); ok {
				p := appended.Position
				pos = &p
				outDigest = history.Digest([]byte(fmt.Sprintf("appended:%d:%d", appended.Length, appended.Position)))
			}
			if writeRes.CommitSequence != nil {
				lastCommit = *writeRes.CommitSequence
				if lastCommit > frontier.HighestCommitSequence {
					frontier.HighestCommitSequence = lastCommit
				}
			}
			frontier.CommandsOK++
			if err := rec.Finish(func(returnNs uint64) history.Record {
				return history.Record{
					"kind":             "write",
					"op":               opID,
					"attempt":          uint8(0),
					"invoke_ns":        invokeNs,
					"return_ns":        returnNs,
					"node":             cfg.NodeSlot,
					"database":         cfg.Database,
					"key":              key,
					"element":          elemID,
					"idempotency_key":  idemKey,
					"input_digest":     inputDigest,
					"result":           "ok",
					"error":            nil,
					"commit_sequence":  writeRes.CommitSequence,
					"incarnation":      cfg.Incarnation,
					"contract_version": writeRes.ContractVersion,
					"replayed":         writeRes.Replayed,
					"outcome_digest":   outDigest,
					"position":         pos,
				}
			}); err != nil {
				return err
			}
		} else {
			className, code := classifyError(writeErr)
			if err := rec.Finish(func(returnNs uint64) history.Record {
				return history.Record{
					"kind":             "write",
					"op":               opID,
					"attempt":          uint8(0),
					"invoke_ns":        invokeNs,
					"return_ns":        returnNs,
					"node":             cfg.NodeSlot,
					"database":         cfg.Database,
					"key":              key,
					"element":          elemID,
					"idempotency_key":  idemKey,
					"input_digest":     inputDigest,
					"result":           className,
					"error":            code,
					"commit_sequence":  nil,
					"incarnation":      nil,
					"contract_version": nil,
					"replayed":         false,
					"outcome_digest":   nil,
					"position":         nil,
				}
			}); err != nil {
				return err
			}
		}

		// Follow with causal and available reads through driverd (replica-routed).
		for rIdx := uint32(0); rIdx < readRatio; rIdx++ {
			readOp := fmt.Sprintf("%s-r-%d-%d", cfg.Worker, opSeq, rIdx)
			policy := "available"
			var tokenSeq *uint64
			opts := desk.QueryOptions{}
			if rIdx == 0 && lastCommit > 0 {
				policy = "causal"
				seq := lastCommit
				tokenSeq = &seq
				opts.ReadAfterCommit = &seq
			}
			window := uint32(32)
			rInvoke := history.MonotonicNs()
			readRes, readErr := deskClient.ReadAppendLog(ctx, desk.ReadAppendLogParams{
				OrganizationId: cfg.OrganizationID,
				LogId:          key,
				Window:         window,
			}, opts)
			if readErr == nil {
				var length uint64
				tail := make([]map[string]any, 0)
				if found, ok := readRes.Value.(desk.ReadAppendLogFound); ok {
					length = found.Log.Length
					type tailRow struct {
						position uint64
						element  string
					}
					rows := make([]tailRow, 0, len(found.Tail))
					for _, e := range found.Tail {
						rows = append(rows, tailRow{position: e.Position, element: e.ElementId})
					}
					sort.Slice(rows, func(i, j int) bool { return rows[i].position < rows[j].position })
					for _, e := range rows {
						tail = append(tail, map[string]any{"position": e.position, "element": e.element})
					}
				}
				if readRes.ApplicationHead > frontier.HighestSnapshotSequence {
					frontier.HighestSnapshotSequence = readRes.ApplicationHead
				}
				frontier.ReadsOK++
				if err := rec.Finish(func(returnNs uint64) history.Record {
					return history.Record{
						"kind":             "read",
						"op":               readOp,
						"attempt":          uint8(0),
						"invoke_ns":        rInvoke,
						"return_ns":        returnNs,
						"node":             cfg.FollowerSlot,
						"database":         cfg.Database,
						"key":              key,
						"policy":           policy,
						"token_sequence":   tokenSeq,
						"result":           "ok",
						"error":            nil,
						"snapshot":         readRes.ApplicationHead,
						"contract_version": readRes.Identity.ContractVersion,
						"length":           length,
						"window":           uint16(window),
						"tail":             tail,
					}
				}); err != nil {
					return err
				}
			} else {
				_, code := classifyError(readErr)
				if err := rec.Finish(func(returnNs uint64) history.Record {
					return history.Record{
						"kind":             "read",
						"op":               readOp,
						"attempt":          uint8(0),
						"invoke_ns":        rInvoke,
						"return_ns":        returnNs,
						"node":             cfg.FollowerSlot,
						"database":         cfg.Database,
						"key":              key,
						"policy":           policy,
						"token_sequence":   tokenSeq,
						"result":           "failed",
						"error":            code,
						"snapshot":         nil,
						"contract_version": nil,
						"length":           nil,
						"window":           uint16(window),
						"tail":             []any{},
					}
				}); err != nil {
					return err
				}
			}
		}

		// Periodically drive an OrderDesk PlaceOrder saga (complete + compensate).
		if opSeq%2 == 1 {
			sagaSeq++
			orderID := cfg.OrderIDBase + sagaSeq
			sagaID := deterministicUUID(0x42, cfg.Seed, orderID)
			sku := (rng.next() % max(uint64(1), cfg.Skus)) + 1
			funded := max(uint64(1), cfg.Wallets-1)
			acct := (rng.next() % funded) + 1
			rejectOrder := sagaSeq%3 == 0
			wait := 5 * time.Second
			started, sErr := ordersClient.StartPlaceOrder(ctx, orderdesk.PlaceOrderInput{
				IdempotencyKey: fmt.Sprintf("%s-saga-%d", cfg.Worker, orderID),
				SagaId:         sagaID,
				OrganizationId: cfg.OrganizationID,
				OrderId:        orderID,
				Sku:            sku,
				AccountId:      acct,
				Quantity:       1,
				Amount:         10,
				RejectOrder:    rejectOrder,
			}, &wait)
			if sErr != nil {
				return fmt.Errorf("go start place_order: %w", sErr)
			}
			view := &started.Instance
			if view.Status != "completed" && view.Status != "compensated" && view.Status != "aborted_clean" {
				awaited, aErr := ordersClient.AwaitPlaceOrder(ctx, sagaID, wait)
				if aErr != nil || awaited == nil {
					return fmt.Errorf("go await place_order %s: %w", sagaID, aErr)
				}
				view = awaited
			}
			state := view.Status
			if state == "aborted_clean" {
				state = "no_effect"
			}
			frontier.SagasOK++
			if err := rec.Finish(func(atNs uint64) history.Record {
				return history.Record{
					"kind":                "saga",
					"database":            cfg.OrdersDatabase,
					"saga_id":             sagaID,
					"state":               state,
					"uncompensated_steps": nil,
					"at_ns":               atNs,
				}
			}); err != nil {
				return err
			}
		}

		if elapsed := time.Since(stepStart); elapsed < stepInterval && time.Now().Before(deadline) {
			time.Sleep(stepInterval - elapsed)
		}
	}

	if err := rec.Flush(); err != nil {
		return err
	}
	encoded, err := json.Marshal(frontier)
	if err != nil {
		return err
	}
	return os.WriteFile(cfg.FrontierPath, encoded, 0o600)
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: campaign-go-worker <config.json>")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintf(os.Stderr, "campaign-go-worker: %v\n", err)
		os.Exit(1)
	}
}
