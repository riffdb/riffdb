// req: END-016

// Package history is the Go worker's client history recorder.
//
// It writes the history format riffdb.multi-node-endurance-history/v1 that
// the Rust oracle in riffdb_testkit_server::history checks. Every language
// recorder reads CLOCK_MONOTONIC, so intervals from different workers on one
// load machine compare directly. The return time is read under the lock that
// orders the file.
package history

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
	_ "unsafe" // for go:linkname to the runtime's monotonic clock
)

// Schema and Clock name the format and the shared clock.
const (
	Schema       = "riffdb.multi-node-endurance-history/v1"
	Clock        = "linux-clock-monotonic-ns"
	maxLineBytes = 1 << 20
)

//go:linkname nanotime runtime.nanotime
func nanotime() int64

// MonotonicNs returns nanoseconds of CLOCK_MONOTONIC; on Linux the runtime's
// nanotime reads exactly that clock through the vDSO.
func MonotonicNs() uint64 { return uint64(nanotime()) }

// ClockAnchor reads the shared monotonic clock and the wall clock together:
// the wall reading paired with the midpoint of two monotonic readings around
// it.
func ClockAnchor() map[string]uint64 {
	before := MonotonicNs()
	unix := uint64(time.Now().UnixNano())
	after := MonotonicNs()
	return map[string]uint64{"monotonic_ns": before + (after-before)/2, "unix_ns": unix}
}

// Digest returns the lowercase hex SHA-256 of data.
func Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Record is one history line; it must carry "kind".
type Record map[string]any

var orderFields = map[string]string{
	"write": "return_ns", "read": "return_ns", "probe": "return_ns",
	"fault": "injected_ns", "recovered": "recovered_ns",
	"checkpoint": "reached_ns", "effect": "at_ns", "consumer_position": "at_ns",
	"saga": "at_ns", "replication_refusal": "at_ns", "projection_status": "at_ns",
	"fence": "observed_ns", "promotion": "observed_ns", "migration": "prepared_ns",
	"lookup": "return_ns", "step": "ended_ns",
}

// Recorder appends one worker's records to a new history file.
type Recorder struct {
	mu        sync.Mutex
	file      *os.File
	out       *bufio.Writer
	lastOrder uint64
}

// Create makes a new history file (it must not exist) and writes its header.
func Create(path, worker, language string) (*Recorder, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	r := &Recorder{file: file, out: bufio.NewWriter(file)}
	header := Record{"kind": "header", "schema": Schema, "worker": worker, "language": language, "clock": Clock, "anchor": ClockAnchor()}
	if err := r.line(header); err != nil {
		file.Close()
		return nil, err
	}
	return r, nil
}

// Finish records an operation that has just returned; build receives the
// return time.
func (r *Recorder) Finish(build func(returnNs uint64) Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	returned := max(MonotonicNs(), r.lastOrder)
	return r.append(build(returned))
}

// Record records a record whose times the caller already took.
func (r *Recorder) Record(record Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.append(record)
}

// Flush writes buffered records to the file and the device.
func (r *Recorder) Flush() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.out.Flush(); err != nil {
		return err
	}
	return r.file.Sync()
}

// Close flushes and closes the file.
func (r *Recorder) Close() error {
	if err := r.Flush(); err != nil {
		return err
	}
	return r.file.Close()
}

func (r *Recorder) append(record Record) error {
	kind, _ := record["kind"].(string)
	if kind == "" || kind == "header" {
		return errors.New("a record needs a kind other than header")
	}
	if field, ok := orderFields[kind]; ok {
		order, ok := record[field].(uint64)
		if !ok {
			return fmt.Errorf("%s must be a uint64 nanosecond time", field)
		}
		if order < r.lastOrder {
			return errors.New("record is out of order-time order")
		}
		r.lastOrder = order
	}
	return r.line(record)
}

func (r *Recorder) line(record Record) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if len(data)+1 > maxLineBytes {
		return errors.New("record exceeds the line bound")
	}
	if _, err := r.out.Write(append(data, '\n')); err != nil {
		return err
	}
	return nil
}
