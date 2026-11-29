// req: END-016

// Command selftest writes a scripted history with the Go recorder: a failed
// append, an acknowledged append, and an available read of it.
package main

import (
	"fmt"
	"os"

	"riffdb.dev/endurance-history/history"
)

const lang = "go"

// operation stands in for a client call lasting at least 1 us.
func operation() uint64 {
	invoke := history.MonotonicNs()
	for history.MonotonicNs() < invoke+1000 {
		// The sample must be inside the latency histogram's range.
	}
	return invoke
}

func write(op, element, result string, extra history.Record) func(uint64) history.Record {
	invoke := operation()
	return func(returnNs uint64) history.Record {
		record := history.Record{
			"kind": "write", "op": op, "attempt": 0, "invoke_ns": invoke,
			"return_ns": returnNs, "node": "primary",
			"database": "selftest-" + lang, "key": lang + "-k",
			"element": element, "idempotency_key": lang + "-" + op,
			"input_digest": history.Digest([]byte(element)), "result": result,
			"error": nil, "commit_sequence": nil, "incarnation": nil,
			"contract_version": nil, "replayed": false,
			"outcome_digest": nil, "position": nil,
		}
		for k, v := range extra {
			record[k] = v
		}
		return record
	}
}

func run(path string) error {
	recorder, err := history.Create(path, lang+"-selftest", lang)
	if err != nil {
		return err
	}
	if err := recorder.Finish(write(lang+"-w1", lang+"-e1", "failed",
		history.Record{"error": "RDB-COMMAND-0102"})); err != nil {
		return err
	}
	if err := recorder.Finish(write(lang+"-w2", lang+"-e2", "ok", history.Record{
		"commit_sequence": 1, "incarnation": 1, "contract_version": 1,
		"outcome_digest": history.Digest([]byte(lang + "-outcome")), "position": 1,
	})); err != nil {
		return err
	}
	invoke := operation()
	if err := recorder.Finish(func(returnNs uint64) history.Record {
		return history.Record{
			"kind": "read", "op": lang + "-r1", "attempt": 0, "invoke_ns": invoke,
			"return_ns": returnNs, "node": "follower",
			"database": "selftest-" + lang, "key": lang + "-k",
			"policy": "available", "token_sequence": nil, "result": "ok",
			"error": nil, "snapshot": 1, "contract_version": 1, "length": 1,
			"window": 256,
			"tail":   []map[string]any{{"position": 1, "element": lang + "-e2"}},
		}
	}); err != nil {
		return err
	}
	return recorder.Close()
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: selftest <history file>")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
