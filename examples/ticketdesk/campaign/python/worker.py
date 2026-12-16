# req: END-005, END-006, REP-004
"""Python multi-node endurance campaign worker through riffdb-driverd with
standby_endpoints and read_replica_endpoints configured (ADR-0385 decision 7).
"""
from __future__ import annotations

import asyncio
from datetime import timedelta
import importlib.util
import json
from pathlib import Path
import struct
import sys
import time
from uuid import UUID

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "tests/endurance_history/recorders/python"))
import riffdb_history  # type: ignore[import-not-found]

from riffdb_application import (  # type: ignore[import-not-found]
    AsyncApplicationTransport,
    AttemptBudget,
    CallMetadata,
    DatabaseAlias,
    QueryOptions,
    RiffDbApplicationError,
)


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load generated client from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


desk_mod = _load_module(
    "campaign_desk_client",
    REPO_ROOT / "examples/ticketdesk/campaign/generated/python/client.py",
)
orders_mod = _load_module(
    "campaign_orderdesk_client",
    REPO_ROOT / "examples/orderdesk/generated/python/client.py",
)


class SplitMix64:
    def __init__(self, seed: int) -> None:
        self._state = seed & 0xFFFF_FFFF_FFFF_FFFF

    def next_u64(self) -> int:
        self._state = (self._state + 0x9E3779B97F4A7C15) & 0xFFFF_FFFF_FFFF_FFFF
        z = self._state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFF_FFFF_FFFF_FFFF
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & 0xFFFF_FFFF_FFFF_FFFF
        return (z ^ (z >> 31)) & 0xFFFF_FFFF_FFFF_FFFF


def deterministic_uuid(domain: int, hi: int, lo: int) -> UUID:
    hi_b = struct.pack(">Q", hi & 0xFFFF_FFFF_FFFF_FFFF)
    lo_b = struct.pack(">Q", lo & 0xFFFF_FFFF_FFFF_FFFF)
    raw = bytearray(16)
    raw[0] = 0x01
    raw[1] = 0x93
    raw[2] = domain & 0xFF
    raw[3:6] = hi_b[3:6]
    raw[6] = 0x70 | (hi_b[6] & 0x0F)
    raw[7] = hi_b[7]
    raw[8] = 0x80 | (lo_b[0] & 0x3F)
    raw[9:16] = lo_b[1:8]
    return UUID(bytes=bytes(raw))


def classify_error(error: Exception) -> tuple[str, str]:
    if isinstance(error, RiffDbApplicationError):
        code = getattr(error, "code", None) or "RDB-OUTCOME-0001"
        recovery = getattr(error, "recovery_action", None)
        if recovery == "resolve_with_same_idempotency_key":
            return "unknown", str(code)
        return "failed", str(code)
    return "unknown", "RDB-OUTCOME-0001"


async def run(cfg_path: Path) -> None:
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    desk_meta = CallMetadata().with_database(DatabaseAlias(cfg["database"]))
    orders_meta = CallMetadata().with_database(DatabaseAlias(cfg["orders_database"]))
    desk_transport = await AsyncApplicationTransport.connect_driver_socket(
        cfg["desk_socket"],
        desk_meta,
        role="TicketDeskCampaignApplication",
    )
    orders_transport = await AsyncApplicationTransport.connect_driver_socket(
        cfg["orders_socket"],
        orders_meta,
        role="OrderDeskApplication",
    )
    recorder = riffdb_history.Recorder(cfg["history_path"], cfg["worker"], language="python")

    try:
        desk_client = desk_mod.AsyncTicketDeskCampaignClient(desk_transport, AttemptBudget(2))
        orders_client = orders_mod.AsyncOrderDeskClient(orders_transport, AttemptBudget(2))

        org_uuid = UUID(cfg["organization_id"])
        keys = [UUID(k) for k in cfg["keys"]]
        rng = SplitMix64(int(cfg["seed"]))

        commands_ok = 0
        reads_ok = 0
        sagas_ok = 0
        highest_commit = 0
        highest_snapshot = 0

        cmd_rate = max(1, int(cfg["commands_per_sec"]))
        read_ratio = max(1, int(cfg["reads_per_sec"]) // cmd_rate)
        step_sec = 1.0 / cmd_rate
        deadline = time.monotonic() + (int(cfg["duration_ms"]) / 1000.0)
        op_seq = 0
        saga_seq = 0

        while time.monotonic() < deadline or commands_ok == 0:
            step_start = time.monotonic()
            op_seq += 1
            key_uuid = keys[rng.next_u64() % len(keys)]
            key_str = str(key_uuid)
            elem_uuid = deterministic_uuid(0x61, int(cfg["seed"]), op_seq)
            elem_str = str(elem_uuid)
            idem_key = f'{cfg["worker"]}-append-{op_seq}'
            payload = f"elem:{elem_str}"
            input_digest = riffdb_history.digest(
                f'{cfg["organization_id"]}:{key_str}:{elem_str}:{payload}'
            )
            op_id = f'{cfg["worker"]}-w-{op_seq}'

            last_commit: int | None = None
            invoke_ns = riffdb_history.monotonic_ns()
            try:
                res = await desk_client.append_log_entry(
                    desk_mod.AppendLogEntryInput(
                        idempotency_key=idem_key,
                        organization_id=org_uuid,
                        log_id=key_uuid,
                        element_id=elem_uuid,
                        payload=payload,
                    )
                )
                position: int | None = None
                outcome_digest: str | None = None
                if isinstance(res.outcome, desk_mod.AppendLogEntryAppended):
                    position = int(res.outcome.position)
                    outcome_digest = riffdb_history.digest(
                        f"appended:{int(res.outcome.length)}:{position}"
                    )
                if res.commit_sequence is not None:
                    last_commit = int(res.commit_sequence)
                    highest_commit = max(highest_commit, last_commit)
                commands_ok += 1
                recorder.finish(
                    lambda return_ns: {
                        "kind": "write",
                        "op": op_id,
                        "attempt": 0,
                        "invoke_ns": invoke_ns,
                        "return_ns": return_ns,
                        "node": cfg["node_slot"],
                        "database": cfg["database"],
                        "key": key_str,
                        "element": elem_str,
                        "idempotency_key": idem_key,
                        "input_digest": input_digest,
                        "result": "ok",
                        "error": None,
                        "commit_sequence": last_commit,
                        "incarnation": int(cfg["incarnation"]),
                        "contract_version": int(res.contract_version),
                        "replayed": bool(res.replayed),
                        "outcome_digest": outcome_digest,
                        "position": position,
                    }
                )
            except Exception as err:
                result_class, code = classify_error(err)
                recorder.finish(
                    lambda return_ns: {
                        "kind": "write",
                        "op": op_id,
                        "attempt": 0,
                        "invoke_ns": invoke_ns,
                        "return_ns": return_ns,
                        "node": cfg["node_slot"],
                        "database": cfg["database"],
                        "key": key_str,
                        "element": elem_str,
                        "idempotency_key": idem_key,
                        "input_digest": input_digest,
                        "result": result_class,
                        "error": code,
                        "commit_sequence": None,
                        "incarnation": None,
                        "contract_version": None,
                        "replayed": False,
                        "outcome_digest": None,
                        "position": None,
                    }
                )

            for r_idx in range(read_ratio):
                read_op = f'{cfg["worker"]}-r-{op_seq}-{r_idx}'
                is_causal = r_idx == 0 and last_commit is not None
                policy = "causal" if is_causal else "available"
                token_seq = last_commit if is_causal else None
                opts = QueryOptions(read_after_commit=last_commit) if is_causal else QueryOptions()
                window = 32
                r_invoke = riffdb_history.monotonic_ns()
                try:
                    read_res = await desk_client.read_append_log(
                        desk_mod.ReadAppendLogParams(
                            organization_id=org_uuid,
                            log_id=key_uuid,
                            window=window,
                        ),
                        opts,
                    )
                    length = 0
                    tail: list[dict[str, object]] = []
                    if isinstance(read_res.value, desk_mod.ReadAppendLogFound):
                        length = int(read_res.value.log.length)
                        entries = sorted(read_res.value.tail, key=lambda e: int(e.position))
                        tail = [
                            {"position": int(e.position), "element": str(e.element_id)}
                            for e in entries
                        ]
                    highest_snapshot = max(highest_snapshot, int(read_res.application_head))
                    reads_ok += 1
                    recorder.finish(
                        lambda return_ns: {
                            "kind": "read",
                            "op": read_op,
                            "attempt": 0,
                            "invoke_ns": r_invoke,
                            "return_ns": return_ns,
                            "node": cfg["follower_slot"],
                            "database": cfg["database"],
                            "key": key_str,
                            "policy": policy,
                            "token_sequence": token_seq,
                            "result": "ok",
                            "error": None,
                            "snapshot": int(read_res.application_head),
                            "contract_version": int(read_res.identity.contract_version),
                            "length": length,
                            "window": window,
                            "tail": tail,
                        }
                    )
                except Exception as err:
                    _, code = classify_error(err)
                    recorder.finish(
                        lambda return_ns: {
                            "kind": "read",
                            "op": read_op,
                            "attempt": 0,
                            "invoke_ns": r_invoke,
                            "return_ns": return_ns,
                            "node": cfg["follower_slot"],
                            "database": cfg["database"],
                            "key": key_str,
                            "policy": policy,
                            "token_sequence": token_seq,
                            "result": "failed",
                            "error": code,
                            "snapshot": None,
                            "contract_version": None,
                            "length": None,
                            "window": window,
                            "tail": [],
                        }
                    )

            if op_seq % 2 == 1:
                saga_seq += 1
                order_id = int(cfg["order_id_base"]) + saga_seq
                saga_uuid = deterministic_uuid(0x62, int(cfg["seed"]), order_id)
                sku = (rng.next_u64() % max(1, int(cfg["skus"]))) + 1
                funded = max(1, int(cfg["wallets"]) - 1)
                account_id = (rng.next_u64() % funded) + 1
                reject_order = (saga_seq % 3) == 0
                started = await orders_client.start_place_order(
                    orders_mod.PlaceOrderInput(
                        idempotency_key=f'{cfg["worker"]}-saga-{order_id}',
                        saga_id=saga_uuid,
                        organization_id=org_uuid,
                        order_id=order_id,
                        sku=sku,
                        account_id=account_id,
                        quantity=1,
                        amount=10,
                        reject_order=reject_order,
                    ),
                    wait=timedelta(seconds=5),
                )
                view = started.instance
                if view.status not in ("completed", "compensated", "aborted_clean"):
                    awaited = await orders_client.await_place_order(
                        str(saga_uuid), timedelta(seconds=5)
                    )
                    if awaited is None:
                        raise RuntimeError(f"python await_place_order returned None for {saga_uuid}")
                    view = awaited
                state = "no_effect" if view.status == "aborted_clean" else view.status
                sagas_ok += 1
                recorder.finish(
                    lambda at_ns: {
                        "kind": "saga",
                        "database": cfg["orders_database"],
                        "saga_id": str(saga_uuid),
                        "state": state,
                        "uncompensated_steps": None,
                        "at_ns": at_ns,
                    }
                )

            elapsed = time.monotonic() - step_start
            if elapsed < step_sec and time.monotonic() < deadline:
                await asyncio.sleep(step_sec - elapsed)

        recorder.flush()
        Path(cfg["frontier_path"]).write_text(
            json.dumps(
                {
                    "worker": cfg["worker"],
                    "language": "python",
                    "commands_ok": commands_ok,
                    "reads_ok": reads_ok,
                    "sagas_ok": sagas_ok,
                    "highest_commit_sequence": highest_commit,
                    "highest_snapshot_sequence": highest_snapshot,
                }
            ),
            encoding="utf-8",
        )
    finally:
        recorder.close()
        await desk_transport.close()
        await orders_transport.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: worker.py <config.json>", file=sys.stderr)
        sys.exit(2)
    asyncio.run(run(Path(sys.argv[1])))
