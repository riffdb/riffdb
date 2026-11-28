# req: END-003, END-007, END-008, END-010
"""Bind native counter epochs to exact retired and replacement process owners.

One campaign clock, coverage array and output bound survives every replacement.
This component supplies no fault execution or complete resource qualification.
"""
from contextlib import ExitStack
from functools import wraps
import json
import os
from pathlib import Path
import stat

from .ticketdesk_lifecycle_evidence import evidence_line, is_dropped_line
from .ticketdesk_lifecycle_campaign_process_roster import CampaignProcessRoster, MAX_INCARNATIONS
from .ticketdesk_lifecycle_native_observer import (
    NativeObserverProcess, NativeSamples, MAX_SAMPLES, FIELDS as NATIVE_FIELDS,
)
from .ticketdesk_lifecycle_provider_budget import (
    ProviderSamples, parse_sample as provider_sample, PREFIX as PROVIDER_PREFIX,
)
from .ticketdesk_lifecycle_source_bytes import SourceBytesSamples, parse_sample_v2, PREFIX_V2, FAMILY as SOURCE_FAMILY
from .ticketdesk_lifecycle_logical_bytes import LogicalBytesSamples, parse_sample as logical_sample, FAMILY as LOGICAL_FAMILY
from .ticketdesk_lifecycle_physical_bytes import PhysicalBytesSamples, parse_sample as physical_sample, FAMILY as PHYSICAL_FAMILY

MAX_U64 = 2**64 - 1
GAPS = dict(provider=255000000000, source=275000000000,
            logical=275000000000, physical=275000000000)
PARSERS = dict(provider=provider_sample, source=parse_sample_v2,
               logical=logical_sample, physical=physical_sample)
CURSORS = dict(source=("resume",), logical=("watermark", "head"),
               physical=("watermark", "minimum_resume", "active_generation"))
KINDS = frozenset({"additive_deploy", "graceful_restart", "process_kill", "backup_restore"})
LOG_FAMILIES = dict(provider=PROVIDER_PREFIX, source=SOURCE_FAMILY,
                    logical=LOGICAL_FAMILY, physical=PHYSICAL_FAMILY)
MAX_LOG_BYTES = 16 * 1024**2


class EpochError(ValueError):
    """Closed refusal without child output, process identities or local paths."""


def require(condition, code):
    if not condition:
        raise EpochError(code)


def fenced(function):
    @wraps(function)
    def checked(self, *args, **kwargs):
        require(not self.failed, "campaign_epoch_failed")
        try:
            return function(self, *args, **kwargs)
        except OSError as error:
            self.failed = True
            raise EpochError("campaign_epoch_io") from error
        except BaseException:
            self.failed = True
            raise
    return checked


class CampaignNativeEpochs:
    complete_campaign_checks_proved = False

    def __init__(self, root, roster, duration, identity):
        require(isinstance(roster, CampaignProcessRoster), "campaign_epoch_roster")
        require(type(duration) is int and duration % 300 == 0
                and 73 <= duration // 300 <= 288, "campaign_epoch_duration")
        self.roster = roster
        self.root = Path(root)
        self.duration_ns = duration * 10**9
        self.version = self.incarnation = 1
        self.native = NativeSamples(identity)
        self.samples = dict(provider=ProviderSamples(root, duration),
            source=SourceBytesSamples(root, duration, lambda: self.incarnation),
            logical=LogicalBytesSamples(root, duration, lambda: self.incarnation),
            physical=PhysicalBytesSamples(root, duration, lambda: self.incarnation))
        self.native_count = self.native_transport_attempts = 0
        self.native_last = self.native_last_ns = None
        self.last_ns = None
        self.failed = self.complete = False
        self.stack = self.output = self.native_output = None
        self.epoch = 0
        self.floors = {}
        self.server = roster.children["server"]
        self.sampler = roster.children["native_sampler"]
        self.workers = {role: roster.children[role] for role in ("load", "observer")}
        self.owner_counts = {role: roster.roles[role]["incarnations"]
                             for role in ("server", "native_sampler")}
        self.started_counts = {name: 0 for name in self.samples}
        self.started_native = 0
        self.log_enabled = False
        self.log_source = self.log_path = self.log_owner = None
        self.log_identity = self.log_epoch = self.log_retired_kind = None
        self.log_identities = set()
        self.log_completed_bytes = self.log_observed_size = 0

    def _clock(self, elapsed_ns):
        require(type(elapsed_ns) is int and 0 <= elapsed_ns <= MAX_U64
                and (self.last_ns is None or elapsed_ns >= self.last_ns)
                and not self.complete, "campaign_epoch_clock")
        self.last_ns = elapsed_ns

    def _owners_current(self, *, check_log=True):
        self.roster._check()
        require(self.roster.children.get("server") is self.server
                and self.roster.children.get("native_sampler") is self.sampler
                and all(self.roster.children.get(role) is child for role, child in self.workers.items())
                and all(child.poll() is None for child in
                        (self.server, self.sampler, *self.workers.values())),
                "campaign_epoch_owner")
        if check_log and self.log_enabled:
            require(self.log_source is not None and self.log_owner is self.server,
                    "campaign_epoch_log")

    def _write(self, stream, record):
        require(stream is not None, "campaign_epoch_output")
        encoded = json.dumps(record, sort_keys=True).encode() + b"\n"
        require(len(encoded) <= 4096, "campaign_epoch_bound")
        stream.write(encoded)
        stream.flush()

    def _record(self, kind, elapsed_ns):
        self._write(self.output, dict(schema="riffdb.ticketdesk-lifecycle-native-epoch/v1",
            epoch=self.epoch, kind=kind, elapsed_ns=elapsed_ns,
            server_incarnation=self.owner_counts["server"],
            sampler_incarnation=self.owner_counts["native_sampler"],
            contract_version=self.version, history_incarnation=self.incarnation,
            samples={name: sample.count for name, sample in self.samples.items()},
            native_samples=self.native_count, native_transport_attempts=self.native_transport_attempts,
            provider_peak_charged_bytes=self.samples["provider"].peak,
            qualifies_complete_resource_model=False))

    @fenced
    def __enter__(self):
        require(self.stack is None, "campaign_epoch_output")
        self.stack = ExitStack()
        try:
            for sample in self.samples.values(): self.stack.enter_context(sample)
            for name, attribute in (("native-observation-epochs.jsonl", "output"),
                                    ("campaign-native-observations.jsonl", "native_output")):
                descriptor = os.open(self.root / name,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
                setattr(self, attribute, self.stack.enter_context(os.fdopen(descriptor, "wb")))
            self.roster.sample(0)
            self._owners_current()
            self._record("initial", 0)
            return self
        except BaseException:
            self.stack.close()
            raise

    def _retired(self, role, child, code):
        require(child is not self.roster.children.get(role) and child.poll() == code,
                "campaign_epoch_exit")
        value, _ = self.roster._proof(role, child)
        require(value.get("exit_observed") is True and value.get("exit_code") == code,
                "campaign_epoch_exit")

    @fenced
    def transition(self, kind, elapsed_ns, *, version, incarnation, identity):
        self._clock(elapsed_ns)
        require(type(kind) is str and kind in KINDS and elapsed_ns < self.duration_ns,
                "campaign_epoch_kind")
        require(self.output is not None and self.epoch + 1 < MAX_INCARNATIONS,
                "campaign_epoch_bound")
        require(all(sample.count > self.started_counts[name] for name, sample in self.samples.items())
                and self.native_count > self.started_native, "campaign_epoch_incomplete")
        deploy, restore = kind == "additive_deploy", kind == "backup_restore"
        require(type(version) is int and version == (2 if deploy else self.version)
                and (not deploy or self.version == 1)
                and type(incarnation) is int and incarnation == self.incarnation + int(restore),
                "campaign_epoch_release")
        require(deploy or identity == self.native.identity, "campaign_epoch_identity")
        same_projection = identity == self.native.identity
        next_native = NativeSamples(identity)
        if self.log_enabled:
            require((self.log_source is not None and self.log_owner is self.server) if deploy
                    else (self.log_source is None and self.log_retired_kind == kind),
                    "campaign_epoch_log")
        # The roster's census proves the new owners' live identity, ancestry,
        # finite launch limits and the exact absence of untracked descendants.
        self.roster.sample(elapsed_ns)
        require(all(self.roster.children.get(role) is child for role, child in self.workers.items()),
                "campaign_epoch_owner")
        next_counts = {role: self.roster.roles[role]["incarnations"] for role in self.owner_counts}
        require(next_counts["native_sampler"] == self.owner_counts["native_sampler"] + 1
                and next_counts["server"] == self.owner_counts["server"] + int(not deploy),
                "campaign_epoch_owner")
        self._retired("native_sampler", self.sampler, 0)
        if deploy:
            require(self.roster.children.get("server") is self.server, "campaign_epoch_owner")
        else:
            self._retired("server", self.server, -9 if kind == "process_kill" else 0)
            # Only process-local roots/counters reset. Keep durable frontier
            # floors through ordinary restart, and the logical head on restore.
            self.floors = {name: {key: sample.last[key] for key in
                (("head",) if restore and name == "logical" else
                 (() if restore else CURSORS.get(name, ())))}
                for name, sample in self.samples.items()}
            for sample in self.samples.values(): sample.last = None
        self.version, self.incarnation = version, incarnation
        self.native = next_native
        keys = ["sampled_head", "statistics_head"]
        if not restore and same_projection:
            keys.extend(("projection_generation", "applied_through"))
        self.native_floor = {key: self.native_last[key] for key in keys}
        self.server, self.sampler = self.roster.children["server"], self.roster.children["native_sampler"]
        self.owner_counts = next_counts
        self.epoch += 1
        self.started_counts = {name: sample.count for name, sample in self.samples.items()}
        self.started_native = self.native_count
        self._record(kind, elapsed_ns)

    @fenced
    def observe(self, name, encoded, elapsed_ns):
        self._clock(elapsed_ns)
        self._owners_current()
        self._observe_component(name, encoded, elapsed_ns)

    def _observe_component(self, name, encoded, elapsed_ns):
        require(type(name) is str and name in self.samples, "campaign_epoch_component")
        if name == "source":
            require(type(encoded) is bytes and encoded.startswith(PREFIX_V2),
                    "campaign_epoch_source_version")
        value = PARSERS[name](encoded)
        if value is None or elapsed_ns >= self.duration_ns: return
        require(all(value[key] >= floor for key, floor in self.floors.get(name, {}).items()),
                "campaign_epoch_frontier")
        self.samples[name].observe(encoded, elapsed_ns)
        self.floors.pop(name, None)

    def _log_info(self, *, live):
        require(self.log_source is not None and self.log_owner is self.server,
                "campaign_epoch_log")
        info = self.log_path.lstat()
        opened = os.fstat(self.log_source.fileno())
        require(stat.S_ISREG(info.st_mode) and stat.S_ISREG(opened.st_mode)
                and (info.st_dev, info.st_ino) == self.log_identity
                == (opened.st_dev, opened.st_ino)
                and self.log_source.tell() <= info.st_size
                and self.log_observed_size <= info.st_size
                and self.log_completed_bytes + info.st_size <= MAX_LOG_BYTES,
                "campaign_epoch_log")
        if live:
            stderr = (self.roster.proc_root / str(self.server.pid) / "fd" / "2").stat()
            require(stat.S_ISREG(stderr.st_mode)
                    and (stderr.st_dev, stderr.st_ino) == self.log_identity,
                    "campaign_epoch_log")
        self.log_observed_size = info.st_size
        return info

    @fenced
    def bind_log(self, path, elapsed_ns):
        """Initial seed tail is excluded; each replacement starts at byte zero."""
        self._clock(elapsed_ns)
        self.roster.sample(elapsed_ns)
        self._owners_current(check_log=False)
        require(self.output is not None and self.log_source is None
                and elapsed_ns < self.duration_ns
                and ((not self.log_enabled and self.epoch == 0)
                     or (self.log_enabled and self.epoch > self.log_epoch
                         and self.log_owner is not self.server)), "campaign_epoch_log")
        path = Path(path)
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        source = os.fdopen(descriptor, "rb")
        try:
            info = os.fstat(source.fileno())
            identity = (info.st_dev, info.st_ino)
            require(stat.S_ISREG(info.st_mode) and identity not in self.log_identities
                    and len(self.log_identities) < MAX_INCARNATIONS, "campaign_epoch_log")
            self.log_source, self.log_path, self.log_owner = source, path, self.server
            self.log_identity, self.log_observed_size = identity, 0
            self._log_info(live=True)
            if not self.log_enabled: source.seek(0, os.SEEK_END)
            self._owners_current(check_log=False)
            self.log_identities.add(identity)
            self.log_epoch, self.log_retired_kind, self.log_enabled = self.epoch, None, True
            self._write(self.output, dict(schema="riffdb.ticketdesk-lifecycle-native-epoch/v1",
                kind="bound_log", epoch=self.epoch, elapsed_ns=elapsed_ns,
                server_incarnation=self.owner_counts["server"],
                sampler_incarnation=self.owner_counts["native_sampler"],
                excluded_initial_bytes=source.tell(), qualifies_complete_resource_model=False))
        except BaseException:
            source.close()
            self.log_source = None
            raise

    def _close_retired_log(self, kind, elapsed_ns, *, partial_bytes):
        info = self._log_info(live=False)
        require((partial_bytes == 0 or kind == "process_kill")
                and self.log_source.tell() + partial_bytes == info.st_size,
                "campaign_epoch_log")
        self._write(self.output, dict(schema="riffdb.ticketdesk-lifecycle-native-epoch/v1",
            kind="retired_log", epoch=self.epoch, elapsed_ns=elapsed_ns,
            server_incarnation=self.owner_counts["server"],
            sampler_incarnation=self.owner_counts["native_sampler"],
            bytes=info.st_size, terminal_partial_bytes=partial_bytes,
            qualifies_complete_resource_model=False))
        self.log_completed_bytes += info.st_size
        self.log_retired_kind = kind
        self.log_source.close()
        self.log_source = None

    @fenced
    def poll_log(self, elapsed_ns, *, retired_kind=None):
        """Drain only this exact owner, with no invented clocks or lost records.

        A second record of one component waits for the caller's next actual
        poll. A killed partial tail remains in the private old file and supplies
        no observation; a successor must satisfy the unchanged global gaps.
        """
        self._clock(elapsed_ns)
        retired = retired_kind is not None
        if retired:
            require(type(retired_kind) is str and retired_kind in KINDS
                    and retired_kind != "additive_deploy", "campaign_epoch_kind")
            self._retired("server", self.server, -9 if retired_kind == "process_kill" else 0)
            self._retired("native_sampler", self.sampler, 0)
            self.roster.sample(elapsed_ns)
            require(all(self.roster.children.get(role) is child for role, child in self.workers.items()),
                    "campaign_epoch_owner")
        else:
            self.roster.sample(elapsed_ns)
            self._owners_current()
        self._log_info(live=not retired)
        seen = set()
        for index in range(65):
            offset = self.log_source.tell()
            encoded = self.log_source.readline(4097)
            if not encoded:
                if retired: self._close_retired_log(retired_kind, elapsed_ns, partial_bytes=0)
                else: self._log_info(live=True)
                return True
            require(index < 64 and len(encoded) <= 4096, "campaign_epoch_log_bound")
            if not encoded.endswith(b"\n"):
                self.log_source.seek(offset)
                if retired:
                    self._close_retired_log(retired_kind, elapsed_ns, partial_bytes=len(encoded))
                    return True
                return False
            # A full storage evidence outlet lost samples; no gap clock can
            # stand in for them.
            require(not is_dropped_line(encoded), "campaign_epoch_evidence_dropped")
            # Provider samples are read as text only; a JSON-mode server's
            # provider records would otherwise pass unrecognized.
            require(not (encoded.startswith(b"{")
                         and (b'"event_code":"RDB-LOG-0200"' in encoded
                              or b'"event_code":"RDB-LOG-0201"' in encoded)),
                    "campaign_epoch_provider_json")
            # Storage evidence is the same line in either log format
            # (ADR-0407); the provider protocol is text mode only.
            line = evidence_line(encoded)
            name = next((name for name, prefix in LOG_FAMILIES.items()
                         if line.startswith(prefix)), None)
            if name in seen:
                self.log_source.seek(offset)
                return False
            if name is not None:
                self._observe_component(name, line, elapsed_ns)
                seen.add(name)

    @fenced
    def sample_native(self, owner, elapsed_ns):
        """Collect from the exact owned process; retain its original clock field."""
        self._clock(elapsed_ns)
        self._owners_current()
        require(isinstance(owner, NativeObserverProcess) and owner.process is self.sampler
                and isinstance(owner.samples, NativeSamples)
                and owner.samples.identity == self.native.identity, "campaign_epoch_owner")
        require(self.native_output is not None and elapsed_ns < self.duration_ns
                and self.native_count < MAX_SAMPLES
                and (self.native_last_ns is None or elapsed_ns > self.native_last_ns),
                "campaign_epoch_bound")
        value = owner.sample(elapsed_ns, version=self.version)
        require(type(value) is dict and value.keys() == NATIVE_FIELDS | {"elapsed_ns"}
                and type(value["elapsed_ns"]) is int and value["elapsed_ns"] == elapsed_ns,
                "campaign_epoch_clock")
        raw = dict(value)
        del raw["elapsed_ns"]
        self.observe_native(raw, elapsed_ns)
        return dict(value)

    @fenced
    def observe_native(self, value, elapsed_ns):
        self._clock(elapsed_ns)
        self._owners_current()
        require(elapsed_ns < self.duration_ns and self.native_count < MAX_SAMPLES
                and (self.native_last_ns is None or elapsed_ns > self.native_last_ns),
                "campaign_epoch_bound")
        # Validate the closed native schema before inspecting cross-owner fields.
        checked = self.native.observe(value, version=self.version)
        require(checked["history_incarnation"] == self.incarnation, "campaign_epoch_release")
        floor = getattr(self, "native_floor", {})
        keys = ("sampled_head", "statistics_head", "projection_generation", "applied_through")
        require(all(checked[key] >= floor[key] for key in keys if key in floor),
                "campaign_epoch_frontier")
        self._write(self.native_output, dict(checked, elapsed_ns=elapsed_ns))
        self.native_count += 1
        self.native_transport_attempts += checked["transport_attempts"]
        self.native_last, self.native_last_ns = checked, elapsed_ns
        self.native_floor = {}

    @fenced
    def check_gaps(self, elapsed_ns):
        through = min(elapsed_ns, self.duration_ns)
        if (self.log_enabled and self.log_source is not None
                and (self.last_ns is None or elapsed_ns > self.last_ns)):
            self.poll_log(elapsed_ns)
        else:
            self._clock(elapsed_ns)
        for name, sample in self.samples.items():
            code = "provider_budget_sample_gap" if name == "provider" else name + "_bytes_sample_gap"
            require(0 <= through - (sample.last_ns or 0) <= GAPS[name], code)

    @fenced
    def finish(self, elapsed_ns):
        self._clock(elapsed_ns)
        self._owners_current()
        require(self.native_count > self.started_native, "campaign_epoch_incomplete")
        result = {name: sample.finish(elapsed_ns) for name, sample in self.samples.items()}
        self.complete = True
        return dict(components=result, epochs=self.epoch + 1,
                    native_samples=self.native_count, native_transport_attempts=self.native_transport_attempts,
                    qualifies_complete_resource_model=False)

    def __exit__(self, kind, error, traceback):
        try:
            if self.stack is not None: self.stack.__exit__(kind, error, traceback)
        finally:
            if self.log_source is not None:
                self.log_source.close()
                self.log_source = None
            self.output = self.native_output = None
        return False
