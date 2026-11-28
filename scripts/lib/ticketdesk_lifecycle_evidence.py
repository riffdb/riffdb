# req: END-007, END-008, END-010
"""Read a daemon evidence line in either operational log format (ADR-0407).

Storage evidence reaches daemon stderr through the server's typed diagnostic
registry. Text mode writes the versioned line itself; `riffdb.log/v1` JSON
mode writes one record whose `attributes.evidence` carries the same line.
Collectors normalize a JSON record to that line and parse it unchanged.
A full outlet drops samples and reports the loss with its own versioned line;
every collector refuses a run that reports one.
"""
import json

EVIDENCE_EVENT_CODE = "RDB-LOG-0900"
MAX_EVIDENCE_LINE_BYTES = 16384


def evidence_line(encoded):
    """Return the versioned evidence line of a JSON evidence record, ending in
    a newline exactly when the record did; any other input is returned as is.
    """
    if type(encoded) is not bytes or not encoded.startswith(b"{"):
        return encoded
    try:
        record = json.loads(encoded)
    except ValueError:
        return encoded
    if not (type(record) is dict and record.get("schema") == "riffdb.log/v1"
            and record.get("event_code") == EVIDENCE_EVENT_CODE
            and type(record.get("attributes")) is dict):
        return encoded
    line = record["attributes"].get("evidence")
    if type(line) is not str or "\n" in line or "\r" in line:
        return encoded
    try:
        line = line.encode("ascii")
    except UnicodeEncodeError:
        return encoded
    if len(line) > MAX_EVIDENCE_LINE_BYTES:
        return encoded
    return line + b"\n" if encoded.endswith(b"\n") else line


DROPPED_FAMILY = b"riffdb-storage-evidence-dropped-"
EVIDENCE_LEVELS = frozenset({"info", "debug", "trace"})


def is_dropped_line(encoded):
    """True when the daemon reports storage evidence lost by its bounded outlet.

    Any version of the dropped family counts, in text or JSON log format. A
    collector that sees one cannot claim complete evidence and must refuse.
    """
    line = evidence_line(encoded)
    return type(line) is bytes and line.startswith(DROPPED_FAMILY)


def evidence_environment(environment, components=None, *, provider_text=False):
    """Return a daemon environment that emits INFO storage evidence on stderr.

    Evidence lines are INFO records of the server component. The environment
    overrides the ambient level, stderr and component selections, and any
    `[logging]` document, so none of them can silently suppress evidence.
    A launch whose stderr is read for `[riffdbd-diag]` provider samples also
    forces text format: that protocol has no JSON form a collector accepts.
    """
    selected = "server=info" if components is None else components
    if type(selected) is not str or len(selected) > 1024:
        raise ValueError("evidence_log_level")
    levels = {}
    for entry in selected.split(","):
        name, separator, level = entry.partition("=")
        if not separator or name in levels:
            raise ValueError("evidence_log_level")
        levels[name] = level
    if levels.get("server") not in EVIDENCE_LEVELS:
        raise ValueError("evidence_log_level")
    result = dict(environment)
    result.update(RIFFDB_LOG_LEVEL="info", RIFFDB_LOG_STDERR="true",
                  RIFFDB_LOG_COMPONENTS=selected)
    if provider_text:
        result["RIFFDB_LOG_FORMAT"] = "text"
    return result
