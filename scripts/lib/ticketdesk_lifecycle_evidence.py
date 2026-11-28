# req: END-007, END-008, END-010
"""Read a daemon evidence line in either operational log format (ADR-0407).

Storage evidence reaches daemon stderr through the server's typed diagnostic
registry. Text mode writes the versioned line itself; `riffdb.log/v1` JSON
mode writes one record whose `attributes.evidence` carries the same line.
Collectors normalize a JSON record to that line and parse it unchanged.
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
