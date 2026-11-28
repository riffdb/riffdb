# req: END-007, END-008, END-010
"""Collectors read each storage evidence line in text and JSON log modes (ADR-0407)."""
import json
import sys
from pathlib import Path
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from lib.ticketdesk_lifecycle_evidence import evidence_line
from lib.ticketdesk_lifecycle_inventory import parse_retirement
from lib.ticketdesk_lifecycle_logical_bytes import parse_sample as parse_logical
from lib.ticketdesk_lifecycle_physical_bytes import parse_sample as parse_physical
from lib.ticketdesk_lifecycle_source_bytes import parse_native_sample as parse_source


def as_json(text_line, event_code='RDB-LOG-0900'):
    """The riffdb.log/v1 record the daemon writes for this evidence line."""
    record = {
        'schema': 'riffdb.log/v1', 'timestamp': '2026-11-28T00:00:00.000000Z',
        'severity': 'INFO', 'event_code': event_code, 'component': 'server',
        'message': 'bounded process evidence', 'version': '0.2.5',
        'instance_id': 'test-instance',
        'attributes': {'evidence': text_line.rstrip(b'\n').decode('ascii')},
    }
    return json.dumps(record, separators=(',', ':')).encode() + b'\n'


PHYSICAL = (b'riffdb-retention-physical-bytes-v1\troot=10\tincarnation=7\twatermark=50'
            b'\tminimum_resume=100\tactive_generation=4\tsealed_extents=3'
            b'\teligible_allocated_bytes=512\tprotected_allocated_bytes=1024'
            b'\treference_protected_allocated_bytes=1024\treader_protected_allocated_bytes=0'
            b'\treader_held=0\tcapture_age_us=200000\tpages=4\tdiagnostic_pin_excluded=1\n')
RETIRED = b'riffdb-retention-extent-retired-v1\troot=2\tgeneration=7\tdeleted=1\trecycled=0\n'


class JsonModeEvidence(unittest.TestCase):
    def test_a_json_evidence_record_parses_exactly_as_its_text_line(self):
        self.assertEqual(evidence_line(as_json(PHYSICAL)), PHYSICAL)
        self.assertEqual(parse_physical(as_json(PHYSICAL)), parse_physical(PHYSICAL))
        self.assertEqual(parse_retirement(as_json(RETIRED)), parse_retirement(RETIRED))

    def test_other_records_and_malformed_json_are_not_evidence(self):
        for encoded in (as_json(PHYSICAL, event_code='RDB-LOG-0200'), b'{"schema":\n',
                        b'{"schema":"riffdb.log/v1","event_code":"RDB-LOG-0900","attributes":{}}\n',
                        b'{"schema":"riffdb.log/v1","event_code":"RDB-LOG-0900",'
                        b'"attributes":{"evidence":"a\\nb"}}\n'):
            with self.subTest(encoded=encoded[:40]):
                self.assertIsNone(parse_physical(encoded))
                self.assertIsNone(parse_logical(encoded))
                self.assertIsNone(parse_source(encoded))
                self.assertIsNone(parse_retirement(encoded))

    def test_text_lines_are_unchanged(self):
        self.assertIs(evidence_line(PHYSICAL), PHYSICAL)
        self.assertEqual(evidence_line(b'unrelated diagnostic\n'), b'unrelated diagnostic\n')


if __name__ == '__main__':
    unittest.main()
