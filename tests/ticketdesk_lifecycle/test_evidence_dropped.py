# req: END-007, END-008, END-010
"""A daemon that dropped storage evidence cannot qualify, in either log format (ADR-0407).

The bounded outlet reports lost samples with one versioned line. Every collector
that reads daemon stderr refuses it with its own closed code, and a run that
produced no storage evidence at all refuses rather than reporting zero samples.
"""
from pathlib import Path
import re
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from lib import ticketdesk_lifecycle_evidence as evidence
from lib import ticketdesk_lifecycle_inventory as inventory
from lib import ticketdesk_lifecycle_logical_bytes as logical
from lib import ticketdesk_lifecycle_physical_bytes as physical
from lib import ticketdesk_lifecycle_source_bytes as source
from lib.ticketdesk_lifecycle_campaign_extents import MeasuredExtents, MeasuredExtentError
from lib.ticketdesk_lifecycle_campaign_native_epochs import EpochError
from lib import ticketdesk_lifecycle_campaign_runtime as runtime_module
from test_json_evidence import as_json, RETIRED
from test_campaign_native_log import CampaignNativeLog

SECOND = 10**9
DROPPED = b'riffdb-storage-evidence-dropped-v1\tdropped=3\tunregistered_stores=0\n'
FORMS = (('text', DROPPED), ('json', as_json(DROPPED)))
COLLECTORS = (
    (source.SourceBytesLog, source.SourceBytesSamples, source.SourceBytesError, 'source_bytes',
     (source.parse_sample, source.parse_sample_v2, source.parse_native_sample)),
    (logical.LogicalBytesLog, logical.LogicalBytesSamples, logical.LogicalBytesError, 'logical_bytes',
     (logical.parse_sample,)),
    (physical.PhysicalBytesLog, physical.PhysicalBytesSamples, physical.PhysicalBytesError,
     'physical_bytes', (physical.parse_sample,)),
)
CENSUS = (b'riffdb-retention-extents-v1\tdeleted=1\trecycled=0\t'
          b'held_references=0\theld_readers=0\treclaim_us=3\n')
TERMINAL = b'riffdb-shutdown-release-v1\tonline_retention=cancelled\n'


class DroppedEvidence(unittest.TestCase):
    def test_the_shared_helper_recognizes_only_the_dropped_family_in_both_formats(self):
        for form, encoded in FORMS:
            with self.subTest(form=form):
                self.assertTrue(evidence.is_dropped_line(encoded))
        for encoded in (RETIRED, as_json(RETIRED), b'unrelated diagnostic\n', b'', None,
                        as_json(DROPPED, event_code='RDB-LOG-0200')):
            with self.subTest(encoded=encoded):
                self.assertFalse(evidence.is_dropped_line(encoded))

    def test_byte_parsers_refuse_a_dropped_line(self):
        for _log, _samples, error, family, parsers in COLLECTORS:
            for parser in parsers:
                for form, encoded in FORMS:
                    with self.subTest(parser=parser.__qualname__, family=family, form=form):
                        with self.assertRaisesRegex(error, '^' + family + '_evidence_dropped$'):
                            parser(encoded)

    def test_byte_log_collectors_refuse_a_dropped_line_in_daemon_stderr(self):
        for log, _samples, error, family, _parsers in COLLECTORS:
            for form, encoded in FORMS:
                with self.subTest(family=family, form=form), tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    path = root / 'server.stderr'
                    path.write_bytes(b'')
                    with log(root, 600, lambda: 1) as collector:
                        with path.open('ab') as output:
                            output.write(encoded)
                        with self.assertRaisesRegex(error, '^' + family + '_evidence_dropped$') as raised:
                            collector.poll(SECOND)
                        self.assertNotIn(directory, str(raised.exception))
                        self.assertEqual(collector.samples.count, 0)

    def test_a_finished_collection_without_any_sample_refuses_as_absent_evidence(self):
        for _log, samples, error, family, _parsers in COLLECTORS:
            with self.subTest(family=family), tempfile.TemporaryDirectory() as directory:
                with samples(directory, 600, lambda: 1) as collector:
                    with self.assertRaisesRegex(error, '^' + family + '_no_samples$'):
                        collector.finish(600 * SECOND)

    def test_extent_retirement_reader_and_shutdown_census_refuse_a_dropped_line(self):
        for form, encoded in FORMS:
            with self.subTest(form=form):
                with self.assertRaisesRegex(inventory.InventoryError, '^inventory_evidence_dropped$'):
                    inventory.parse_retirement(encoded)
            with self.subTest(form=form), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / 'server.stderr').write_bytes(RETIRED + encoded + CENSUS + TERMINAL)
                with self.assertRaisesRegex(inventory.InventoryError, '^inventory_evidence_dropped$'):
                    inventory.shutdown_diagnostics(root / 'server.stderr', with_retirements=True)
                with self.assertRaisesRegex(inventory.InventoryError, '^inventory_evidence_dropped$'):
                    inventory.InventoryMonitor(root).finish(root)

    def test_campaign_extent_reconciliation_refuses_a_dropped_line(self):
        for form, encoded in FORMS:
            with self.subTest(form=form), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                tracker = MeasuredExtents(root, duration_s=28800, incarnation=1)
                tracker.close(0)
                log = root / 'closed.stderr'
                log.write_bytes(RETIRED + encoded)
                with self.assertRaisesRegex(MeasuredExtentError, '^campaign_extent_evidence_dropped$'):
                    tracker.reconcile([(log, False)])
                self.assertTrue(tracker.failed)

    def test_campaign_epoch_log_refuses_a_dropped_line(self):
        for form, encoded in FORMS:
            with self.subTest(form=form), CampaignNativeLog().fixture() as (_, _, _, _, epochs, path):
                self.assertTrue(epochs.poll_log(0))
                with path.open('ab') as output:
                    output.write(encoded)
                with self.assertRaisesRegex(EpochError, '^campaign_epoch_evidence_dropped$'):
                    epochs.poll_log(SECOND)


class EvidenceLogLevel(unittest.TestCase):
    """Evidence is emitted at INFO; a launch must never inherit a quieter level."""

    def test_evidence_environment_forces_info_and_stderr_over_ambient_values(self):
        ambient = dict(PATH='/usr/bin', RIFFDB_LOG_LEVEL='error', RIFFDB_LOG_STDERR='false',
                       RIFFDB_LOG_COMPONENTS='server=warn')
        environment = evidence.evidence_environment(ambient)
        self.assertEqual(environment['RIFFDB_LOG_LEVEL'], 'info')
        self.assertEqual(environment['RIFFDB_LOG_STDERR'], 'true')
        self.assertEqual(environment['RIFFDB_LOG_COMPONENTS'], 'server=info')
        self.assertEqual(environment['PATH'], '/usr/bin')
        self.assertEqual(ambient['RIFFDB_LOG_LEVEL'], 'error')
        verbose = evidence.evidence_environment(ambient, components='server=debug,storage=debug')
        self.assertEqual(verbose['RIFFDB_LOG_COMPONENTS'], 'server=debug,storage=debug')
        for components in ('storage=debug', 'server=warn', 'server=error,storage=debug', 'server=info,server=debug'):
            with self.subTest(components=components):
                with self.assertRaisesRegex(ValueError, '^evidence_log_level$'):
                    evidence.evidence_environment(ambient, components=components)

    def test_campaign_server_launch_sets_the_info_evidence_level(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime = runtime_module.CampaignRuntime.__new__(runtime_module.CampaignRuntime)
            runtime.root = runtime.artifacts = Path(directory)
            runtime.server_number, runtime.incarnation = 0, 1
            runtime.server_logs, runtime.outputs = [], {}
            runtime.launch = Mock(return_value=SimpleNamespace())
            with patch.dict('os.environ', RIFFDB_LOG_LEVEL='warn', RIFFDB_LOG_STDERR='false'), \
                    patch.object(runtime_module, 'WorkerOutput', Mock()):
                runtime.start_server()
            environment = runtime.launch.call_args.kwargs['environment']
            self.assertEqual(environment['RIFFDB_LOG_LEVEL'], 'info')
            self.assertEqual(environment['RIFFDB_LOG_STDERR'], 'true')
            self.assertIn('server=debug', environment['RIFFDB_LOG_COMPONENTS'].split(','))

    def test_every_smoke_server_launch_sets_the_info_evidence_level(self):
        script = (Path(__file__).resolve().parents[2] / 'scripts/ticketdesk-lifecycle-smoke').read_text()
        launches = [match.start() for match in re.finditer(r'ObservedProcess\(\[server_binary\b', script)]
        self.assertGreaterEqual(len(launches), 2)
        for start in launches:
            call = script[start:script.index('stderr=errors)', start)]
            self.assertIn('env=evidence_environment(os.environ)', call)


if __name__ == '__main__':
    unittest.main()
