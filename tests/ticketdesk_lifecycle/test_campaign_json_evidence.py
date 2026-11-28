# req: END-007, END-008, END-010
"""The campaign reads storage evidence in either log format, provider samples
only as text, and never qualifies without them (ADR-0407)."""
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from lib.ticketdesk_lifecycle_campaign_native_epochs import EpochError
from lib.ticketdesk_lifecycle_evidence import evidence_environment
from lib.ticketdesk_lifecycle_provider_budget import ProviderBudgetError, ProviderSamples
import test_logical_bytes as logicals
import test_physical_bytes as physicals
import test_provider_budget as providers
import test_source_bytes_continuation as sources
from test_campaign_native_log import CampaignNativeLog
from test_json_evidence import as_json

SECOND = 10**9


def provider_json():
    """The RDB-LOG-0200 record a JSON-mode daemon writes for a provider sample."""
    attributes = {key: int(value) for key, value in (
        field.split("=") for field in providers.line().decode().split()[3:])}
    attributes["available"] = True
    record = dict(schema="riffdb.log/v1", timestamp="synthetic", severity="DEBUG",
                  event_code="RDB-LOG-0200", component="projection",
                  message="exact provider process accounting", version="synthetic",
                  instance_id="synthetic", attributes=attributes)
    return json.dumps(record, separators=(",", ":")).encode() + b"\n"


class CampaignJsonEvidence(unittest.TestCase):
    def test_the_epoch_reader_collects_json_storage_evidence_like_text(self):
        rows = dict(source=sources.line(root=10, incarnation=1),
                    logical=logicals.line(root=10, incarnation=1),
                    physical=physicals.line(root=10, incarnation=1))
        for name, text in rows.items():
            for form, encoded in (("text", text), ("json", as_json(text))):
                with self.subTest(component=name, form=form), \
                        CampaignNativeLog().fixture() as (_, _, _, _, epochs, path):
                    self.assertTrue(epochs.poll_log(0))
                    before = epochs.samples[name].count
                    with path.open("ab") as output:
                        output.write(encoded)
                    self.assertTrue(epochs.poll_log(SECOND))
                    self.assertEqual(epochs.samples[name].count, before + 1)
                    self.assertEqual(epochs.samples[name].last_ns, SECOND)

    def test_a_json_provider_sample_refuses_the_campaign(self):
        with CampaignNativeLog().fixture() as (_, _, _, _, epochs, path):
            self.assertTrue(epochs.poll_log(0))
            with path.open("ab") as output:
                output.write(provider_json())
            with self.assertRaisesRegex(EpochError, "^campaign_epoch_provider_json$"):
                epochs.poll_log(SECOND)

    def test_requested_provider_samples_that_never_appear_refuse(self):
        with tempfile.TemporaryDirectory() as directory:
            with ProviderSamples(Path(directory), 900) as samples:
                with self.assertRaisesRegex(ProviderBudgetError, "^provider_budget_no_samples$"):
                    samples.finish(900 * SECOND)

    def test_provider_launches_force_text_format_and_stderr(self):
        ambient = dict(PATH="/usr/bin", RIFFDB_LOG_FORMAT="json", RIFFDB_LOG_STDERR="false")
        environment = evidence_environment(ambient, provider_text=True)
        self.assertEqual(environment["RIFFDB_LOG_FORMAT"], "text")
        self.assertEqual(environment["RIFFDB_LOG_STDERR"], "true")
        self.assertEqual(evidence_environment(ambient)["RIFFDB_LOG_FORMAT"], "json",
                         "storage-only launches keep the operator's format")
        root = Path(__file__).resolve().parents[2]
        runtime = (root / "scripts/lib/ticketdesk_lifecycle_campaign_runtime.py").read_text()
        self.assertIn("provider_text=True", runtime)
        smoke = (root / "scripts/ticketdesk-lifecycle-smoke").read_text()
        self.assertIn("env=evidence_environment(os.environ, provider_text=True)", smoke)


if __name__ == "__main__":
    unittest.main()
