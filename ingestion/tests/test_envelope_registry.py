"""Envelope identity and registry/quarantine tests.

The dedup and restart guarantees rest on record_id being a pure function
of the record's content, and the quarantine path is what protects the
clean store when a vendor silently changes its payloads.

Run: python -m unittest discover -s ingestion/tests -v
"""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from ingestion.src.envelope import DataEnvelope, derive_record_id  # noqa: E402
from ingestion.src.runner import Ingestion  # noqa: E402

CONFIG = str(Path(__file__).resolve().parents[1] / "config")


def env(**kw):
    base = dict(source_id="okx", parameter_id="trade", subject_id="BTC/USDT",
                event_time="2026-12-30T10:00:00+00:00",
                published_time="2026-12-30T10:00:00+00:00",
                ingested_time="2026-12-30T10:00:01+00:00",
                source_native_id="123", value={"price": 1.0})
    base.update(kw)
    return DataEnvelope(**base)


class TestRecordId(unittest.TestCase):
    def test_native_id_drives_identity(self):
        e = env()
        self.assertEqual(e.record_id, derive_record_id(
            "okx", "trade", "BTC/USDT", "123", e.event_time, e.value))

    def test_same_content_same_id_regardless_of_ingest_time(self):
        a = env(ingested_time="2026-12-30T10:00:01+00:00")
        b = env(ingested_time="2026-12-30T23:59:59+00:00")
        self.assertEqual(a.record_id, b.record_id)

    def test_different_native_id_different_record(self):
        self.assertNotEqual(env(source_native_id="123").record_id,
                            env(source_native_id="124").record_id)

    def test_fallback_hash_covers_content(self):
        a = env(source_native_id=None, value={"price": 1.0})
        b = env(source_native_id=None, value={"price": 2.0})
        self.assertNotEqual(a.record_id, b.record_id)
        c = env(source_native_id=None, value={"price": 1.0})
        self.assertEqual(a.record_id, c.record_id)


class TestQuarantine(unittest.TestCase):
    def test_unregistered_parameter_is_quarantined_not_stored(self):
        ing = Ingestion(CONFIG, tempfile.mkdtemp())
        bad = env(parameter_id="some_future_parameter")
        self.assertFalse(ing.accept(bad))
        self.assertEqual(ing.stats["quarantined"], 1)
        self.assertEqual(ing.store.count_seen(), 0)

    def test_wrong_value_type_is_quarantined(self):
        # trade declares value_type json (an object); a bare string payload
        # is a vendor shape change and must not reach the clean store.
        ing = Ingestion(CONFIG, tempfile.mkdtemp())
        bad = env(value="payload-shape-changed")
        self.assertFalse(ing.accept(bad))
        self.assertEqual(ing.stats["quarantined"], 1)

    def test_registered_trade_is_stored(self):
        ing = Ingestion(CONFIG, tempfile.mkdtemp())
        self.assertTrue(ing.accept(env()))
        self.assertEqual(ing.store.count_seen(), 1)


if __name__ == "__main__":
    unittest.main()
