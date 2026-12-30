"""Restart-resilience tests for the raw store (design 4.1).

Simulates: ingest -> process dies -> new store instance on the same directory
-> overlap re-delivered. Expect: no duplicates stored, duplicates counted as
absorbed, checkpoints intact. Run: python -m pytest ingestion/tests -q
or plain: python ingestion/tests/test_store_restart.py
"""
import sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from ingestion.src.envelope import DataEnvelope
from ingestion.src.store import RawStore


def _trade(i):
    return DataEnvelope(
        source_id="okx", parameter_id="trade", subject_id="BTC/USDT",
        event_time="2026-12-30T10:00:00+00:00",
        published_time="2026-12-30T10:00:00+00:00",
        ingested_time="2026-12-30T10:00:01+00:00",
        source_native_id=str(i), value={"price": 100.0 + i, "amount": 0.1})


def run():
    with tempfile.TemporaryDirectory() as d:
        s1 = RawStore(d)
        assert all(s1.insert(_trade(i)) for i in range(100))
        s1.flush()
        s1.set_checkpoint("okx|trade|BTC/USDT", "99|1767000000000",
                          "2026-12-30T10:00:05+00:00")
        # simulated crash + restart: new instance, same directory
        s2 = RawStore(d)
        assert s2.count_seen() == 100
        assert s2.get_checkpoint("okx|trade|BTC/USDT").startswith("99|")
        # overlap re-delivery: ids 90..109, only 100..109 are new
        results = [s2.insert(_trade(i)) for i in range(90, 110)]
        assert results.count(True) == 10 and results.count(False) == 10
        assert s2.duplicates_absorbed == 10
        assert s2.count_seen() == 110
        s2.flush()
        files = list(Path(d).rglob("*.parquet"))
        assert files, "parquet partitions written"
    print("OK: dedup, checkpoint and restart behaviour verified")


if __name__ == "__main__":
    run()
