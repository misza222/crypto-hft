"""Gap detection and repair-loop tests (runner level, fake connector).

Covers the behaviours the 2026-12-30 gap floods violated:
  - holes are queued, merged, and repaired in the background;
  - a repaired hole writes NO GapRecord;
  - a hole filled late by the live stream itself writes NO GapRecord;
  - a truly unrecoverable hole writes exactly ONE GapRecord per range;
  - every trade is stored exactly once, however it arrives.

Run: python -m unittest discover -s ingestion/tests -v
"""
import asyncio
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from ingestion.src.envelope import DataEnvelope  # noqa: E402
from ingestion.src.runner import Ingestion  # noqa: E402

CONFIG = str(Path(__file__).resolve().parents[1] / "config")
SYM = "BTC/USDT:USDT"


def trade(i, symbol=SYM):
    return DataEnvelope(
        source_id="okx", parameter_id="trade", subject_id=symbol,
        event_time="2026-12-30T10:00:00+00:00",
        published_time="2026-12-30T10:00:00+00:00",
        ingested_time="2026-12-30T10:00:01+00:00",
        source_native_id=str(i), value={"price": 100.0, "amount": 0.1})


def gap_records(ing):
    return [e for e in ing.store._buffer
            if e.parameter_id == "gap_record"]


class GapTestBase(unittest.IsolatedAsyncioTestCase):
    def make_ing(self, repair):
        tmp = tempfile.mkdtemp()
        ing = Ingestion(CONFIG, tmp)
        ing.repair_interval_s = 0.05
        ing.repair_rounds = 3
        ing.connector.backfill_trade_range = repair
        return ing

    async def run_repair(self, ing, seconds=0.6):
        task = asyncio.create_task(ing.repair_loop())
        await asyncio.sleep(seconds)
        ing._stop.set()
        task.cancel()


class TestGapQueueing(GapTestBase):
    async def test_holes_are_queued_and_merged(self):
        ing = self.make_ing(None)
        for i in [1, 2, 5, 6, 10, 12]:
            ing._note_trade(SYM, trade(i))
        self.assertEqual(ing._pending_gaps[SYM], [[3, 4], [7, 9], [11, 11]])

    async def test_in_order_stream_queues_nothing(self):
        ing = self.make_ing(None)
        for i in range(1, 51):
            ing._note_trade(SYM, trade(i))
        self.assertEqual(ing._pending_gaps.get(SYM, []), [])


class TestRepairOutcomes(GapTestBase):
    async def test_repaired_hole_writes_no_gap_record(self):
        async def repair(symbol, start, end):
            return [trade(i) for i in range(start, end + 1)]
        ing = self.make_ing(repair)
        for i in [1, 2, 5, 6, 10]:
            ing._note_trade(SYM, trade(i))
            ing.accept(trade(i))
        await self.run_repair(ing)
        self.assertEqual(ing._pending_gaps[SYM], [])
        self.assertEqual(gap_records(ing), [])
        self.assertEqual(ing.store.count_seen(), 10)

    async def test_late_live_arrival_clears_hole_silently(self):
        async def repair(symbol, start, end):
            return []  # exchange cannot help
        ing = self.make_ing(repair)
        for i in [1, 2, 5]:
            ing._note_trade(SYM, trade(i))
            ing.accept(trade(i))
        # The "missing" trades arrive late over the live stream itself.
        for i in [3, 4]:
            ing._note_trade(SYM, trade(i))
            ing.accept(trade(i))
        await self.run_repair(ing)
        self.assertEqual(ing._pending_gaps[SYM], [])
        self.assertEqual(gap_records(ing), [])

    async def test_unrecoverable_hole_writes_exactly_one_gap_record(self):
        async def repair(symbol, start, end):
            return []
        ing = self.make_ing(repair)
        for i in [1, 2, 5]:
            ing._note_trade(SYM, trade(i))
            ing.accept(trade(i))
        await self.run_repair(ing, seconds=1.0)
        gaps = gap_records(ing)
        self.assertEqual(len(gaps), 1)
        self.assertEqual(gaps[0].value["from_seq"], "3")
        self.assertEqual(gaps[0].value["to_seq"], "4")
        self.assertEqual(ing._pending_gaps[SYM], [])

    async def test_partial_repair_records_only_the_still_missing(self):
        async def repair(symbol, start, end):
            return [trade(2)]  # id 2 exists on the exchange; 3 and 4 do not
        ing = self.make_ing(repair)
        for i in [1, 5]:
            ing._note_trade(SYM, trade(i))
            ing.accept(trade(i))
        await self.run_repair(ing, seconds=1.0)
        gaps = gap_records(ing)
        self.assertEqual(len(gaps), 1)
        self.assertEqual(gaps[0].value["from_seq"], "3")
        self.assertEqual(gaps[0].value["to_seq"], "4")


if __name__ == "__main__":
    unittest.main()
